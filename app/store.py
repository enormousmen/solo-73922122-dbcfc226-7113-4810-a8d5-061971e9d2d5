"""Append-only on-disk segment index for edge map tile summaries.

Layout under the data directory::

    manifest.json                 # authoritative, atomically replaced
    segments/seg-000001.jsonl     # one file per appended batch
    segments/seg-000002.jsonl
    ...

Every publish / unpublish batch appends exactly one new segment file and then
atomically rewrites the manifest (tmp file + os.replace + fsync).  Queries
resolve a coordinate by scanning live segments from newest to oldest, so the
last operation wins.

Memory model (small edge nodes):

* Startup reads only ``manifest.json``; segment bodies are NOT loaded, so a
  data volume with an existing manifest starts immediately.  Only segment
  metadata (id, file, kind, record counts) is ever kept resident -- also
  after publishing or swapping in new segments.
* A point query streams segment files line by line and stops as soon as the
  coordinate is decided (files are written sorted by z/x/y, so the scan can
  stop early).  The extra memory of one query is one line buffer and does
  not grow with the number of records in a segment.
* A query snapshots the live segment list under the lock, then reads disk
  WITHOUT holding the lock, so publish / unpublish / merge swaps complete
  while a query is still reading.  Summary, segment id and 404 of one query
  all come from that one snapshot (newest to oldest); queries that start
  after a swap see the new manifest.
* A disk read failure (unreadable or corrupt segment file) raises
  ``SegmentReadError`` and surfaces as an error, never as a missing tile.
* Replaced segment files are reclaimed once no point query is in flight
  (``_readers`` refcount + ``_pending_unlink``); the counter is released in
  a ``finally`` block, so failed queries cannot leak files either.  Startup
  GC of unreferenced files remains the crash backstop.

Merges are two-phase:

* ``prepare_merge`` compacts a contiguous range of live segments into a new
  merged file written next to the live ones.  Queries keep using the original
  segments; if the write fails the merge is marked FAILED and nothing changes.
* ``commit_merge`` re-validates that the live layout still matches what was
  prepared, atomically swaps the manifest, and reclaims the replaced files
  (deferred while queries are in flight, see above).

Segments appended while a merge is paused land behind the merged segment in
the manifest and therefore keep priority after the swap.

Tombstone rule: inside the merged range, if the last record for a coordinate
is an unpublish, the tombstone is kept only when an earlier (older, unmerged)
live segment still contains that coordinate -- otherwise it would shadow
nothing and is dropped.
"""

from __future__ import annotations

import json
import logging
import os
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock
from typing import Any, Iterable, Iterator

log = logging.getLogger("tile-index")

# While streaming a segment, drop the GIL every this many records so that
# concurrent writers (publish / unpublish / merge commit) can complete their
# syscalls promptly instead of losing the GIL re-acquisition race against a
# CPU-bound scan loop.  Measured cost: a few percent of scan time.
_SCAN_YIELD_EVERY = 512

OP_PUT = "put"
OP_DEL = "del"

KIND_BATCH = "batch"
KIND_MERGED = "merged"

MERGE_PREPARED = "PREPARED"
MERGE_COMMITTED = "COMMITTED"
MERGE_FAILED = "FAILED"

Coord = tuple[int, int, int]


class StoreError(Exception):
    """Base class for store errors."""


class NotFoundError(StoreError):
    """Requested segment or merge does not exist."""


class ConflictError(StoreError):
    """Optimistic-concurrency conflict (e.g. segment layout changed)."""


class ValidationError(StoreError):
    """Invalid request parameters."""


class SegmentReadError(StoreError):
    """A segment file could not be read (disk failure or corrupt data).

    This is never treated as a missing tile: callers must surface it.
    """


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


@dataclass
class Segment:
    """Resident metadata for one live segment.  The record bodies stay on
    disk and are streamed on demand; only counts are kept in memory."""

    id: int
    file: str  # file name relative to the segments directory
    kind: str  # KIND_BATCH | KIND_MERGED
    created_at: str
    records: int  # number of records in the segment file
    puts: int
    dels: int
    merged_from: list[int] | None = None


@dataclass
class Merge:
    id: str
    first_segment_id: int
    last_segment_id: int
    replaced_segment_ids: list[int]
    state: str
    created_at: str
    merged_segment_id: int | None = None
    merged_file: str | None = None
    records: int = 0
    tombstones_kept: int = 0
    tombstones_dropped: int = 0
    error: str | None = None
    committed_at: str | None = None


class TileStore:
    """Single-writer store.

    The lock guards the segment list, the merge registry, the reader
    refcount and all writes.  Point queries hold it only to snapshot the
    live segment list; the actual disk scan runs lock-free.
    """

    def __init__(self, data_dir: str | Path):
        self.data_dir = Path(data_dir)
        self.segments_dir = self.data_dir / "segments"
        self.manifest_path = self.data_dir / "manifest.json"
        self._lock = RLock()
        self._segments: list[Segment] = []  # priority order: oldest .. newest
        self._merges: dict[str, Merge] = {}
        self._next_segment_id = 1
        # In-flight point queries and the files waiting for them to finish.
        self._readers = 0
        self._pending_unlink: set[str] = set()
        self.segments_dir.mkdir(parents=True, exist_ok=True)
        self._load()

    # ------------------------------------------------------------------
    # queries
    # ------------------------------------------------------------------

    def lookup(self, z: int, x: int, y: int) -> dict[str, Any]:
        """Resolve one coordinate; the last operation across segments wins.

        The live segment list is snapshot once; the summary, the segment id
        and a possible miss are all decided from that same snapshot, newest
        to oldest.  Disk is read without holding the store lock, and the
        reader slot is released in ``finally`` so replaced files can be
        reclaimed even when the query fails.
        """
        key = (z, x, y)
        with self._lock:
            segments = tuple(self._segments)  # one consistent manifest view
            self._readers += 1
        try:
            for seg in reversed(segments):
                rec = self._scan_segment_for(seg, key)
                if rec is not None:
                    state = "unpublished" if rec["op"] == OP_DEL else "found"
                    return {"state": state, "record": rec, "segment_id": seg.id}
            return {"state": "missing", "record": None, "segment_id": None}
        finally:
            with self._lock:
                self._readers -= 1
                if self._readers == 0:
                    self._reclaim_pending()

    def list_segments(self) -> list[Segment]:
        with self._lock:
            return list(self._segments)

    def list_merges(self) -> list[Merge]:
        with self._lock:
            return sorted(self._merges.values(), key=lambda m: m.created_at)

    def get_merge(self, merge_id: str) -> Merge:
        with self._lock:
            merge = self._merges.get(merge_id)
            if merge is None:
                raise NotFoundError(f"merge {merge_id!r} not found")
            return merge

    # ------------------------------------------------------------------
    # batch appends
    # ------------------------------------------------------------------

    def publish(self, tiles: Iterable[dict[str, Any]]) -> Segment:
        ts = _utcnow()
        records: dict[Coord, dict[str, Any]] = {}
        for t in tiles:
            rec = {
                "z": t["z"],
                "x": t["x"],
                "y": t["y"],
                "op": OP_PUT,
                "summary": t.get("summary", {}),
                "ts": ts,
            }
            records[(rec["z"], rec["x"], rec["y"])] = rec
        return self._append_segment(records, KIND_BATCH, None, ts)

    def unpublish(self, coords: Iterable[dict[str, Any]]) -> Segment:
        ts = _utcnow()
        records: dict[Coord, dict[str, Any]] = {}
        for c in coords:
            rec = {"z": c["z"], "x": c["x"], "y": c["y"], "op": OP_DEL, "ts": ts}
            records[(rec["z"], rec["x"], rec["y"])] = rec
        return self._append_segment(records, KIND_BATCH, None, ts)

    def _append_segment(
        self,
        records: dict[Coord, dict[str, Any]],
        kind: str,
        merged_from: list[int] | None,
        created_at: str,
    ) -> Segment:
        with self._lock:
            sid = self._next_segment_id
            fname = self._write_segment_file(
                segment_id=sid,
                kind=kind,
                records=records,
                merged_from=merged_from,
                created_at=created_at,
            )
            # Only metadata stays resident; the record dict is dropped here.
            seg = Segment(
                id=sid,
                file=fname,
                kind=kind,
                created_at=created_at,
                records=len(records),
                puts=sum(1 for r in records.values() if r["op"] == OP_PUT),
                dels=sum(1 for r in records.values() if r["op"] == OP_DEL),
                merged_from=merged_from,
            )
            prev_segments = self._segments
            self._segments = prev_segments + [seg]
            self._next_segment_id = sid + 1
            try:
                self._write_manifest()
            except OSError:
                # Roll back so memory, manifest and disk stay consistent.
                self._segments = prev_segments
                self._next_segment_id = sid
                self._unlink_quietly(self.segments_dir / fname)
                raise
            return seg

    # ------------------------------------------------------------------
    # merges
    # ------------------------------------------------------------------

    def prepare_merge(self, first_segment_id: int, last_segment_id: int) -> Merge:
        """Write the merged file but do not swap it in yet.

        The merge stays PREPARED (paused) until ``commit_merge``.  If writing
        the merged file fails, the merge is FAILED and queries keep using the
        original segments.
        """
        with self._lock:
            first_idx, last_idx = self._find_range(first_segment_id, last_segment_id)
            selected = self._segments[first_idx : last_idx + 1]
            if len(selected) < 2:
                raise ValidationError("need at least two adjacent segments to merge")

            merge = Merge(
                id=uuid.uuid4().hex[:12],
                first_segment_id=first_segment_id,
                last_segment_id=last_segment_id,
                replaced_segment_ids=[s.id for s in selected],
                state=MERGE_PREPARED,
                created_at=_utcnow(),
            )
            self._merges[merge.id] = merge

            # Segment bodies live only on disk; read the range (and the
            # coordinates of earlier segments, for the tombstone rule) now.
            try:
                # Last record per coordinate wins inside the merged range.
                merged: dict[Coord, dict[str, Any]] = {}
                for seg in selected:
                    merged.update(self._read_segment_records(seg.file))

                earlier_coords: set[Coord] = set()
                for seg in self._segments[:first_idx]:
                    earlier_coords.update(self._read_segment_coords(seg.file))
            except SegmentReadError as exc:
                merge.state = MERGE_FAILED
                merge.error = f"source segment read failed: {exc}"
                log.warning("merge %s: %s", merge.id, merge.error)
                return merge

            # Keep a tombstone only if an earlier live segment still has the tile.
            final: dict[Coord, dict[str, Any]] = {}
            kept = dropped = 0
            for coord, rec in merged.items():
                if rec["op"] == OP_DEL:
                    if coord in earlier_coords:
                        kept += 1
                    else:
                        dropped += 1
                        continue
                final[coord] = rec

            merge.records = len(final)
            merge.tombstones_kept = kept
            merge.tombstones_dropped = dropped

            sid = self._next_segment_id
            try:
                fname = self._write_segment_file(
                    segment_id=sid,
                    kind=KIND_MERGED,
                    records=final,
                    merged_from=merge.replaced_segment_ids,
                    created_at=merge.created_at,
                )
            except OSError as exc:
                merge.state = MERGE_FAILED
                merge.error = f"merged file write failed: {exc}"
                log.warning("merge %s: %s", merge.id, merge.error)
                return merge

            merge.merged_segment_id = sid
            merge.merged_file = fname
            self._next_segment_id = sid + 1
            log.info(
                "merge %s prepared: segments %s -> %s "
                "(%d records, %d tombstones kept, %d dropped)",
                merge.id,
                merge.replaced_segment_ids,
                fname,
                len(final),
                kept,
                dropped,
            )
            return merge

    def commit_merge(self, merge_id: str) -> Merge:
        """Swap a PREPARED merge into the live set and reclaim old files."""
        with self._lock:
            merge = self.get_merge(merge_id)
            if merge.state == MERGE_COMMITTED:
                return merge  # idempotent
            if merge.state != MERGE_PREPARED:
                raise ConflictError(
                    f"merge {merge_id} is {merge.state}, cannot commit"
                )

            # Re-validate the live layout: batches appended while paused sit
            # after the prepared range, so the range itself must be unchanged.
            pos = {s.id: i for i, s in enumerate(self._segments)}
            first_idx = pos.get(merge.first_segment_id)
            expected = merge.replaced_segment_ids
            actual = (
                [s.id for s in self._segments[first_idx : first_idx + len(expected)]]
                if first_idx is not None
                else None
            )
            if actual != expected:
                merge.state = MERGE_FAILED
                merge.error = "segment layout changed since prepare; aborting commit"
                raise ConflictError(merge.error)

            # The merged file was written (and fsynced) by prepare_merge; only
            # its metadata joins the resident set.
            merged_seg = Segment(
                id=merge.merged_segment_id,
                file=merge.merged_file,
                kind=KIND_MERGED,
                created_at=merge.created_at,
                records=merge.records,
                puts=merge.records - merge.tombstones_kept,
                dels=merge.tombstones_kept,
                merged_from=list(expected),
            )

            replaced = self._segments[first_idx : first_idx + len(expected)]
            prev_segments = self._segments
            self._segments = (
                self._segments[:first_idx]
                + [merged_seg]
                + self._segments[first_idx + len(expected) :]
            )
            try:
                self._write_manifest()
            except OSError as exc:
                self._segments = prev_segments
                merge.state = MERGE_FAILED
                merge.error = f"manifest swap failed: {exc}"
                log.warning("merge %s: %s", merge.id, merge.error)
                return merge

            # Swap done -> reclaim the replaced segment files.  A point query
            # may still be reading them from its pre-swap snapshot, so the
            # unlink is deferred until no query is in flight.
            self._pending_unlink.update(s.file for s in replaced)
            if self._readers == 0:
                self._reclaim_pending()
            merge.state = MERGE_COMMITTED
            merge.committed_at = _utcnow()
            log.info(
                "merge %s committed: %d replaced file(s) pending reclaim, "
                "%d reader(s) in flight",
                merge.id,
                len(replaced),
                self._readers,
            )
            return merge

    def merge(
        self, first_segment_id: int, last_segment_id: int, pause_before_swap: bool
    ) -> Merge:
        merge = self.prepare_merge(first_segment_id, last_segment_id)
        if not pause_before_swap and merge.state == MERGE_PREPARED:
            merge = self.commit_merge(merge.id)
        return merge

    def _find_range(self, first_id: int, last_id: int) -> tuple[int, int]:
        pos = {s.id: i for i, s in enumerate(self._segments)}
        if first_id not in pos:
            raise NotFoundError(f"segment {first_id} not found")
        if last_id not in pos:
            raise NotFoundError(f"segment {last_id} not found")
        i, j = pos[first_id], pos[last_id]
        if i > j:
            raise ValidationError(
                "first_segment_id must refer to an older segment than last_segment_id"
            )
        return i, j

    # ------------------------------------------------------------------
    # persistence
    # ------------------------------------------------------------------

    def _load(self) -> None:
        with self._lock:
            if self.manifest_path.exists():
                # Existing manifest: start from metadata alone, never touch
                # segment bodies.
                payload = json.loads(self.manifest_path.read_text(encoding="utf-8"))
                self._next_segment_id = payload["next_segment_id"]
                for meta in payload["segments"]:
                    self._segments.append(
                        Segment(
                            id=meta["id"],
                            file=meta["file"],
                            kind=meta["kind"],
                            created_at=meta["created_at"],
                            records=meta.get("records", 0),
                            puts=meta.get("puts", 0),
                            dels=meta.get("dels", 0),
                            merged_from=meta.get("merged_from"),
                        )
                    )
            else:
                self._adopt_segment_files()
            self._gc_unreferenced_files()

    def _adopt_segment_files(self) -> None:
        """No manifest (fresh dir or lost manifest): rebuild from seg files.

        This is the only startup path that reads segment bodies -- it has to,
        to rebuild the authoritative manifest.
        """
        found = []
        for path in sorted(self.segments_dir.glob("seg-*.jsonl")):
            header, records = self._read_segment_file(path.name)
            found.append(
                Segment(
                    id=int(header["segment_id"]),
                    file=path.name,
                    kind=header.get("kind", KIND_BATCH),
                    created_at=header.get("created_at", _utcnow()),
                    records=len(records),
                    puts=sum(1 for r in records.values() if r["op"] == OP_PUT),
                    dels=sum(1 for r in records.values() if r["op"] == OP_DEL),
                    merged_from=header.get("merged_from"),
                )
            )
        if found:
            found.sort(key=lambda s: s.id)
            self._segments = found
            self._next_segment_id = max(s.id for s in found) + 1
            self._write_manifest()
            log.warning("manifest missing; adopted %d segment file(s)", len(found))

    def _gc_unreferenced_files(self) -> None:
        referenced = {s.file for s in self._segments}
        for path in self.segments_dir.iterdir():
            if path.name not in referenced and (
                path.suffix in {".jsonl", ".tmp"} or path.name.startswith(".")
            ):
                log.info("removing unreferenced file %s", path.name)
                self._unlink_quietly(path)

    def _reclaim_pending(self) -> None:
        """Unlink replaced files once no point query is in flight.

        Called with the lock held whenever the reader count drops to zero or
        a commit adds new files while no query is running.
        """
        for name in sorted(self._pending_unlink):
            log.info("reclaiming replaced segment file %s", name)
            self._unlink_quietly(self.segments_dir / name)
        self._pending_unlink.clear()

    def _write_segment_file(
        self,
        *,
        segment_id: int,
        kind: str,
        records: dict[Coord, dict[str, Any]],
        merged_from: list[int] | None,
        created_at: str,
    ) -> str:
        name = f"seg-{segment_id:06d}.jsonl"
        tmp = self.segments_dir / f".{name}.{uuid.uuid4().hex[:8]}.tmp"
        header = {
            "type": "header",
            "segment_id": segment_id,
            "kind": kind,
            "created_at": created_at,
            "merged_from": merged_from,
        }
        try:
            with open(tmp, "w", encoding="utf-8") as fh:
                fh.write(json.dumps(header, separators=(",", ":")) + "\n")
                for coord in sorted(records):
                    fh.write(
                        json.dumps(records[coord], separators=(",", ":")) + "\n"
                    )
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, self.segments_dir / name)
            self._fsync_dir(self.segments_dir)
        except BaseException:
            self._unlink_quietly(tmp)
            raise
        return name

    def _iter_segment_records(self, name: str) -> Iterator[dict[str, Any]]:
        """Yield the data records of a segment file one at a time.

        Read failures (I/O errors, corrupt lines) raise SegmentReadError --
        they must never be mistaken for "tile missing".
        """
        count = 0
        try:
            with open(self.segments_dir / name, encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    obj = json.loads(line)
                    if obj.get("type") == "header":
                        continue
                    if (
                        not all(k in obj for k in ("z", "x", "y", "op"))
                        or (obj["op"] == OP_PUT and "summary" not in obj)
                    ):
                        raise SegmentReadError(
                            f"corrupt segment {name}: record missing fields"
                        )
                    yield obj
                    count += 1
                    if count % _SCAN_YIELD_EVERY == 0:
                        time.sleep(0)  # let waiting writers grab the GIL
        except SegmentReadError:
            raise
        except OSError as exc:
            raise SegmentReadError(f"cannot read segment {name}: {exc}") from exc
        except (ValueError, KeyError) as exc:
            raise SegmentReadError(f"corrupt segment {name}: {exc}") from exc

    def _scan_segment_for(self, seg: Segment, key: Coord) -> dict[str, Any] | None:
        """Stream one segment file looking for ``key``.

        Records are written sorted by (z, x, y), so the scan stops as soon as
        it passes the coordinate.  Memory use is one line at a time and does
        not depend on the number of records in the segment.
        """
        for obj in self._iter_segment_records(seg.file):
            coord = (obj["z"], obj["x"], obj["y"])
            if coord == key:
                return obj
            if coord > key:
                return None  # sorted file: the coordinate cannot appear later
        return None

    def _read_segment_records(self, name: str) -> dict[Coord, dict[str, Any]]:
        """Load all records of a segment (used by merges, not by queries)."""
        records: dict[Coord, dict[str, Any]] = {}
        for obj in self._iter_segment_records(name):
            records[(obj["z"], obj["x"], obj["y"])] = obj
        return records

    def _read_segment_coords(self, name: str) -> set[Coord]:
        """Load just the coordinates of a segment (merge tombstone check)."""
        return {
            (obj["z"], obj["x"], obj["y"]) for obj in self._iter_segment_records(name)
        }

    def _read_segment_file(
        self, name: str
    ) -> tuple[dict[str, Any], dict[Coord, dict[str, Any]]]:
        """Load header + all records (used when adopting orphaned files)."""
        header: dict[str, Any] = {}
        records: dict[Coord, dict[str, Any]] = {}
        try:
            with open(self.segments_dir / name, encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    obj = json.loads(line)
                    if obj.get("type") == "header":
                        header = obj
                    else:
                        records[(obj["z"], obj["x"], obj["y"])] = obj
        except OSError as exc:
            raise SegmentReadError(f"cannot read segment {name}: {exc}") from exc
        except (ValueError, KeyError) as exc:
            raise SegmentReadError(f"corrupt segment {name}: {exc}") from exc
        return header, records

    def _write_manifest(self) -> None:
        payload = {
            "version": 1,
            "next_segment_id": self._next_segment_id,
            "segments": [
                {
                    "id": s.id,
                    "file": s.file,
                    "kind": s.kind,
                    "created_at": s.created_at,
                    "merged_from": s.merged_from,
                    "records": s.records,
                    "puts": s.puts,
                    "dels": s.dels,
                }
                for s in self._segments
            ],
        }
        tmp = self.data_dir / ".manifest.json.tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2)
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.manifest_path)
        self._fsync_dir(self.data_dir)

    @staticmethod
    def _fsync_dir(path: Path) -> None:
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    @staticmethod
    def _unlink_quietly(path: Path) -> None:
        try:
            path.unlink()
        except FileNotFoundError:
            pass
        except OSError as exc:
            log.warning("could not remove %s: %s", path, exc)
