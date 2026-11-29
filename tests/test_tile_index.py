"""End-to-end tests for the tile index service."""

from __future__ import annotations

import threading
import tracemalloc

import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from app.store import SegmentReadError, TileStore


@pytest.fixture()
def client(tmp_path):
    app = create_app(tmp_path / "data")
    with TestClient(app) as c:
        yield c


def _publish(client: TestClient, tiles) -> dict:
    r = client.post("/tiles/publish", json={"tiles": tiles})
    assert r.status_code == 201, r.text
    return r.json()


def _unpublish(client: TestClient, tiles) -> dict:
    r = client.post("/tiles/unpublish", json={"tiles": tiles})
    assert r.status_code == 201, r.text
    return r.json()


def _get(client: TestClient, z, x, y):
    return client.get(f"/tiles/{z}/{x}/{y}")


def _segment_ids(client: TestClient) -> list[int]:
    r = client.get("/segments")
    assert r.status_code == 200
    return [s["id"] for s in r.json()]


# ---------------------------------------------------------------- basics


def test_publish_and_get(client):
    _publish(client, [{"z": 3, "x": 1, "y": 1, "summary": {"file": "a.pbf", "bytes": 10}}])
    r = _get(client, 3, 1, 1)
    assert r.status_code == 200
    body = r.json()
    assert body["summary"] == {"file": "a.pbf", "bytes": 10}
    assert body["segment_id"] == 1


def test_last_operation_wins(client):
    _publish(client, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 1}}])
    _publish(client, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 2}}])
    _unpublish(client, [{"z": 3, "x": 1, "y": 1}])
    _publish(client, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 3}}])
    r = _get(client, 3, 1, 1)
    assert r.json()["summary"] == {"v": 3}
    assert r.json()["segment_id"] == 4


def test_unpublish_then_404(client):
    _publish(client, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 1}}])
    _unpublish(client, [{"z": 3, "x": 1, "y": 1}])
    r = _get(client, 3, 1, 1)
    assert r.status_code == 404
    assert r.json()["detail"] == "tile is unpublished"


def test_never_published_404(client):
    r = _get(client, 3, 1, 1)
    assert r.status_code == 404
    assert r.json()["detail"] == "tile not found"


def test_coordinate_validation(client):
    assert _get(client, 1, 5, 0).status_code == 422  # x >= 2**1
    r = client.post("/tiles/publish", json={"tiles": [{"z": 2, "x": 4, "y": 0}]})
    assert r.status_code == 422
    r = client.post("/tiles/publish", json={"tiles": []})
    assert r.status_code == 422


# ---------------------------------------------------------------- merges


def test_merge_keeps_last_record_per_coord(client):
    _publish(client, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 1}},
                      {"z": 3, "x": 2, "y": 2, "summary": {"v": 1}}])
    _publish(client, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 2}}])
    r = client.post("/merges", json={"first_segment_id": 1, "last_segment_id": 2})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["state"] == "COMMITTED"
    assert body["records"] == 2
    assert _segment_ids(client) == [3]
    assert _get(client, 3, 1, 1).json()["summary"] == {"v": 2}
    assert _get(client, 3, 2, 2).json()["summary"] == {"v": 1}


def test_merge_drops_tombstone_without_earlier_segment(client):
    _publish(client, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 1}}])
    _unpublish(client, [{"z": 3, "x": 1, "y": 1}])
    r = client.post("/merges", json={"first_segment_id": 1, "last_segment_id": 2})
    body = r.json()
    assert body["state"] == "COMMITTED"
    assert body["tombstones_dropped"] == 1
    assert body["tombstones_kept"] == 0
    assert body["records"] == 0  # put + del cancelled out entirely
    assert _get(client, 3, 1, 1).status_code == 404


def test_merge_keeps_tombstone_when_earlier_segment_has_tile(client):
    _publish(client, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 1}},
                      {"z": 3, "x": 2, "y": 2, "summary": {"v": 1}}])   # seg 1
    _publish(client, [{"z": 3, "x": 3, "y": 3, "summary": {"v": 1}}])   # seg 2
    _unpublish(client, [{"z": 3, "x": 1, "y": 1}])                       # seg 3
    r = client.post("/merges", json={"first_segment_id": 2, "last_segment_id": 3})
    body = r.json()
    assert body["state"] == "COMMITTED"
    assert body["tombstones_kept"] == 1   # seg 1 still holds 3/1/1 -> keep marker
    assert body["records"] == 2           # put 3/3/3 + tombstone 3/1/1
    # tombstone still shadows the older put
    assert _get(client, 3, 1, 1).json()["detail"] == "tile is unpublished"
    assert _segment_ids(client) == [1, 4]

    # Merge the remaining two: now no earlier segment holds the tile, so the
    # tombstone is dropped too.
    r = client.post("/merges", json={"first_segment_id": 1, "last_segment_id": 4})
    body = r.json()
    assert body["tombstones_dropped"] == 1
    assert body["records"] == 2  # only the two puts survive
    assert _get(client, 3, 1, 1).json()["detail"] == "tile not found"
    assert _get(client, 3, 2, 2).status_code == 200
    assert _get(client, 3, 3, 3).status_code == 200


def test_paused_merge_new_segments_keep_priority(client):
    _publish(client, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 1}},
                      {"z": 3, "x": 2, "y": 2, "summary": {"v": 1}}])   # seg 1
    _publish(client, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 2}}])   # seg 2

    r = client.post("/merges", json={"first_segment_id": 1, "last_segment_id": 2,
                                     "pause_before_swap": True})
    merge = r.json()
    assert merge["state"] == "PREPARED"
    assert _segment_ids(client) == [1, 2]  # swap has not happened yet

    # Batches appended while the merge is paused (merged id 3 was already
    # allocated by prepare, so this batch becomes seg 4).
    _publish(client, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 3}},
                      {"z": 3, "x": 5, "y": 5, "summary": {"v": 1}}])   # seg 4

    r = client.post(f"/merges/{merge['id']}/commit")
    assert r.json()["state"] == "COMMITTED"

    # The segment appended during the pause still wins.
    assert _get(client, 3, 1, 1).json()["summary"] == {"v": 3}
    assert _get(client, 3, 1, 1).json()["segment_id"] == 4
    assert _get(client, 3, 2, 2).json()["summary"] == {"v": 1}
    assert _get(client, 3, 5, 5).status_code == 200
    assert _segment_ids(client) == [merge["merged_segment_id"], 4]


def test_merge_reclaims_replaced_files(client):
    _publish(client, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 1}}])
    _publish(client, [{"z": 3, "x": 2, "y": 2, "summary": {"v": 1}}])
    store = client.app.state.store
    before = {p.name for p in store.segments_dir.iterdir()}
    assert before == {"seg-000001.jsonl", "seg-000002.jsonl"}

    r = client.post("/merges", json={"first_segment_id": 1, "last_segment_id": 2})
    assert r.json()["state"] == "COMMITTED"

    after = {p.name for p in store.segments_dir.iterdir()}
    assert after == {"seg-000003.jsonl"}  # old files reclaimed
    assert _segment_ids(client) == [3]


def test_merge_write_failure_keeps_original_segments(client, monkeypatch):
    _publish(client, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 1}}])
    _publish(client, [{"z": 3, "x": 2, "y": 2, "summary": {"v": 1}}])
    store = client.app.state.store
    real_write = store._write_segment_file

    def boom(*, kind, **kwargs):
        if kind == "merged":
            raise OSError("No space left on device (injected)")
        return real_write(kind=kind, **kwargs)

    monkeypatch.setattr(store, "_write_segment_file", boom)
    r = client.post("/merges", json={"first_segment_id": 1, "last_segment_id": 2})
    body = r.json()
    assert body["state"] == "FAILED"
    assert "No space left" in body["error"]

    # Queries keep using the original segments; nothing was swapped or removed.
    assert _get(client, 3, 1, 1).status_code == 200
    assert _get(client, 3, 2, 2).status_code == 200
    assert _segment_ids(client) == [1, 2]
    assert {p.name for p in store.segments_dir.iterdir()} == {
        "seg-000001.jsonl",
        "seg-000002.jsonl",
    }


def test_manifest_swap_failure_keeps_original_segments(client, monkeypatch):
    _publish(client, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 1}}])
    _publish(client, [{"z": 3, "x": 2, "y": 2, "summary": {"v": 1}}])
    r = client.post("/merges", json={"first_segment_id": 1, "last_segment_id": 2,
                                     "pause_before_swap": True})
    merge_id = r.json()["id"]

    store = client.app.state.store
    monkeypatch.setattr(
        store, "_write_manifest",
        lambda: (_ for _ in ()).throw(OSError("manifest fsync failed (injected)")),
    )
    r = client.post(f"/merges/{merge_id}/commit")
    body = r.json()
    assert body["state"] == "FAILED"
    assert "manifest fsync failed" in body["error"]
    assert _segment_ids(client) == [1, 2]
    assert _get(client, 3, 1, 1).status_code == 200


def test_commit_conflict_after_layout_change(client):
    for i in range(3):
        _publish(client, [{"z": 3, "x": i, "y": i, "summary": {"v": i}}])
    m1 = client.post("/merges", json={"first_segment_id": 1, "last_segment_id": 2,
                                      "pause_before_swap": True}).json()
    m2 = client.post("/merges", json={"first_segment_id": 2, "last_segment_id": 3,
                                      "pause_before_swap": True}).json()
    assert client.post(f"/merges/{m1['id']}/commit").json()["state"] == "COMMITTED"
    r = client.post(f"/merges/{m2['id']}/commit")
    assert r.status_code == 409
    assert client.get(f"/merges/{m2['id']}").json()["state"] == "FAILED"


def test_merge_validation(client):
    _publish(client, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 1}}])
    # single segment is not a merge
    r = client.post("/merges", json={"first_segment_id": 1, "last_segment_id": 1})
    assert r.status_code == 422
    # unknown segment
    r = client.post("/merges", json={"first_segment_id": 1, "last_segment_id": 9})
    assert r.status_code == 404
    # unknown merge id
    assert client.post("/merges/nope/commit").status_code == 404


# ---------------------------------------------------------------- reload


def test_state_survives_restart(tmp_path):
    data_dir = tmp_path / "data"
    with TestClient(create_app(data_dir)) as c1:
        _publish(c1, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 1}},
                      {"z": 3, "x": 2, "y": 2, "summary": {"v": 1}}])
        _unpublish(c1, [{"z": 3, "x": 2, "y": 2}])
        c1.post("/merges", json={"first_segment_id": 1, "last_segment_id": 2})

    with TestClient(create_app(data_dir)) as c2:
        assert _get(c2, 3, 1, 1).status_code == 200
        # merge covered all segments, so the tombstone was dropped on merge
        assert _get(c2, 3, 2, 2).json()["detail"] == "tile not found"
        segs = c2.get("/segments").json()
        assert len(segs) == 1 and segs[0]["kind"] == "merged"


# ------------------------------------------------- lazy segments / streaming


def test_restart_with_manifest_reads_no_segment_bodies(tmp_path, monkeypatch):
    """A volume with an existing manifest starts without touching seg files."""
    data_dir = tmp_path / "data"
    with TestClient(create_app(data_dir)) as c1:
        _publish(c1, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 1}},
                      {"z": 3, "x": 2, "y": 2, "summary": {"v": 2}}])
        _unpublish(c1, [{"z": 3, "x": 2, "y": 2}])

    def forbidden(*args, **kwargs):  # any body read at startup fails the test
        raise AssertionError("segment body read during startup")

    monkeypatch.setattr(TileStore, "_read_segment_file", forbidden)
    monkeypatch.setattr(TileStore, "_iter_segment_records", forbidden)
    with TestClient(create_app(data_dir)) as c2:
        segs = c2.get("/segments").json()
        # metadata (counts included) comes from the manifest alone
        assert [(s["id"], s["records"], s["puts"], s["dels"]) for s in segs] == [
            (1, 2, 2, 0),
            (2, 1, 0, 1),
        ]
        assert c2.get("/health").json()["live_segments"] == 2
    monkeypatch.undo()

    # after startup, point queries stream the bodies on demand
    with TestClient(create_app(data_dir)) as c3:
        assert _get(c3, 3, 1, 1).json()["summary"] == {"v": 1}
        assert _get(c3, 3, 2, 2).json()["detail"] == "tile is unpublished"


def test_lookup_streams_segment_without_bulk_load(client, monkeypatch):
    """Point queries must not bulk-load segment records into memory."""
    _publish(client, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 1}},
                      {"z": 3, "x": 2, "y": 2, "summary": {"v": 2}}])

    def forbidden(*args, **kwargs):
        raise AssertionError("lookup bulk-loaded a segment")

    monkeypatch.setattr(TileStore, "_read_segment_file", forbidden)
    monkeypatch.setattr(TileStore, "_read_segment_records", forbidden)
    assert _get(client, 3, 2, 2).json()["summary"] == {"v": 2}
    assert _get(client, 3, 7, 7).status_code == 404


def test_lookup_memory_does_not_grow_with_segment_size(tmp_path):
    """Peak extra memory of one lookup stays flat as the segment grows."""
    store = TileStore(tmp_path / "data")
    n = 20000
    store.publish(
        {"z": 15, "x": i // 128, "y": i % 128, "summary": {"file": f"{i}.pbf"}}
        for i in range(n)
    )

    def peak_during_lookup():
        tracemalloc.start()
        try:
            hit = store.lookup(15, (n - 1) // 128, (n - 1) % 128)  # last record
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert hit["state"] == "found"
        return peak

    peak_during_lookup()  # warm-up (json caches etc.)
    peak = peak_during_lookup()
    # Streaming one line at a time costs tens of KB; bulk-loading 20k records
    # would cost megabytes. 1 MiB separates the two with wide margin.
    assert peak < 1024 * 1024, f"lookup peak memory {peak} bytes"


# --------------------------------------- swaps while a query is reading disk


def test_swap_completes_during_inflight_read_and_reclaims_after(tmp_path, monkeypatch):
    """While a point query is still reading disk, a merge swap must complete;
    the replaced files are reclaimed only once the query has finished, and
    the in-flight query is answered from its pre-swap manifest snapshot."""
    store = TileStore(tmp_path / "data")
    store.publish([{"z": 3, "x": 1, "y": 1, "summary": {"v": 1}}])          # seg 1
    store.publish([{"z": 3, "x": 1, "y": 1, "summary": {"v": 2}}])          # seg 2

    started = threading.Event()
    release = threading.Event()
    real_scan = TileStore._scan_segment_for

    def slow_scan(self, seg, key):
        if seg.id == 2:
            started.set()
            assert release.wait(10), "test did not release the reader"
        return real_scan(self, seg, key)

    monkeypatch.setattr(TileStore, "_scan_segment_for", slow_scan)
    result: dict = {}

    def run_lookup():
        result["hit"] = store.lookup(3, 1, 1)

    reader = threading.Thread(target=run_lookup)
    reader.start()
    assert started.wait(10), "reader never reached the disk scan"

    # The query is blocked mid-scan; the swap still completes.
    merge = store.merge(1, 2, pause_before_swap=False)
    assert merge.state == "COMMITTED"
    assert [s.id for s in store.list_segments()] == [3]

    # Replaced files are NOT reclaimed while the query is in flight.
    assert (store.segments_dir / "seg-000001.jsonl").exists()
    assert (store.segments_dir / "seg-000002.jsonl").exists()

    release.set()
    reader.join(10)
    assert not reader.is_alive()

    # The in-flight query was answered from the pre-swap manifest: summary
    # and segment id both come from old segment 2.
    assert result["hit"]["state"] == "found"
    assert result["hit"]["record"]["summary"] == {"v": 2}
    assert result["hit"]["segment_id"] == 2

    # Query finished -> nobody uses the old files any more -> reclaimed.
    assert not (store.segments_dir / "seg-000001.jsonl").exists()
    assert not (store.segments_dir / "seg-000002.jsonl").exists()
    assert (store.segments_dir / "seg-000003.jsonl").exists()

    # Queries started after the swap use the new manifest.
    assert store.lookup(3, 1, 1)["segment_id"] == 3


def test_publish_and_unpublish_complete_during_inflight_read(tmp_path, monkeypatch):
    store = TileStore(tmp_path / "data")
    store.publish([{"z": 3, "x": 1, "y": 1, "summary": {"v": 1}}])          # seg 1

    started = threading.Event()
    release = threading.Event()
    real_scan = TileStore._scan_segment_for

    def slow_scan(self, seg, key):
        started.set()
        assert release.wait(10)
        return real_scan(self, seg, key)

    monkeypatch.setattr(TileStore, "_scan_segment_for", slow_scan)
    errors: list[BaseException] = []

    def run_lookup():
        try:
            store.lookup(3, 9, 9)  # miss: scans every segment of its snapshot
        except BaseException as exc:  # noqa: BLE001 - surfaced below
            errors.append(exc)

    reader = threading.Thread(target=run_lookup)
    reader.start()
    assert started.wait(10)

    # Writes complete while the query is still reading.
    seg2 = store.publish([{"z": 3, "x": 2, "y": 2, "summary": {"v": 1}}])
    seg3 = store.unpublish([{"z": 3, "x": 1, "y": 1}])
    assert (seg2.id, seg3.id) == (2, 3)
    assert [s.id for s in store.list_segments()] == [1, 2, 3]

    release.set()
    reader.join(10)
    assert not errors
    # The in-flight query used its own snapshot (seg 1 only) and correctly
    # missed 3/9/9; a fresh query sees the new manifest.
    assert store.lookup(3, 2, 2)["state"] == "found"
    assert store.lookup(3, 1, 1)["state"] == "unpublished"


def test_failed_query_releases_reader_and_reclaim_proceeds(tmp_path, monkeypatch):
    """A query that fails while reading must still release its reader slot,
    so replaced files are reclaimed afterwards all the same."""
    store = TileStore(tmp_path / "data")
    store.publish([{"z": 3, "x": 1, "y": 1, "summary": {"v": 1}}])          # seg 1
    store.publish([{"z": 3, "x": 2, "y": 2, "summary": {"v": 1}}])          # seg 2

    def boom(self, seg, key):
        # mirrors what the real scanner raises on a disk failure
        raise SegmentReadError(f"cannot read segment {seg.file}: I/O error (injected)")

    monkeypatch.setattr(TileStore, "_scan_segment_for", boom)
    with pytest.raises(SegmentReadError):
        store.lookup(3, 1, 1)
    assert store._readers == 0
    monkeypatch.undo()

    # With no reader in flight, a swap reclaims replaced files immediately.
    merge = store.merge(1, 2, pause_before_swap=False)
    assert merge.state == "COMMITTED"
    assert {p.name for p in store.segments_dir.iterdir()} == {"seg-000003.jsonl"}


# ------------------------------------------------------- read failures


def test_missing_segment_file_is_500_not_404(client):
    _publish(client, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 1}}])
    store = client.app.state.store
    (store.segments_dir / "seg-000001.jsonl").unlink()
    r = _get(client, 3, 1, 1)
    assert r.status_code == 500
    assert "cannot read segment" in r.json()["detail"]


def test_corrupt_segment_file_is_500_not_404(client):
    _publish(client, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 1}}])
    store = client.app.state.store
    with open(store.segments_dir / "seg-000001.jsonl", "a", encoding="utf-8") as fh:
        fh.write("{not json\n")
    # the corrupt tail line is reached only by a scan that passes (3,1,1)
    r = _get(client, 3, 7, 7)
    assert r.status_code == 500
    assert "corrupt segment" in r.json()["detail"]


def test_merge_with_unreadable_source_segment_fails_safely(client):
    _publish(client, [{"z": 3, "x": 1, "y": 1, "summary": {"v": 1}}])
    _publish(client, [{"z": 3, "x": 2, "y": 2, "summary": {"v": 1}}])
    store = client.app.state.store
    (store.segments_dir / "seg-000002.jsonl").unlink()

    r = client.post("/merges", json={"first_segment_id": 1, "last_segment_id": 2})
    body = r.json()
    assert body["state"] == "FAILED"
    assert "source segment read failed" in body["error"]
    # original segments untouched
    assert _segment_ids(client) == [1, 2]
    # seg 2 is the newest segment and its file is gone: no query can rule out
    # that it changes the coordinate, so every lookup reports the read
    # failure instead of silently serving older data or a 404.
    assert _get(client, 3, 1, 1).status_code == 500
    assert _get(client, 3, 2, 2).status_code == 500
