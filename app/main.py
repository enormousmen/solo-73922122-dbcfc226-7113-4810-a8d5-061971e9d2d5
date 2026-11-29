"""FastAPI surface for the edge tile index."""

from __future__ import annotations

import os
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from fastapi import Path as PathParam
from fastapi.responses import JSONResponse

from .models import (
    BatchResponse,
    MergeInfo,
    MergeRequest,
    PublishRequest,
    SegmentInfo,
    TileResponse,
    UnpublishRequest,
)
from .store import (
    ConflictError,
    Merge,
    NotFoundError,
    Segment,
    SegmentReadError,
    TileStore,
    ValidationError,
)

MAX_ZOOM = 30


def _segment_info(s: Segment) -> SegmentInfo:
    return SegmentInfo(
        id=s.id,
        file=s.file,
        kind=s.kind,
        records=s.records,
        puts=s.puts,
        dels=s.dels,
        merged_from=s.merged_from,
        created_at=s.created_at,
    )


def _merge_info(m: Merge) -> MergeInfo:
    return MergeInfo(
        id=m.id,
        state=m.state,
        first_segment_id=m.first_segment_id,
        last_segment_id=m.last_segment_id,
        replaced_segment_ids=m.replaced_segment_ids,
        merged_segment_id=m.merged_segment_id,
        merged_file=m.merged_file,
        records=m.records,
        tombstones_kept=m.tombstones_kept,
        tombstones_dropped=m.tombstones_dropped,
        error=m.error,
        created_at=m.created_at,
        committed_at=m.committed_at,
    )


def create_app(data_dir: str | Path) -> FastAPI:
    store = TileStore(data_dir)
    app = FastAPI(
        title="Edge Tile Index",
        version="1.0.0",
        description=(
            "Append-only on-disk index of map tile summaries, keyed by z/x/y. "
            "Each publish/unpublish batch appends a segment; adjacent segments "
            "can be merged two-phase (prepare, optionally paused, then commit)."
        ),
    )
    app.state.store = store

    @app.exception_handler(NotFoundError)
    async def _not_found(_: Request, exc: NotFoundError) -> JSONResponse:
        return JSONResponse(status_code=404, content={"detail": str(exc)})

    @app.exception_handler(ConflictError)
    async def _conflict(_: Request, exc: ConflictError) -> JSONResponse:
        return JSONResponse(status_code=409, content={"detail": str(exc)})

    @app.exception_handler(ValidationError)
    async def _invalid(_: Request, exc: ValidationError) -> JSONResponse:
        return JSONResponse(status_code=422, content={"detail": str(exc)})

    @app.exception_handler(SegmentReadError)
    async def _segment_read_failed(_: Request, exc: SegmentReadError) -> JSONResponse:
        # A disk read failure is a server error, never a missing tile.
        return JSONResponse(status_code=500, content={"detail": str(exc)})

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok", "live_segments": len(store.list_segments())}

    @app.post("/tiles/publish", status_code=201, response_model=BatchResponse)
    def publish(req: PublishRequest) -> BatchResponse:
        seg = store.publish(t.model_dump() for t in req.tiles)
        return BatchResponse(
            segment_id=seg.id, segment_file=seg.file, puts=seg.puts, dels=seg.dels
        )

    @app.post("/tiles/unpublish", status_code=201, response_model=BatchResponse)
    def unpublish(req: UnpublishRequest) -> BatchResponse:
        seg = store.unpublish(t.model_dump() for t in req.tiles)
        return BatchResponse(
            segment_id=seg.id, segment_file=seg.file, puts=seg.puts, dels=seg.dels
        )

    @app.get("/tiles/{z}/{x}/{y}", response_model=TileResponse)
    def get_tile(
        z: int = PathParam(ge=0, le=MAX_ZOOM),
        x: int = PathParam(ge=0),
        y: int = PathParam(ge=0),
    ) -> TileResponse:
        if x >= (1 << z) or y >= (1 << z):
            raise HTTPException(
                status_code=422,
                detail=f"coordinate out of range for zoom {z}: x={x}, y={y}",
            )
        hit = store.lookup(z, x, y)
        if hit["state"] != "found":
            detail = (
                "tile is unpublished"
                if hit["state"] == "unpublished"
                else "tile not found"
            )
            raise HTTPException(status_code=404, detail=detail)
        rec = hit["record"]
        return TileResponse(
            z=z,
            x=x,
            y=y,
            summary=rec["summary"],
            segment_id=hit["segment_id"],
            updated_at=rec["ts"],
        )

    @app.get("/segments", response_model=list[SegmentInfo])
    def list_segments() -> list[SegmentInfo]:
        """Live segments in priority order (oldest first, newest last)."""
        return [_segment_info(s) for s in store.list_segments()]

    @app.post("/merges", response_model=MergeInfo)
    def create_merge(req: MergeRequest) -> MergeInfo:
        """Merge adjacent segments [first..last] into one.

        With pause_before_swap=true the merge stops after writing the merged
        file (state PREPARED) and must be finished via /merges/{id}/commit.
        """
        merge = store.merge(
            req.first_segment_id, req.last_segment_id, req.pause_before_swap
        )
        return _merge_info(merge)

    @app.get("/merges", response_model=list[MergeInfo])
    def list_merges() -> list[MergeInfo]:
        return [_merge_info(m) for m in store.list_merges()]

    @app.get("/merges/{merge_id}", response_model=MergeInfo)
    def get_merge(merge_id: str) -> MergeInfo:
        return _merge_info(store.get_merge(merge_id))

    @app.post("/merges/{merge_id}/commit", response_model=MergeInfo)
    def commit_merge(merge_id: str) -> MergeInfo:
        return _merge_info(store.commit_merge(merge_id))

    return app


app = create_app(os.environ.get("TILE_INDEX_DATA_DIR", "./data"))
