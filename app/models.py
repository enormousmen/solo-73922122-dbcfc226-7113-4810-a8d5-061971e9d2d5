"""Pydantic request/response models for the tile index API."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field, model_validator

MAX_ZOOM = 30


class TileCoord(BaseModel):
    z: int = Field(ge=0, le=MAX_ZOOM)
    x: int = Field(ge=0)
    y: int = Field(ge=0)

    @model_validator(mode="after")
    def _check_bounds(self) -> "TileCoord":
        limit = 1 << self.z
        if not (0 <= self.x < limit and 0 <= self.y < limit):
            raise ValueError(
                f"x and y must be within [0, 2^{self.z}) for z={self.z}, "
                f"got x={self.x}, y={self.y}"
            )
        return self


class TilePut(TileCoord):
    # Free-form summary of the tile file, e.g.
    # {"file": "3-1-1.pbf", "bytes": 14230, "sha256": "...", "content_type": "..."}
    summary: dict[str, Any] = Field(default_factory=dict)


class PublishRequest(BaseModel):
    tiles: list[TilePut] = Field(min_length=1)
    source: str | None = None


class UnpublishRequest(BaseModel):
    tiles: list[TileCoord] = Field(min_length=1)
    reason: str | None = None


class MergeRequest(BaseModel):
    first_segment_id: int
    last_segment_id: int
    # When true, the merge pauses after the merged file is written and must be
    # finished with POST /merges/{id}/commit. Batches appended meanwhile stay
    # live and keep priority after the swap.
    pause_before_swap: bool = False


class BatchResponse(BaseModel):
    segment_id: int
    segment_file: str
    puts: int
    dels: int


class TileResponse(BaseModel):
    z: int
    x: int
    y: int
    summary: dict[str, Any]
    segment_id: int
    updated_at: str


class SegmentInfo(BaseModel):
    id: int
    file: str
    kind: str  # "batch" | "merged"
    records: int
    puts: int
    dels: int
    merged_from: list[int] | None
    created_at: str


class MergeInfo(BaseModel):
    id: str
    state: str  # PREPARED | COMMITTED | FAILED
    first_segment_id: int
    last_segment_id: int
    replaced_segment_ids: list[int]
    merged_segment_id: int | None
    merged_file: str | None
    records: int
    tombstones_kept: int
    tombstones_dropped: int
    error: str | None
    created_at: str
    committed_at: str | None
