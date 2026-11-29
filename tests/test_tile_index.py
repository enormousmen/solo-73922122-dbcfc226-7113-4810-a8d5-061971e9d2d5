"""End-to-end tests for the tile index service."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.main import create_app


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
