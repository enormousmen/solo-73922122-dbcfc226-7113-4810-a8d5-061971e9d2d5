#!/usr/bin/env bash
# Demo: lazy segments + streaming point queries for small-memory edge nodes.
#
#   Part A: restart on an EXISTING data volume -> the service is healthy
#           immediately (segment bodies are not read at startup), and point
#           queries on the old data return the right summary / segment id /
#           404, all decided from the same manifest, newest to oldest.
#   Part B: while one point query is still reading a big segment from disk,
#           publish / unpublish / merge-swap all complete; the in-flight
#           query is answered from its pre-swap manifest snapshot; the
#           replaced segment files are reclaimed only after the query has
#           finished; queries started after the swap use the new manifest.
#
# Usage:
#   ./scripts/demo_restart_swap.sh [base_url]
#
# If docker compose is available, the script RESETS the compose volume
# (docker compose down -v), starts the service itself and restarts the
# container for part A.  Otherwise it assumes a service is already running
# on base_url with an EMPTY data dir and skips the container restart (start
# one with: TILE_INDEX_DATA_DIR=./data uvicorn app.main:app --port 8000).
# Set SEGMENTS_DIR to the local segments dir (e.g. ./data/segments) to enable
# the on-disk reclaim checks without docker.
#
# Env knobs: BIG_N (records in the big segment, default 150000),
#            USE_COMPOSE=0 to ignore docker compose even if present.
set -euo pipefail

BASE="${1:-http://localhost:8000}"
BIG_N="${BIG_N:-150000}"
SEGMENTS_DIR="${SEGMENTS_DIR:-}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
pp() { python3 -m json.tool; }
fail() { echo "DEMO FAILED: $*" >&2; exit 1; }
now_ms() { date +%s%3N; }

USE_COMPOSE="${USE_COMPOSE:-auto}"
if [ "$USE_COMPOSE" = "auto" ]; then
  if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then
    USE_COMPOSE=1
  else
    USE_COMPOSE=0
  fi
fi

seg_files() { # list segment files on disk (best effort)
  if [ -n "$SEGMENTS_DIR" ]; then
    ls "$SEGMENTS_DIR"
  elif [ "$USE_COMPOSE" = "1" ]; then
    (cd "$ROOT" && docker compose exec -T tile-index ls /data/segments)
  else
    echo "(file listing unavailable: set SEGMENTS_DIR or use docker compose)"
  fi
}

wait_healthy() { # wait_healthy <timeout_s>; prints elapsed ms
  local deadline=$(( $(now_ms) + $1 * 1000 )) t0
  t0=$(now_ms)
  until curl -sf "$BASE/health" >/dev/null 2>&1; do
    [ "$(now_ms)" -lt "$deadline" ] || fail "service did not become healthy"
    sleep 0.05
  done
  echo $(( $(now_ms) - t0 ))
}

echo "== 0. start service on a fresh volume =="
if [ "$USE_COMPOSE" = "1" ]; then
  echo "(docker compose mode: RESETS the compose volume with 'down -v')"
  (cd "$ROOT" && docker compose down -v >/dev/null 2>&1 || true)
  (cd "$ROOT" && docker compose up -d --build >/dev/null)
else
  EXISTING=$(curl -sf "$BASE/segments" 2>/dev/null || echo "UNREACHABLE")
  [ "$EXISTING" = "UNREACHABLE" ] && fail "no service on $BASE (start one first)"
  [ "$EXISTING" = "[]" ] || fail \
    "volume is not empty; restart the service with a fresh data dir (the demo seeds segments 1..7)"
fi
echo "healthy after $(wait_healthy 60) ms"

echo "== 1. seed old volume: two publishes + one unpublish (segments 1..3) =="
curl -sf -X POST "$BASE/tiles/publish" -H 'content-type: application/json' -d '{
  "tiles": [
    {"z": 3, "x": 1, "y": 1, "summary": {"file": "3-1-1.pbf", "bytes": 14230, "sha256": "aaa"}},
    {"z": 3, "x": 2, "y": 2, "summary": {"file": "3-2-2.pbf", "bytes": 9812,  "sha256": "bbb"}}
  ]}' | pp
curl -sf -X POST "$BASE/tiles/publish" -H 'content-type: application/json' -d '{
  "tiles": [{"z": 3, "x": 1, "y": 1, "summary": {"file": "3-1-1.pbf", "bytes": 15001, "sha256": "ccc"}}]}' | pp
curl -sf -X POST "$BASE/tiles/unpublish" -H 'content-type: application/json' -d '{
  "tiles": [{"z": 3, "x": 2, "y": 2}], "reason": "stale source"}' | pp

echo "== 2. append one BIG segment ($BIG_N records, segment 4) =="
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
python3 - "$BIG_N" "$WORK/big.json" <<'PY'
import json, sys
n, out = int(sys.argv[1]), sys.argv[2]
# x = i // 1024, y = i % 1024 -> the LAST tile is also the last in (z,x,y)
# sort order inside the segment file, so querying it scans the whole file.
tiles = [
    {"z": 15, "x": i // 1024, "y": i % 1024,
     "summary": {"file": f"15-{i//1024}-{i%1024}.pbf", "bytes": 1000 + i}}
    for i in range(n)
]
with open(out, "w") as fh:
    json.dump({"tiles": tiles}, fh)
PY
t0=$(now_ms)
curl -sf -X POST "$BASE/tiles/publish" -H 'content-type: application/json' \
  --data-binary @"$WORK/big.json" | pp
echo "big publish took $(( $(now_ms) - t0 )) ms"
BIG_X=$(( (BIG_N - 1) / 1024 ))
BIG_Y=$(( (BIG_N - 1) % 1024 ))

echo "== 3. PART A: restart on the existing volume =="
if [ "$USE_COMPOSE" = "1" ]; then
  (cd "$ROOT" && docker compose restart tile-index >/dev/null)
  echo "healthy again after $(wait_healthy 60) ms (segment bodies NOT read at startup)"
else
  echo "(no docker compose: restart the service yourself to see instant startup;"
  echo " continuing against the running service)"
fi

echo "-- point queries on the old volume (decided from the same manifest) --"
R=$(curl -sf "$BASE/tiles/3/1/1"); echo "$R" | pp
echo "$R" | grep -q '"sha256": *"ccc"' || fail "3/1/1 should come from segment 2"
echo "$R" | grep -q '"segment_id": *2' || fail "3/1/1 segment_id should be 2"
curl -s -o /dev/null -w 'GET 3/2/2 (unpublished) -> HTTP %{http_code}\n' "$BASE/tiles/3/2/2" \
  | grep -q '404' || fail "3/2/2 should be 404"
curl -s -o /dev/null -w 'GET 3/7/7 (never published) -> HTTP %{http_code}\n' "$BASE/tiles/3/7/7" \
  | grep -q '404' || fail "3/7/7 should be 404"
R=$(curl -sf "$BASE/tiles/15/$BIG_X/$BIG_Y"); echo "$R" | pp
echo "$R" | grep -q '"segment_id": *4' || fail "big tile should come from segment 4"

echo "== 4. PART B: swap segments while a point query is reading disk =="
echo "-- start a slow point query against the big segment (last record) --"
t_q0=$(now_ms)
curl -s "$BASE/tiles/15/$BIG_X/$BIG_Y" > "$WORK/q.json" &
QPID=$!
sleep 0.3   # let the query start its disk scan

echo "-- while it reads: publish (seg 5), unpublish (seg 6), merge 2..3 -> commit --"
curl -sf -X POST "$BASE/tiles/publish" -H 'content-type: application/json' -d '{
  "tiles": [{"z": 3, "x": 5, "y": 5, "summary": {"file": "3-5-5.pbf", "bytes": 777}}]}' | pp
curl -sf -X POST "$BASE/tiles/unpublish" -H 'content-type: application/json' -d '{
  "tiles": [{"z": 3, "x": 1, "y": 1}]}' | pp
MERGE=$(curl -sf -X POST "$BASE/merges" -H 'content-type: application/json' -d '{
  "first_segment_id": 2, "last_segment_id": 3}')
echo "$MERGE" | pp
echo "$MERGE" | grep -q '"state": *"COMMITTED"' || fail "merge must commit during the in-flight read"

echo "-- replaced files still on disk while the query is in flight --"
FILES_DURING=$(seg_files); echo "$FILES_DURING"
if echo "$FILES_DURING" | grep -q 'seg-000002'; then
  echo "OK: seg-000002.jsonl not yet reclaimed (query still reading)"
else
  echo "note: seg-000002.jsonl already gone (query finished early; try bigger BIG_N)"
fi

echo "-- wait for the in-flight query (answered from the PRE-swap manifest) --"
wait $QPID
Q=$(cat "$WORK/q.json"); echo "$Q" | pp
echo "in-flight query took $(( $(now_ms) - t_q0 )) ms total"
echo "$Q" | grep -q '"segment_id": *4' || fail "in-flight query must use the pre-swap manifest"
echo "$Q" | grep -q "\"file\": *\"15-$BIG_X-$BIG_Y.pbf\"" || fail "in-flight query returned wrong summary"

echo "-- after the query finished, replaced files are reclaimed --"
FILES_AFTER=$(seg_files); echo "$FILES_AFTER"
echo "$FILES_AFTER" | grep -q 'seg-000002.jsonl' && fail "seg-000002.jsonl should be reclaimed"
echo "$FILES_AFTER" | grep -q 'seg-000003.jsonl' && fail "seg-000003.jsonl should be reclaimed"

echo "== 5. queries started after the swap use the new manifest =="
R=$(curl -s "$BASE/tiles/3/1/1")
echo "$R" | pp
echo "$R" | grep -q '"detail": *"tile is unpublished"' || fail "3/1/1 should be unpublished by segment 6"
R=$(curl -sf "$BASE/tiles/3/5/5"); echo "$R" | pp
echo "$R" | grep -q '"segment_id": *5' || fail "3/5/5 should come from segment 5"
curl -s -o /dev/null -w 'GET 3/2/2 (tombstone kept, shadows segment 1) -> HTTP %{http_code}\n' \
  "$BASE/tiles/3/2/2" | grep -q '404' || fail "3/2/2 should still be 404"
echo "-- live segments --"
curl -sf "$BASE/segments" | pp

echo "DEMO OK"
