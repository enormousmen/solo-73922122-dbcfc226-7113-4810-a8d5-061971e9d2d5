#!/usr/bin/env bash
# End-to-end demo against a running tile-index service.
# Covers: publish/unpublish, paused merge, publishing DURING the merge,
# and verifying unpublished tiles.
#
# Usage:  ./scripts/demo.sh [base_url]     (default http://localhost:8000)
set -euo pipefail

BASE="${1:-http://localhost:8000}"
pp() { python3 -m json.tool; }

echo "== 0. health =="
curl -s "$BASE/health" | pp

echo "== 1. publish batch 1 -> segment 1 =="
curl -s -X POST "$BASE/tiles/publish" -H 'content-type: application/json' -d '{
  "tiles": [
    {"z": 3, "x": 1, "y": 1, "summary": {"file": "3-1-1.pbf", "bytes": 14230, "sha256": "aaa"}},
    {"z": 3, "x": 2, "y": 2, "summary": {"file": "3-2-2.pbf", "bytes": 9812,  "sha256": "bbb"}}
  ]}' | pp

echo "== 2. publish batch 2 -> segment 2 (updates 3/1/1) =="
curl -s -X POST "$BASE/tiles/publish" -H 'content-type: application/json' -d '{
  "tiles": [
    {"z": 3, "x": 1, "y": 1, "summary": {"file": "3-1-1.pbf", "bytes": 15001, "sha256": "ccc"}}
  ]}' | pp

echo "== 3. query 3/1/1 (last operation wins) =="
curl -s "$BASE/tiles/3/1/1" | pp

echo "== 4. unpublish 3/2/2 -> segment 3 =="
curl -s -X POST "$BASE/tiles/unpublish" -H 'content-type: application/json' -d '{
  "tiles": [{"z": 3, "x": 2, "y": 2}],
  "reason": "stale source"}' | pp

echo "== 5. verify unpublished tile: GET 3/2/2 -> HTTP 404 =="
curl -s -w '\nHTTP %{http_code}\n' "$BASE/tiles/3/2/2"

echo "== 6. start a PAUSED merge of segments 2..3 =="
MERGE=$(curl -s -X POST "$BASE/merges" -H 'content-type: application/json' -d '{
  "first_segment_id": 2, "last_segment_id": 3, "pause_before_swap": true}')
echo "$MERGE" | pp
MERGE_ID=$(echo "$MERGE" | python3 -c 'import sys, json; print(json.load(sys.stdin)["id"])')

echo "== 7. DURING the paused merge: publish another batch (re-publishes 3/1/1) =="
curl -s -X POST "$BASE/tiles/publish" -H 'content-type: application/json' -d '{
  "tiles": [
    {"z": 3, "x": 1, "y": 1, "summary": {"file": "3-1-1.pbf", "bytes": 16600, "sha256": "ddd"}}
  ]}' | pp

echo "== 8. live segments are still unswapped while paused =="
curl -s "$BASE/segments" | pp

echo "== 9. commit the merge =="
curl -s -X POST "$BASE/merges/$MERGE_ID/commit" | pp

echo "== 10. after commit: the batch appended during the pause still wins =="
curl -s "$BASE/tiles/3/1/1" | pp

echo "== 11. unpublished 3/2/2 is still 404 (tombstone kept: segment 1 holds the tile) =="
curl -s -w '\nHTTP %{http_code}\n' "$BASE/tiles/3/2/2"

echo "== 12. live segments after the swap (replaced files reclaimed) =="
curl -s "$BASE/segments" | pp
