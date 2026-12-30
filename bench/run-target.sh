#!/bin/bash
# Target-machine benchmark matrix. Run from the repo root on the test VPS.
#
# Required:
#   DATABASE_URL   bench database (127.0.0.1)
#   ADMIN_URL      maintenance database (only when preparing)
#   BENCH_ALLOW_DESTRUCTIVE=1  always (the matrix runs write/DDL benches)
# Optional:
#   SEED_ROWS=3000000  CANDIDATES=50000  BATCH=100  READERS=1
#   DURATION_SEC=600   RATES="500 1000 2000 5000"
#   SKIP_PREPARE=0     VACUUM_BETWEEN=1   RUN_RAW=0
#   OUT=bench/results/<timestamp>
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO_DIR=$(cd "$SCRIPT_DIR/.." && pwd)
cd "$REPO_DIR"

: "${DATABASE_URL:?set DATABASE_URL to the bench database}"
if [ "${BENCH_ALLOW_DESTRUCTIVE:-0}" != "1" ]; then
  echo "run-target mutates the bench database (prepare or lane writes): set BENCH_ALLOW_DESTRUCTIVE=1" >&2
  exit 1
fi
SEED_ROWS=${SEED_ROWS:-3000000}
CANDIDATES=${CANDIDATES:-50000}
BATCH=${BATCH:-100}
READERS=${READERS:-1}
DURATION_SEC=${DURATION_SEC:-600}
RATES=${RATES:-"500 1000 2000 5000"}
VACUUM_BETWEEN=${VACUUM_BETWEEN:-1}
SKIP_PREPARE=${SKIP_PREPARE:-0}
RUN_RAW=${RUN_RAW:-0}
OUT=${OUT:-"bench/results/$(date +%Y%m%d-%H%M%S)"}
export DATABASE_URL

NODE_MAJOR=$(node -p 'process.versions.node.split(".")[0]')
if [ "$NODE_MAJOR" != "26" ]; then
  echo "Node 26 is required (found $(node --version))" >&2
  exit 1
fi

mkdir -p "$OUT"
{
  date
  uname -a
  nproc
  free -h
  df -h
  node --version
  psql --version
} > "$OUT/host.txt"

if [ "$SKIP_PREPARE" != "1" ]; then
  bash bench/prepare-db.sh | tee "$OUT/prepare.log"
fi

echo "--- commit/fsync"
node bench/bench-commit.mjs | tee "$OUT/commit.json"

echo "--- idle read probe"
node bench/bench-price-lane.mjs 0 0 "$BATCH" "$READERS" 30 | tee "$OUT/read-idle.json"

for rate in $RATES; do
  echo "--- rate=$rate duration=${DURATION_SEC}s candidates=$CANDIDATES"
  if [ "$VACUUM_BETWEEN" = "1" ]; then
    psql "$DATABASE_URL" -v ON_ERROR_STOP=1 \
      -c "VACUUM (FULL, ANALYZE) verse_metrics" \
      -c "VACUUM (FULL, ANALYZE) verse_totals" \
      -c "VACUUM (FULL, ANALYZE) verse_volume_hour"
  fi
  bash bench/collect-metrics.sh > "$OUT/metrics-$rate-before.json"
  node bench/bench-price-lane.mjs "$CANDIDATES" "$rate" "$BATCH" "$READERS" "$DURATION_SEC" \
    | tee "$OUT/lane-$rate.jsonl"
  bash bench/collect-metrics.sh > "$OUT/metrics-$rate-after.json"
done

if [ "$RUN_RAW" = "1" ]; then
  echo "--- raw batched write, 4 workers"
  node bench/bench-write-batch.mjs "$CANDIDATES" "$BATCH" 5000 4 "$READERS" | tee "$OUT/raw-batch.json"
fi

echo "results in $OUT"
