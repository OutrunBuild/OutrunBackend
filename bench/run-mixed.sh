#!/bin/bash
# Mixed-workload pass on the target machine: the real price and structure
# lanes plus recompute/reconcile-shaped writers, readers, and long-query pool
# holders. Run from the repo root on the test VPS.
#
# Required:
#   DATABASE_URL   bench database (127.0.0.1)
# Optional:
#   PREPARE=0          1 = rebuild the database first (needs ADMIN_URL + BENCH_ALLOW_DESTRUCTIVE=1)
#   VACUUM_BEFORE=1    VACUUM (FULL, ANALYZE) the two tables before the pass
#   RATE=2000 CANDIDATES=50000 DURATION_SEC=1800 POOL_MAX=8
#   STRUCTURE_VERSES=2000 STRUCTURE_INTERVAL_MS=30000
#   RECOMPUTE_PER_SEC=10 RECONCILE_PER_SEC=20 READERS=4
#   LONG_SCANS=3 CHECK_SAMPLE=5000
#   OUT=bench/results/mixed-<timestamp>
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO_DIR=$(cd "$SCRIPT_DIR/.." && pwd)
cd "$REPO_DIR"

: "${DATABASE_URL:?set DATABASE_URL to the bench database}"
if [ "${BENCH_ALLOW_DESTRUCTIVE:-0}" != "1" ]; then
  echo "run-mixed zeroes stored volumes and truncates APR state: set BENCH_ALLOW_DESTRUCTIVE=1" >&2
  exit 1
fi
PREPARE=${PREPARE:-0}
VACUUM_BEFORE=${VACUUM_BEFORE:-1}
OUT=${OUT:-"bench/results/mixed-$(date +%Y%m%d-%H%M%S)"}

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

if [ "$PREPARE" = "1" ]; then
  if [ "${BENCH_ALLOW_DESTRUCTIVE:-0}" != "1" ]; then
    echo "PREPARE=1 drops the bench database: set BENCH_ALLOW_DESTRUCTIVE=1" >&2
    exit 1
  fi
  bash bench/prepare-db.sh | tee "$OUT/prepare.log"
fi

if [ "$VACUUM_BEFORE" = "1" ]; then
  psql "$DATABASE_URL" -v ON_ERROR_STOP=1 \
    -c "UPDATE verse_totals SET volume_uasset_24h = 0 WHERE volume_uasset_24h <> 0" \
    -c "VACUUM (FULL, ANALYZE) verse_metrics" \
    -c "VACUUM (FULL, ANALYZE) verse_totals" \
    -c "VACUUM (FULL, ANALYZE) verse_volume_hour"
fi

echo "--- mixed workload"
bash bench/collect-metrics.sh > "$OUT/metrics-before.json"
set +e
node bench/bench-mixed.mjs | tee "$OUT/mixed.json"
STATUS=${PIPESTATUS[0]}
set -e
bash bench/collect-metrics.sh > "$OUT/metrics-after.json"

echo "--- pool probe"
node bench/bench-pool.mjs 4 8 | tee "$OUT/pool.json"

echo "results in $OUT"
exit "$STATUS"
