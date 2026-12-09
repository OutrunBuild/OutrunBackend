#!/bin/bash
# One JSON snapshot of the counters that decide whether the target box is
# healthy: dead tuples, autovacuum, checkpoints, deadlocks, WAL, cache hits.
# pg_stat_bgwriter is cluster-wide; the rest is per database.
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
: "${DATABASE_URL:?set DATABASE_URL to the bench database}"

psql "$DATABASE_URL" -At -v ON_ERROR_STOP=1 -f "$SCRIPT_DIR/sql/metrics.sql"
