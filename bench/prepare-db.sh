#!/bin/bash
# Rebuild the bench database from scratch: drop, create, migrate, seed.
# DESTRUCTIVE. Refuses to run without BENCH_ALLOW_DESTRUCTIVE=1.
#
# Required:
#   DATABASE_URL   bench database, e.g. postgres://outrun:outrun@127.0.0.1:5433/outrun_bench
#   ADMIN_URL      maintenance database, e.g. postgres://outrun:outrun@127.0.0.1:5433/postgres
# Optional:
#   BENCH_DB       database name (default outrun_bench)
#   SEED_ROWS      synthetic rows; 3 rows = 1 verse (default 3000000 = 1M verses)
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO_DIR=$(cd "$SCRIPT_DIR/.." && pwd)

if [ "${BENCH_ALLOW_DESTRUCTIVE:-0}" != "1" ]; then
  echo "refusing to drop a database: set BENCH_ALLOW_DESTRUCTIVE=1" >&2
  exit 1
fi
: "${DATABASE_URL:?set DATABASE_URL to the bench database}"
: "${ADMIN_URL:?set ADMIN_URL to the maintenance database}"

BENCH_DB=${BENCH_DB:-outrun_bench}
SEED_ROWS=${SEED_ROWS:-3000000}
if ! [[ "$BENCH_DB" =~ ^[A-Za-z0-9_]+$ ]]; then
  echo "BENCH_DB must be a plain identifier, got: $BENCH_DB" >&2
  exit 1
fi

cd "$REPO_DIR"

echo "--- dropping and creating $BENCH_DB"
psql "$ADMIN_URL" -v ON_ERROR_STOP=1 -c "DROP DATABASE IF EXISTS \"$BENCH_DB\" WITH (FORCE)"
psql "$ADMIN_URL" -v ON_ERROR_STOP=1 -c "CREATE DATABASE \"$BENCH_DB\""

echo "--- migrations"
DATABASE_URL="$DATABASE_URL" node node_modules/node-pg-migrate/bin/node-pg-migrate.js up

echo "--- seeding $SEED_ROWS rows (1 verse = 3 rows)"
DATABASE_URL="$DATABASE_URL" node src/seed.ts --synthetic="$SEED_ROWS"

echo "--- bench table settings"
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f "$SCRIPT_DIR/sql/target-settings.sql"

echo "--- vacuum/analyze after seed"
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 \
  -c "VACUUM (ANALYZE) verse_metrics" \
  -c "VACUUM (ANALYZE) verse_totals"

echo "--- sizes"
psql "$DATABASE_URL" -Atc "SELECT relname, pg_size_pretty(pg_total_relation_size(oid)) FROM pg_class WHERE relname IN ('verse_metrics','verse_totals','dirty') ORDER BY relname"
psql "$DATABASE_URL" -Atc "SELECT 'database', pg_size_pretty(pg_database_size(current_database()))"
