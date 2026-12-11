# ADR 4: Patch the `node-pg-migrate` ledger order and guard it with a test

- Status: accepted
- Date: 2026-12-11

## Context

Migrations are append-only, and `node-pg-migrate` records applied migrations in
`pgmigrations`. The runner reads that ledger in `run_on` order. `run_on` is a
wall-clock timestamp taken at each migration's transaction start, so a clock
that steps backward (for example an NTP correction on a VM) makes a later
migration look older than an earlier one. Later runner calls then fail their
order check, and with `--no-check-order` a `down` can pick the wrong migration.

## Decision

Patch the ledger read to use insertion order and keep the patch under test.

- Pin a pnpm patch (`patchedDependencies: node-pg-migrate@9.0.1`) that changes
  the ledger query to `ORDER BY id` in both the bundled and legacy runners.
- Keep the dependency version, the patch, and `tests/migrations.test.ts` in
  sync. Do not upgrade or replace `node-pg-migrate` without re-applying the
  patch and re-proving it with the test.
- The test rewrites `run_on` so every migration after the first looks one hour
  older, then asserts that `up` is a no-op, `down 1` reverts the newest
  migration, and `up` re-applies it. It restores the original timestamps in a
  `finally`.

## Consequences

- Applied order is the ledger's identity order regardless of wall-clock
  changes; a backwards clock step no longer reorders migrations or misdirects
  `down`.
- The dependency is pinned to 9.0.1. An upgrade is deliberate work: re-apply
  or replace the patch, run the guard, and verify the full migration suite.
- Migrations remain append-only. Applied files are never deleted, reordered,
  or rewritten; a schema change is a new numbered migration.
- The guard manipulates the shared test ledger and restores it in a `finally`;
  the database suite runs sequentially because all database tests share one
  test database.
