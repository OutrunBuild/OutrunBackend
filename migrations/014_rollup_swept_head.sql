-- Up migration
-- The decay gate needs the subgraph's indexed head at the time a sweep
-- completed, not the worker's wall clock: `swept_at` only proves the sweep
-- finished, and a sweep can finish against an indexer that is still behind the
-- chain. A stored APR may only decay to 0 when that head was fresh at sweep
-- completion (`swept_head`) and the current round's incremental head is fresh
-- (`failures = 0`). `swept_head` is intentionally not compared to the current
-- clock: the weekly re-sweep would otherwise close the gate for most of the
-- week. A NULL `swept_head` (pre-migration state or a sweep that saw no head)
-- keeps the decay closed until a fresh sweep records one.
ALTER TABLE rollup_apr_state ADD COLUMN swept_head bigint;

-- Down migration
ALTER TABLE rollup_apr_state DROP COLUMN swept_head;
