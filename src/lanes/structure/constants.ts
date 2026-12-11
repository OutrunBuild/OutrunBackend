/** Each round rescans "bookmark − 10 minutes". */
export const STRUCTURE_LOOKBACK_SECONDS = 600n;

/** Batches of 200–1000 rows, sorted by verse_id for lock order. */
export const STRUCTURE_BATCH_ROWS = 500;

/**
 * Rows per dirty take. A batch size, not the round's work cap: the round is
 * bounded by the write rate, so `drainDirty` keeps taking batches until the
 * queue drains or its drain budget is spent.
 */
export const DIRTY_BATCH_ROWS = 500;
export const ZERO_ADDRESS = '0x0000000000000000000000000000000000000000';

// Threshold-change refresh: one of the 9 combos changed -> refresh progress
// for all rows of that (chain, asset). Each write batch is bounded at 200–1000
// rows, so the combo is paged by verse_id and each page is one short statement
// instead of one unbounded UPDATE that cannot fit the 5 s pool
// statement_timeout. The modulo form keeps the integer division exact in
// Postgres numeric and matches derive's truncation at 6 decimals, saturating at
// the numeric(18,6) column bound: floor(g * 100 * 10^6 / t) / 10^6.
export const THRESHOLD_BATCH_ROWS = 1_000;
