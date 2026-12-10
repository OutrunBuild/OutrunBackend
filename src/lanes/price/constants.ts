/** Candidate window span from the current hour start (current + last complete hour). */
export const PRICE_WINDOW_SECONDS = 3600n;

export const PRICE_BATCH_ROWS = 500;
/**
 * Verses per batched write statement. 100 keeps the statement well inside the
 * 5 s statement timeout while amortizing the per-statement commit and round
 * trip, which dominate the lane's write cost at one statement per verse.
 */
export const PRICE_WRITE_BATCH_VERSES = 100;
/** Hours of the 25h history one round ingests during a bootstrap/downtime fill. */
export const GAP_FILL_HOURS = 6n;
export const HOUR_SECONDS = 3600n;
/**
 * Rows per dirty take. A batch size, not the round's work cap: the round is
 * bounded by the write rate, so the lane keeps taking batches until the queue
 * drains or its drain budget is spent.
 */
export const DIRTY_BATCH_ROWS = 500;

// The memecoin is an OutrunERC20Init token whose decimals() is fixed at 18
// (Memeverse src/common/token/OutrunERC20Init.sol, not overridden by Memecoin).
// The uAsset side is NOT hardcoded: a 6-decimal whitelist entry would make a
// hardcoded 18 produce a 1e12-wrong market cap silently, so its decimals are
// read from config/chains.json.
export const MEMECOIN_DECIMALS = 18;
