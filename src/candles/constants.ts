/*** 1-minute candles are retained for 30 days; 1-hour candles are archived permanently. */
export const CANDLE_RETENTION_SECONDS = 30n * 86_400n;

/** Rows per batched upsert into `verse_candle_1m` / `verse_candle_1h`. */
export const CANDLE_BATCH_ROWS = 500;
