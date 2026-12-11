/** The treasury lane ticks every 20 minutes. */
export const DEFAULT_TREASURY_INTERVAL_MS = 20 * 60_000;
/** 300 bps = 3%: smaller relative moves do not justify a new row version. */
export const DEFAULT_REVALUE_THRESHOLD_BPS = 300;
/** One full pass over the table per hour by default. */
export const DEFAULT_TARGET_CYCLE_SECONDS = 3600;
/** Floor for the per-second budget: small tables still get a workable window. */
export const MIN_BUDGET_PER_SECOND = 10;
/**
 * Ceiling on one statement's window, in rows. A round sized above this runs as
 * multiple committed sub-batches (cursor advancing per sub-batch), so a single
 * statement's cost never grows with the table: the statement budget in db.ts
 * is a fixed 120 s, while the window formula alone would hand the statement a
 * rows/3-row window at any table size. Measured on the million-verse design
 * scale, a 50k-row window values + writes in ~20 s.
 */
export const TREASURY_MAX_WINDOW_ROWS = 50_000;
/**
 * Cursor-schema epoch. Bump when a treasury feed handler is added or its
 * semantics change: the stored cursor is then ignored and the feed restarts at
 * the current head block instead of trusting a cursor written under
 * different handler semantics. Snapshots for rows outside the live window belong
 * to backfill; a newly added handler's earlier events need that one-off backfill,
 * not a full event replay.
 * Subgraph deploys must FULLY reindex (no graft): a graft does not replay the
 * handler rows, so existing verses would keep a null `verseId` and
 * their events could never be mapped back to a verse.
 */
export const TREASURY_EVENT_EPOCH = 1;
