/** The daily lane samples at least 100 rows per chain. */
export const DEFAULT_RECONCILE_SAMPLE_SIZE = 100;
/** Target whole-table verification period, in rounds/days. */
export const DEFAULT_RECONCILE_COVERAGE_DAYS = 30;
/** The cadence the worker mounts and the self-gate enforces. */
export const RECONCILE_LANE_MS = 24 * 60 * 60_000;
/** The self-gate's start stamp; the report row keeps the completion + cursors. */
export const RECONCILE_START_ID = 'reconcile-start';
/** Stale cutoff used only to label examined rows in the report. */
export const RECONCILE_STALE_MS = 7 * 24 * 60 * 60_000;
/** Floor for omni-incomplete rows queued per chain per round; grows to rows / coverageDays. */
export const DEFAULT_RECONCILE_OMNI_LIMIT = 1_000;

/**
 * Consecutive daily rounds a Graph-incomplete window is retried before the
 * cursor moves past it. Covers a transient subgraph reindex; a row still absent
 * after this many rounds is treated as permanently gone (redeploy/reorg) and
 * reported instead of stalling the rotation forever.
 */
export const RECONCILE_SAMPLE_HOLD_ROUNDS = 3;

/** Same batch size as the structure lane's supply multicall. */
export const SUPPLY_BATCH = 500;
/** Controls the heartbeat note size while counters stay exact. */
export const MAX_REPORTED_MISMATCHES = 100;
export const HOUR_SECONDS = 3_600n;
