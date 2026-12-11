import { HOUR_BUCKET_RETENTION_SECONDS } from '../../ingest/hour-buckets.ts';

/** 25 hourly buckets are retained; older ones are deleted. */
export const VOLUME_RETENTION_SECONDS = HOUR_BUCKET_RETENTION_SECONDS;
/** The sum covers the 24 full hours plus the current partial bucket. */
export const VOLUME_WINDOW_HOURS = 24n;
export const HOUR_SECONDS = 3600n;
/**
 * Verses per batched volume write. One statement per verse would pay a round
 * trip and a commit per candidate on every hourly round; this amortizes both
 * while keeping the statement inside the 5 s timeout.
 */
export const VOLUME_WRITE_BATCH_VERSES = 100;
export const DAY_SECONDS = 86_400n;
export const APR_WINDOW_DAYS = 7n;
/** Re-read this much before the watermark so a boundary write is never lost. */
export const APR_WATERMARK_OVERLAP_SECONDS = 600n;
export const APR_SCALE = 1_000_000n;
/** One vault maps to at most one verse; keep each mapping request under the cap. */
export const VERSE_MAP_BATCH = 500;
/**
 * APR rows per batched write. The weekly sweep can visit 50k vaults in one
 * round; one statement per vault would put 50k pool checkouts into a single
 * round, the same contention shape the volume writes had.
 */
export const APR_WRITE_BATCH_VERSES = 100;
/** Sweep pages per round; the stored cursor resumes the rest next round. */
export const SWEEP_PAGES_PER_ROUND = 50;
/** The first sweep gets a larger budget so a cold start is not a 20-round ramp. */
export const BOOTSTRAP_SWEEP_PAGES_PER_ROUND = 200;
/**
 * Changed-vault pages per round. The loop has no persisted page cursor, so the
 * cap advances the APR watermark to the last processed page and the next round
 * re-reads from there (overlap); this bounds one round without losing progress.
 */
export const CHANGED_PAGES_PER_ROUND = 50;
/** A completed sweep is redone weekly to heal vaults whose verse mapping arrived late. */
export const SWEEP_INTERVAL_SECONDS = 7n * DAY_SECONDS;
/**
 * A chain whose last completed sweep is older than this does not prove its
 * APR anchors are fresh: its rows stop decaying (fail closed). The extra day
 * covers a weekly re-sweep, which keeps the previous completion time.
 */
export const DECAY_FRESHNESS_SECONDS = SWEEP_INTERVAL_SECONDS + DAY_SECONDS;
/**
 * A completed sweep only proves the backlog walk ended; it does not prove the
 * indexer had caught up when it ended. The decay therefore also requires the
 * subgraph's indexed head at sweep time to be this close to the wall clock.
 * A stale head cannot prove the absence of a newer accrual, so the stored APR
 * is kept instead of being turned into a fabricated 0.
 */
export const DECAY_HEAD_FRESHNESS_SECONDS = 3600n;
/** Consecutive degraded rounds before the lane reports a health error. */
export const APR_FAILURE_THRESHOLD = 3;
/** Rows per decay UPDATE batch; each write batch is kept small. */
export const DECAY_BATCH_ROWS = 1000;
/** Bound one round's decay work; the rest resumes next round. */
export const DECAY_BATCHES_PER_ROUND = 50;
