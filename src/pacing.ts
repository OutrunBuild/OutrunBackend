// Row-write pacing shared by every worker lane (treasury included; its
// rotation budget sizes a pass, while this limiter caps the process-wide rate).
//
// The process budgets ONE total write rate (`WRITE_RATE`, ~2000 rows/s default);
// a separate pacer per lane would multiply that budget by the lane count, so
// lanes take the SAME limiter for the same rate: the shared instance counts
// every lane's rows against one window.
//
// The clock starts at the first write, not at construction. Lanes spend minutes
// reading the Graph before their first write; a construction-time clock would
// let all of that elapsed time accrue into one unbounded write burst.
//
// Schedule, not accumulated credit: each call reserves its budget on a monotonic
// next-write timestamp and returns when its last slot starts. Reservations are
// made in bounded slices (PACER_CHUNK_ROWS) with an await between slices, so a
// batch-sized call cannot queue another lane's small write behind the whole
// batch; the slice sum is the same budget. The first call is immediate; a later
// call waits only for the part of its slots the previous writes did not already
// spend. A write that overran its slot is not penalized, and idle time never
// becomes a license to burst.

export type Pacer = { pace(rows: number, signal?: AbortSignal): Promise<void> };

/** Bounded reservation slice: at 2000 rows/s one slice is 16 ms of budget. */
const PACER_CHUNK_ROWS = 32;

function abortReason(signal: AbortSignal): unknown {
  return signal.reason ?? new DOMException('Aborted', 'AbortError');
}

export function createPacer(rowsPerSecond: number): Pacer {
  if (!Number.isFinite(rowsPerSecond) || rowsPerSecond <= 0) {
    return {
      async pace(_rows: number, signal?: AbortSignal) {
        if (signal?.aborted) throw abortReason(signal);
      },
    };
  }
  let nextAt: number | null = null; // monotonic performance.now()
  return {
    async pace(count: number, signal?: AbortSignal) {
      if (signal?.aborted) throw abortReason(signal);
      if (!Number.isFinite(count) || count <= 0) return;
      let remaining = count;
      while (remaining > 0) {
        if (signal?.aborted) throw abortReason(signal);
        const chunk = Math.min(remaining, PACER_CHUNK_ROWS);
        remaining -= chunk;
        const now = performance.now();
        const cost = (chunk * 1000) / rowsPerSecond;
        if (nextAt === null) nextAt = now;
        const scheduled = Math.max(now, nextAt);
        nextAt = scheduled + cost;
        const wait = scheduled - now;
        if (wait <= 1) continue;
        if (signal === undefined) {
          await new Promise((resolve) => setTimeout(resolve, wait));
          continue;
        }
        await new Promise<void>((resolve, reject) => {
          const onAbort = (): void => {
            clearTimeout(timer);
            reject(abortReason(signal));
          };
          const timer = setTimeout(() => {
            signal.removeEventListener('abort', onAbort);
            resolve();
          }, wait);
          signal.addEventListener('abort', onAbort, { once: true });
        });
      }
    },
  };
}

const sharedLimiters = new Map<number, Pacer>();

/**
 * Process-wide limiter for one rate. Every lane on the same rate shares the
 * counter; a non-positive rate disables pacing with a private no-op pacer.
 *
 * Billing unit is the row version: a paced write charges the rowCount its statement
 * reported (verse_metrics / verse_totals payload rows only — dirty, sync_state and
 * heartbeat bookkeeping is not charged). The treasury lane uses the same limiter
 * in the worker; the backfill CLI has its own process-local limiter and `--rate`.
 */
export function createSharedWritePacer(rowsPerSecond: number): Pacer {
  if (!Number.isFinite(rowsPerSecond) || rowsPerSecond <= 0) return createPacer(rowsPerSecond);
  const existing = sharedLimiters.get(rowsPerSecond);
  if (existing !== undefined) return existing;
  const created = createPacer(rowsPerSecond);
  sharedLimiters.set(rowsPerSecond, created);
  return created;
}
