// Row-write pacing shared by every lane in the process.
//
// Spec §12 budgets ONE total write rate (~500 rows/s default, ~860 rows/s at
// 10% activity), but a separate pacer per lane at 500 rows/s would permit four
// times that budget. Lanes therefore take the SAME limiter for the same rate:
// the shared instance counts every lane's rows against one window.
//
// The clock starts at the first write, not at construction. Lanes spend minutes
// reading the Graph before their first write; a construction-time clock would
// let all of that elapsed time accrue into one unbounded write burst.

export type Pacer = { pace(rows: number): Promise<void> };

export function createPacer(rowsPerSecond: number): Pacer {
  let startedAt: number | null = null;
  let rows = 0;
  return {
    async pace(count: number) {
      if (!Number.isFinite(rowsPerSecond) || rowsPerSecond <= 0) return;
      if (startedAt === null) startedAt = Date.now();
      rows += count;
      const remaining = (rows * 1000) / rowsPerSecond - (Date.now() - startedAt);
      if (remaining > 1) await new Promise((resolve) => setTimeout(resolve, remaining));
    },
  };
}

const sharedLimiters = new Map<number, Pacer>();

/**
 * Process-wide limiter for one rate. Every lane on the same rate shares the
 * counter; a non-positive rate disables pacing with a private no-op pacer.
 */
export function createSharedWritePacer(rowsPerSecond: number): Pacer {
  if (!Number.isFinite(rowsPerSecond) || rowsPerSecond <= 0) return createPacer(rowsPerSecond);
  const existing = sharedLimiters.get(rowsPerSecond);
  if (existing !== undefined) return existing;
  const created = createPacer(rowsPerSecond);
  sharedLimiters.set(rowsPerSecond, created);
  return created;
}
