// dirty queue: per-(chain, verse, lane) retry rows. takeDirty hands out due
// rows without touching counters; attempts increment only when a lane reports
// failure via markDirtyFailed (with backoff pushing next_attempt_at out);
// clearDirty drops rows once processed. Each row also carries an
// `invalidated_at` stamp: a consumer that settles a snapshot clears only rows
// invalidated at or before the snapshot it read, so an event that arrives
// while the read is in flight is never swallowed. After DIRTY_MAX_ATTEMPTS failures a row
// is never taken again — it stays for health reporting and manual or reconcile
// handling. verse_id stays a string on the wire and bigint in code.
import type { Pool } from 'pg';

export type DirtyLane = 'structure' | 'price' | 'treasury';

/** Identity of one dirty row = the table's primary key. */
export type DirtyRef = {
  chainId: number;
  verseId: bigint;
  lane: DirtyLane;
};

/** A row as taken from the queue: identity plus its current retry state. */
export type DirtyRow = DirtyRef & {
  attempts: number;
  nextAttemptAt: Date;
  lastError: string | null;
};

/** A row is not taken once its attempt counter reaches this cap. */
export const DIRTY_MAX_ATTEMPTS = 5;

/**
 * Stable per-row key for in-memory bookkeeping — e.g. a drain round's
 * attempted set: a row failed mid-round gets a backoff that can elapse before
 * the round ends, and re-taking it would spend a second attempt against
 * `DIRTY_MAX_ATTEMPTS` for the same evidence.
 */
export function dirtyRefKey(row: DirtyRef): string {
  return `${row.chainId}:${row.verseId.toString()}`;
}

const DEFAULT_BACKOFF_BASE_MS = 30_000;

export type DirtyStore = {
  /**
   * Add a row if absent. Re-enqueueing never resets attempts or the schedule,
   * and it does not stamp a new invalidation: a same-fault retry is not new
   * evidence.
   */
  enqueueDirty(chainId: number, verseId: bigint, lane: DirtyLane): Promise<void>;
  /** Due rows for one lane: attempts below the cap, backoff elapsed, oldest first.
   *  `excludeChainIds` skips chains a caller cannot serve this round (e.g. an
   *  unready indexer): their rows must not fill the take window and starve the
   *  rows behind them, and they are not touched (no attempt, no new schedule). */
  takeDirty(
    lane: DirtyLane,
    limit: number,
    options?: { excludeChainIds?: readonly number[] },
  ): Promise<DirtyRow[]>;
  /**
   * Due row for one `(chain_id, verse_id, lane)` primary key: attempts below
   * the cap and backoff elapsed, or null when missing, backed off, or
   * exhausted.
   */
  getDirty?(chainId: number, verseId: bigint, lane: DirtyLane): Promise<DirtyRow | null>;
  /** Report failure: attempts += 1, exponential backoff, record the error. */
  markDirtyFailed(rows: readonly DirtyRow[], error: string): Promise<void>;
  /**
   * Drop rows a lane settled successfully. With `settledAt` (the DB clock
   * captured before the read that produced the settled state), a row whose
   * invalidation is newer is kept: it describes a change the read could not
   * have seen. Omit it only where the settled state has no such window.
   */
  clearDirty(rows: readonly DirtyRef[], settledAt?: Date | string): Promise<void>;
  /**
   * Stamp a NEW invalidation on every named row (`invalidated_at = now()`), so
   * an in-flight settle cannot clear it. Attempts/backoff reset only for rows
   * at DIRTY_MAX_ATTEMPTS, so a healthy row keeps its backoff. Returns the
   * number of rows stamped.
   */
  invalidateDirty(rows: readonly DirtyRef[]): Promise<number>;
  /**
   * Batch enqueue-or-invalidate in one upsert (chunked): a missing row is
   * inserted at attempts 0, an exhausted row is revived, and a healthy row
   * keeps its attempts and backoff — every named row gets a fresh stamp. Used
   * by the treasury event feed, whose page cap would otherwise be thousands of
   * round-trips.
   */
  enqueueOrReviveDirty?(rows: readonly DirtyRef[]): Promise<void>;
};

/**
 * Re-enter a row for a new upstream event (or the reconcile lane's repair
 * path), then make sure it is queued. Every call stamps a fresh invalidation;
 * rows still under the attempt cap keep their current backoff. The ordinary
 * enqueue path stays DO NOTHING, so same-fault retries still hit the cap.
 */
export async function requeueDirty(
  dirty: Pick<DirtyStore, 'enqueueDirty' | 'invalidateDirty' | 'enqueueOrReviveDirty'>,
  chainId: number,
  verseId: bigint,
  lane: DirtyLane,
): Promise<void> {
  // The single-upsert form is what the production store implements; test
  // doubles that only expose the two primitive calls still work.
  if (dirty.enqueueOrReviveDirty !== undefined) {
    await dirty.enqueueOrReviveDirty([{ chainId, verseId, lane }]);
    return;
  }
  await dirty.invalidateDirty([{ chainId, verseId, lane }]);
  await dirty.enqueueDirty(chainId, verseId, lane);
}

/**
 * Batch form of `requeueDirty`: uses the single-upsert `enqueueOrReviveDirty`
 * when available, falling back to `invalidateDirty` + per-ref `enqueueDirty`
 * for test doubles that only implement the two primitives.
 */
export async function requeueDirtyBatch(
  dirty: Pick<DirtyStore, 'enqueueDirty' | 'invalidateDirty' | 'enqueueOrReviveDirty'>,
  refs: readonly DirtyRef[],
): Promise<void> {
  if (refs.length === 0) return;
  if (dirty.enqueueOrReviveDirty !== undefined) {
    await dirty.enqueueOrReviveDirty(refs);
    return;
  }
  await dirty.invalidateDirty(refs);
  for (const ref of refs) {
    await dirty.enqueueDirty(ref.chainId, ref.verseId, ref.lane);
  }
}

type DirtySelectRow = {
  chain_id: number;
  verse_id: string;
  lane: DirtyLane;
  attempts: number;
  next_attempt_at: Date;
  last_error: string | null;
};

function toDirtyRow(row: DirtySelectRow): DirtyRow {
  return {
    chainId: row.chain_id,
    verseId: BigInt(row.verse_id),
    lane: row.lane,
    attempts: row.attempts,
    nextAttemptAt: row.next_attempt_at,
    lastError: row.last_error,
  };
}

/** Shared tuple builder: pushes bound values and returns `(VALUES ...) AS refs(...)`. */
function refsExpression<Row extends DirtyRef>(
  columns: readonly (readonly [name: string, cast: string])[],
  rows: readonly Row[],
  rowValues: (row: Row) => (string | number | Date | null)[],
  params: (string | number | Date | null)[],
): string {
  const tuples = rows.map((row) => {
    const values = rowValues(row);
    const placeholders = values.map((value, index) => {
      params.push(value);
      return `$${params.length}::${columns[index]![1]}`;
    });
    return `(${placeholders.join(', ')})`;
  });
  return `(VALUES ${tuples.join(', ')}) AS refs(${columns.map(([name]) => name).join(', ')})`;
}

export function createDirtyStore(
  pool: Pool,
  options: { backoffMsAt?: (attemptsAfterFailure: number) => number } = {},
): DirtyStore {
  const backoffMsAt =
    options.backoffMsAt ??
    ((attemptsAfterFailure: number) => DEFAULT_BACKOFF_BASE_MS * 2 ** (attemptsAfterFailure - 1));

  return {
    async enqueueDirty(chainId, verseId, lane) {
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         VALUES ($1, $2, $3, 0, now())
         ON CONFLICT (chain_id, verse_id, lane) DO NOTHING`,
        [chainId, verseId.toString(), lane],
      );
    },

    async takeDirty(lane, limit, options) {
      const { rows } = await pool.query<DirtySelectRow>(
        `SELECT chain_id, verse_id, lane, attempts, next_attempt_at, last_error
         FROM dirty
         WHERE lane = $1::text AND attempts < $2 AND next_attempt_at <= now()
           AND chain_id <> ALL($4::int[])
         ORDER BY next_attempt_at ASC, chain_id ASC, verse_id ASC
         LIMIT $3`,
        [lane, DIRTY_MAX_ATTEMPTS, limit, [...(options?.excludeChainIds ?? [])]],
      );
      return rows.map(toDirtyRow);
    },

    async getDirty(chainId, verseId, lane) {
      const { rows } = await pool.query<DirtySelectRow>(
        `SELECT chain_id, verse_id, lane, attempts, next_attempt_at, last_error
         FROM dirty
         WHERE chain_id = $1::int AND verse_id = $2::numeric AND lane = $3::text
           AND attempts < $4 AND next_attempt_at <= now()`,
        [chainId, verseId.toString(), lane, DIRTY_MAX_ATTEMPTS],
      );
      return rows[0] === undefined ? null : toDirtyRow(rows[0]);
    },

    async markDirtyFailed(rows, error) {
      if (rows.length === 0) return;
      const params: (string | number | Date | null)[] = [];
      const refs = refsExpression(
        [
          ['chain_id', 'int'],
          ['verse_id', 'numeric'],
          ['lane', 'text'],
          ['backoff_ms', 'bigint'],
        ],
        rows,
        (row) => [row.chainId, row.verseId.toString(), row.lane, backoffMsAt(row.attempts + 1)],
        params,
      );
      params.push(error);
      await pool.query(
        `UPDATE dirty d
         SET attempts = d.attempts + 1,
             next_attempt_at = now() + (refs.backoff_ms * interval '1 millisecond'),
             last_error = $${params.length}::text
         FROM ${refs}
         WHERE d.chain_id = refs.chain_id AND d.verse_id = refs.verse_id AND d.lane = refs.lane`,
        params,
      );
    },

    async clearDirty(rows, settledAt) {
      if (rows.length === 0) return;
      const params: (string | number | Date | null)[] = [];
      const refs = refsExpression(
        [
          ['chain_id', 'int'],
          ['verse_id', 'numeric'],
          ['lane', 'text'],
        ],
        rows,
        (row) => [row.chainId, row.verseId.toString(), row.lane],
        params,
      );
      const settled =
        settledAt === undefined
          ? ''
          : ` AND d.invalidated_at <= $${params.length + 1}::timestamptz`;
      if (settledAt !== undefined) params.push(settledAt);
      await pool.query(
        `DELETE FROM dirty d
         USING ${refs}
         WHERE d.chain_id = refs.chain_id AND d.verse_id = refs.verse_id AND d.lane = refs.lane${settled}`,
        params,
      );
    },

    async invalidateDirty(rows) {
      if (rows.length === 0) return 0;
      const params: (string | number | Date | null)[] = [];
      const refs = refsExpression(
        [
          ['chain_id', 'int'],
          ['verse_id', 'numeric'],
          ['lane', 'text'],
        ],
        rows,
        (row) => [row.chainId, row.verseId.toString(), row.lane],
        params,
      );
      params.push(DIRTY_MAX_ATTEMPTS);
      const result = await pool.query(
        `UPDATE dirty d
         SET invalidated_at = now(),
             attempts = CASE WHEN d.attempts >= $${params.length}::int THEN 0 ELSE d.attempts END,
             next_attempt_at = CASE WHEN d.attempts >= $${params.length}::int THEN now() ELSE d.next_attempt_at END
         FROM ${refs}
         WHERE d.chain_id = refs.chain_id AND d.verse_id = refs.verse_id AND d.lane = refs.lane`,
        params,
      );
      return result.rowCount ?? 0;
    },

    async enqueueOrReviveDirty(rows) {
      if (rows.length === 0) return;
      // De-duplicate the batch: ON CONFLICT DO UPDATE cannot touch the same
      // row twice in one statement.
      const seen = new Set<string>();
      const unique = rows.filter((row) => {
        const key = `${row.chainId}:${row.verseId.toString()}:${row.lane}`;
        if (seen.has(key)) return false;
        seen.add(key);
        return true;
      });
      // Lock rows in primary-key order so concurrent batch upserts do not
      // acquire overlapping locks in opposite directions across chunks.
      unique.sort((left, right) => {
        if (left.chainId !== right.chainId) return left.chainId - right.chainId;
        if (left.verseId !== right.verseId) return left.verseId < right.verseId ? -1 : 1;
        return left.lane < right.lane ? -1 : left.lane > right.lane ? 1 : 0;
      });
      // 1000 refs × 3 params keeps every statement well under the Postgres
      // parameter cap and bounds the VALUES list even at a 9k-ref page cap.
      for (let offset = 0; offset < unique.length; offset += 1_000) {
        const chunk = unique.slice(offset, offset + 1_000);
        const params: (string | number | Date | null)[] = [];
        const refs = refsExpression(
          [
            ['chain_id', 'int'],
            ['verse_id', 'numeric'],
            ['lane', 'text'],
          ],
          chunk,
          (row) => [row.chainId, row.verseId.toString(), row.lane],
          params,
        );
        params.push(DIRTY_MAX_ATTEMPTS);
        await pool.query(
          `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
           SELECT refs.chain_id, refs.verse_id, refs.lane, 0, now()
           FROM ${refs}
           ON CONFLICT (chain_id, verse_id, lane) DO UPDATE
           SET invalidated_at = now(),
               attempts = CASE WHEN dirty.attempts >= $${params.length}::int THEN 0 ELSE dirty.attempts END,
               next_attempt_at = CASE WHEN dirty.attempts >= $${params.length}::int THEN now() ELSE dirty.next_attempt_at END`,
          params,
        );
      }
    },
  };
}
