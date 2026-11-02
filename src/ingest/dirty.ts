// dirty queue: per-(chain, verse, lane) retry rows. takeDirty hands out due
// rows without touching counters; attempts increment only when a lane reports
// failure via markDirtyFailed (with backoff pushing next_attempt_at out);
// clearDirty drops rows once processed. After DIRTY_MAX_ATTEMPTS failures a
// row is never taken again — it stays for health reporting and manual or
// reconcile handling. verse_id stays a string on the wire and bigint in code.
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

/** A row is no longer taken once its attempt counter reaches this cap. */
export const DIRTY_MAX_ATTEMPTS = 5;

const DEFAULT_BACKOFF_BASE_MS = 30_000;

export type DirtyStore = {
  /** Add a row if absent; re-enqueueing never resets attempts or the schedule. */
  enqueueDirty(chainId: number, verseId: bigint, lane: DirtyLane): Promise<void>;
  /** Due rows for one lane: attempts below the cap, backoff elapsed, oldest first. */
  takeDirty(lane: DirtyLane, limit: number): Promise<DirtyRow[]>;
  /** Report failure: attempts += 1, exponential backoff, record the error. */
  markDirtyFailed(rows: readonly DirtyRow[], error: string): Promise<void>;
  /** Drop rows the lane processed successfully. */
  clearDirty(rows: readonly DirtyRef[]): Promise<void>;
};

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

    async takeDirty(lane, limit) {
      const { rows } = await pool.query<DirtySelectRow>(
        `SELECT chain_id, verse_id, lane, attempts, next_attempt_at, last_error
         FROM dirty
         WHERE lane = $1::text AND attempts < $2 AND next_attempt_at <= now()
         ORDER BY next_attempt_at ASC, chain_id ASC, verse_id ASC
         LIMIT $3`,
        [lane, DIRTY_MAX_ATTEMPTS, limit],
      );
      return rows.map(toDirtyRow);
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

    async clearDirty(rows) {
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
      await pool.query(
        `DELETE FROM dirty d
         USING ${refs}
         WHERE d.chain_id = refs.chain_id AND d.verse_id = refs.verse_id AND d.lane = refs.lane`,
        params,
      );
    },
  };
}
