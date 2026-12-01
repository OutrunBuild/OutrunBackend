// sync_state access: the per-chain watermark (lastActivityAt ts, verseId) and
// scanned progress (ts, block). Both advance monotonically — a stale write
// never moves a cursor backwards, and readWatermark never mutates anything.
// bigint/numeric columns travel as strings on the wire and convert to bigint
// exactly once at this boundary; they never pass through Number.
import type { Pool } from 'pg';

export type Watermark = {
  lastActivityTs: bigint;
  lastActivityVerse: bigint | null;
};

export type WatermarkStore = {
  /** Current watermark for a chain, or null before the first advance. */
  readWatermark(chainId: number): Promise<Watermark | null>;
  /** Move the watermark to (ts, verseId) unless it already is at or past it. */
  advanceWatermark(chainId: number, ts: bigint, verseId: bigint): Promise<Watermark>;
  /** Move scanned progress to (ts, block) unless it already is at or past it. */
  advanceScanned(chainId: number, ts: bigint, block: bigint): Promise<void>;
};

type SyncStateRow = {
  last_activity_ts: string;
  last_activity_verse: string | null;
};

// Insert-first values seed a missing row (watermark scan base 0); the conflict
// arm only fires when the incoming keyset tuple is strictly newer. verseId
// compares numerically (numeric column), matching how the watermark is keyed.
const ADVANCE_WATERMARK_SQL = `
  INSERT INTO sync_state
    (chain_id, last_activity_ts, last_activity_verse, scanned_through_ts, scanned_through_block, updated_at)
  VALUES ($1, $2, $3, 0, 0, now())
  ON CONFLICT (chain_id) DO UPDATE
  SET last_activity_ts = EXCLUDED.last_activity_ts,
      last_activity_verse = EXCLUDED.last_activity_verse,
      updated_at = now()
  WHERE sync_state.last_activity_ts < EXCLUDED.last_activity_ts
     OR (sync_state.last_activity_ts = EXCLUDED.last_activity_ts
         AND (sync_state.last_activity_verse IS NULL
              OR sync_state.last_activity_verse < EXCLUDED.last_activity_verse))`;

// `scanned_through_block` is the same-ts tie-break in the WHERE below, not a
// display-only column: a stale page must not move the cursor backwards.
const ADVANCE_SCANNED_SQL = `
  INSERT INTO sync_state
    (chain_id, last_activity_ts, last_activity_verse, scanned_through_ts, scanned_through_block, updated_at)
  VALUES ($1, 0, NULL, $2, $3, now())
  ON CONFLICT (chain_id) DO UPDATE
  SET scanned_through_ts = EXCLUDED.scanned_through_ts,
      scanned_through_block = EXCLUDED.scanned_through_block,
      updated_at = now()
  WHERE sync_state.scanned_through_ts < EXCLUDED.scanned_through_ts
     OR (sync_state.scanned_through_ts = EXCLUDED.scanned_through_ts
         AND sync_state.scanned_through_block < EXCLUDED.scanned_through_block)`;

export function createWatermarkStore(pool: Pool): WatermarkStore {
  const readWatermark = async (chainId: number): Promise<Watermark | null> => {
    const { rows } = await pool.query<SyncStateRow>(
      'SELECT last_activity_ts, last_activity_verse FROM sync_state WHERE chain_id = $1',
      [chainId],
    );
    const row = rows[0];
    if (row === undefined) return null;
    return {
      lastActivityTs: BigInt(row.last_activity_ts),
      lastActivityVerse:
        row.last_activity_verse === null ? null : BigInt(row.last_activity_verse),
    };
  };

  return {
    readWatermark,

    async advanceWatermark(chainId, ts, verseId) {
      await pool.query(ADVANCE_WATERMARK_SQL, [chainId, ts.toString(), verseId.toString()]);
      const current = await readWatermark(chainId);
      if (current === null) {
        // Unreachable: the upsert above either updated or inserted the row.
        throw new Error(`sync_state row for chain ${chainId} vanished mid-advance`);
      }
      return current;
    },

    async advanceScanned(chainId, ts, block) {
      await pool.query(ADVANCE_SCANNED_SQL, [chainId, ts.toString(), block.toString()]);
    },
  };
}

export type HeartbeatOptions = {
  /** service_heartbeat.id; one row per id (default: the worker's own beat). */
  id?: string;
  note?: string;
};

/** Upsert one heartbeat row: first beat inserts, later beats refresh beat_at. */
export async function beatHeartbeat(
  pool: Pool,
  options: HeartbeatOptions = {},
): Promise<void> {
  await pool.query(
    `INSERT INTO service_heartbeat (id, beat_at, note)
     VALUES ($1, now(), $2)
     ON CONFLICT (id) DO UPDATE SET beat_at = now(), note = EXCLUDED.note`,
    [options.id ?? 'worker', options.note ?? null],
  );
}
