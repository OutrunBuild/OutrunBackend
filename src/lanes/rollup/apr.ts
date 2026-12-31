import { type Pool } from 'pg';

import { chunked as chunkedBy } from '../../chunk.ts';
import { canRetryPerRow, queryWithRetry as query } from '../../db.ts';
import { errorMessageOf } from '../../redact.ts';

import {
  APR_SCALE,
  APR_WINDOW_DAYS,
  APR_WRITE_BATCH_VERSES,
  DAY_SECONDS,
  DECAY_BATCHES_PER_ROUND,
  DECAY_FRESHNESS_SECONDS,
  VERSE_MAP_BATCH,
} from './constants.ts';
import type { AprState, RollupRoundContext, RollupVault } from './types.ts';

export function errorMessage(error: unknown): string {
  return errorMessageOf(error);
}

export function byBigint(a: bigint, b: bigint): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Exact fixed-point rendering of an integer scaled by `scale` (10^6 here). */
function formatScaled(scaled: bigint, scale: bigint): string {
  const negative = scaled < 0n;
  const magnitude = negative ? -scaled : scaled;
  const whole = magnitude / scale;
  const fraction = (magnitude % scale).toString().padStart(6, '0');
  return `${negative ? '-' : ''}${whole}.${fraction}`;
}

/**
 * `(lastRate / startRate7d − 1) × 365 / 7`, as a ratio kept in
 * numeric(20,6), from the mapping-maintained `Vault` row. The window is the one
 * ending at the latest accrual: a vault younger than the window has no value
 * (null), and an accrual older than the window means the share price did not
 * move inside it (a real 0). A zero rate is a malformed row, never a fabricated
 * 0.
 */
export function computeVaultApr(vault: RollupVault, nowSec: bigint): string | null {
  const windowSeconds = APR_WINDOW_DAYS * DAY_SECONDS;
  if (vault.deployedAt <= 0n || vault.lastRateAt < vault.deployedAt) return null;
  if (nowSec - vault.deployedAt < windowSeconds) return null;
  // A malformed rate is unknown, not a quiet window: validate before the
  // stale-window conclusion can turn it into a fabricated 0.
  if (vault.startRate7d <= 0n || vault.lastRate <= 0n) return null;
  if (vault.lastRateAt <= nowSec - windowSeconds) return '0.000000';
  const change = vault.lastRate - vault.startRate7d;
  if (change === 0n) return '0.000000';
  // One exact division; truncation only at the final representable digit.
  return formatScaled(
    (change * 365n * APR_SCALE) / (vault.startRate7d * APR_WINDOW_DAYS),
    APR_SCALE,
  );
}

export async function readAprState(pool: Pool, chainId: number): Promise<AprState | null> {
  const { rows } = await pool.query<{
    changed_through: string | null;
    sweep_cursor: string | null;
    swept_at: string | null;
    swept_head: string | null;
    failures: number;
    bootstrapped: boolean;
  }>(
    `SELECT changed_through::text AS changed_through, sweep_cursor, swept_at::text AS swept_at,
            swept_head::text AS swept_head, failures, bootstrapped
     FROM rollup_apr_state WHERE chain_id = $1`,
    [chainId],
  );
  const row = rows[0];
  if (row === undefined) return null;
  return {
    changedThrough: row.changed_through === null ? null : BigInt(row.changed_through),
    sweepCursor: row.sweep_cursor,
    sweptAt: row.swept_at === null ? null : BigInt(row.swept_at),
    sweptHead: row.swept_head === null ? null : BigInt(row.swept_head),
    failures: row.failures,
    bootstrapped: row.bootstrapped,
  };
}

type AprPageOutcome = {
  /** The mapping read failed: no row state on this page can be trusted. */
  readFailed: boolean;
  /** False when at least one row could not be settled (write failed or row missing). */
  ok: boolean;
  /** Verse ids whose guarded UPDATE matched nothing (values equal, or the row is missing). */
  noWrite: bigint[];
  /** Oldest accrual among unsettled rows, for the caller's rewind-to-retry. */
  minUnsettleAnchor: bigint | null;
};

type AprPageWriter = (
  chainId: number,
  vaults: readonly RollupVault[],
  sourceFresh: boolean,
) => Promise<AprPageOutcome>;

/**
 * Build the per-page APR writer. The write outcome is per page, so the row and
 * batch writers stay nested in this closure; the round state they share is
 * mutated by reference through the context.
 */
export function createAprWriter(ctx: RollupRoundContext): AprPageWriter {
  const { deps, log, now, pacer, resolvedApr, aprTouched, writtenVerses } = ctx;

  return async function writeAprPage(
    chainId: number,
    vaults: readonly RollupVault[],
    sourceFresh: boolean,
  ): Promise<AprPageOutcome> {
    const outcome: AprPageOutcome = {
      readFailed: false,
      ok: true,
      noWrite: [],
      minUnsettleAnchor: null,
    };
    const trackUnsettle = (anchor: bigint) => {
      if (outcome.minUnsettleAnchor === null || anchor < outcome.minUnsettleAnchor) {
        outcome.minUnsettleAnchor = anchor;
      }
    };
    if (vaults.length === 0) return outcome;
    const mapping = new Map<string, bigint>();
    const uniqueVaults = [...new Set(vaults.map((vault) => vault.vault.toLowerCase()))];
    for (const batch of chunkedBy(uniqueVaults, VERSE_MAP_BATCH)) {
      try {
        const found = await deps.reader.fetchVerseIdsByVault(chainId, batch, deps.signal);
        for (const [vault, verseId] of found) mapping.set(vault, verseId);
      } catch (error) {
        if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
        log.error(
          { chainId, error: errorMessage(error) },
          'rollup lane verse mapping read failed; APR is not advanced this round',
        );
        outcome.readFailed = true;
        return outcome;
      }
    }

    const entries: Array<{ vault: RollupVault; verseId: bigint }> = [];
    for (const vault of vaults) {
      const verseId = mapping.get(vault.vault.toLowerCase());
      // The deploy handler writes the Verse row and its Vault in one block, so an
      // unmapped vault is an indexer inconsistency, not a transient read; the next
      // weekly sweep (or that vault's next accrual) maps it once the verse exists.
      if (verseId !== undefined) entries.push({ vault, verseId });
    }
    // Stable verse_id order keeps the batch statements and per-row fallbacks
    // deterministic; PostgreSQL may still acquire row locks in another order,
    // so a deadlock is retried once and aborts the round if it recurs.
    entries.sort((a, b) => byBigint(a.verseId, b.verseId));

    type AprWrite = {
      verseId: bigint;
      key: string;
      apr: string | null;
      lastRateAt: string | null;
      /** Raw accrual time: the caller rewinds the watermark onto it. */
      anchor: bigint;
    };
    const rows: AprWrite[] = [];
    for (const { vault, verseId } of entries) {
      const key = verseId.toString();
      // Product design: one settlement vault per verse, so the first chain wins.
      if (resolvedApr.has(key)) continue;
      resolvedApr.add(key);
      aprTouched.add(key);
      const degraded =
        vault.deployedAt <= 0n ||
        vault.lastRateAt < vault.deployedAt ||
        vault.lastRate <= 0n ||
        vault.startRate7d <= 0n;
      const apr = computeVaultApr(vault, now);
      // The stale-window 0 asserts the vault produced no accrual for a whole
      // window. That inference is only valid when the source head is fresh; a
      // stale head cannot distinguish "quiet" from "not indexed yet". Keep the
      // stored APR and anchor, and let the next round retry.
      if (!sourceFresh && vault.lastRateAt <= now - APR_WINDOW_DAYS * DAY_SECONDS) continue;
      // A degraded row keeps no accrual anchor: the quiet-window decay must not
      // turn a failed read into a fabricated 0.
      const lastRateAt = degraded ? null : vault.lastRateAt.toString();
      rows.push({ verseId, key, apr, lastRateAt, anchor: vault.lastRateAt });
    }

    /** One-row write: also the per-row fallback and the test seam's degrade path. */
    const writeAprRow = async (row: AprWrite): Promise<void> => {
      try {
        if (deps.hooks?.failVerseWrite?.(row.verseId) === true) {
          // A row-scoped numeric failure exercises the degrade path; any other
          // error class aborts the round instead of degrading one row.
          throw Object.assign(new Error('forced APR write failure (test seam)'), {
            code: '22003',
          });
        }
        const result = await query(
          deps.pool,
          `UPDATE verse_totals
           SET staking_apr = $2::numeric, last_rate_at = $3::bigint,
               apr_chain_id = $4::int, updated_at = now()
           WHERE verse_id = $1::numeric
             AND (staking_apr IS DISTINCT FROM $2::numeric
                  OR last_rate_at IS DISTINCT FROM $3::bigint
                  OR apr_chain_id IS DISTINCT FROM $4::int)`,
          [row.key, row.apr, row.lastRateAt, chainId],
        );
        if ((result.rowCount ?? 0) > 0) {
          writtenVerses.add(row.key);
          await pacer.pace(result.rowCount ?? 0, deps.signal);
        } else {
          // Equal values (idempotent replay) or the verse_totals row is missing;
          // the caller tells the two apart with one conditional dirty probe.
          outcome.noWrite.push(row.verseId);
          trackUnsettle(row.anchor);
        }
      } catch (error) {
        if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
        if (!canRetryPerRow(error)) throw error;
        outcome.ok = false;
        trackUnsettle(row.anchor);
        // A failed write must not leave a stale anchor for the decay to turn into
        // a fabricated 0: degrade the row (NULL anchor = decay skips it) and let
        // the caller's rewind retry it next round.
        try {
          await query(
            deps.pool,
            `UPDATE verse_totals SET last_rate_at = NULL WHERE verse_id = $1::numeric`,
            [row.key],
          );
        } catch (degradeError) {
          if (deps.signal?.aborted) throw degradeError;
          if (!canRetryPerRow(degradeError)) throw degradeError;
          log.error(
            { verseId: row.key, error: errorMessage(degradeError) },
            'rollup lane APR row degrade failed',
          );
        }
        log.error(
          { verseId: row.key, error: errorMessage(error) },
          'rollup lane APR write failed; row degraded and rewound for retry',
        );
      }
    };

    /** One statement per 100 rows; RETURNING separates written from no-write. */
    const writeAprBatch = async (batch: readonly AprWrite[]): Promise<void> => {
      const params: unknown[] = [];
      const tuples: string[] = [];
      for (const row of batch) {
        params.push(row.key, row.apr, row.lastRateAt, chainId);
        const first = params.length - 3;
        tuples.push(
          `($${first}::numeric, $${first + 1}::numeric, $${first + 2}::bigint, $${first + 3}::int)`,
        );
      }
      const result = await query<{ verse_id: string }>(
        deps.pool,
        `UPDATE verse_totals t
         SET staking_apr = v.apr, last_rate_at = v.last_rate_at,
             apr_chain_id = v.chain_id, updated_at = now()
         FROM (VALUES ${tuples.join(', ')}) AS v(verse_id, apr, last_rate_at, chain_id)
         WHERE t.verse_id = v.verse_id
           AND (t.staking_apr IS DISTINCT FROM v.apr
                OR t.last_rate_at IS DISTINCT FROM v.last_rate_at
                OR t.apr_chain_id IS DISTINCT FROM v.chain_id)
         RETURNING t.verse_id::text AS verse_id`,
        params,
      );
      const updated = new Set(result.rows.map((row) => row.verse_id));
      for (const row of batch) {
        if (updated.has(row.key)) {
          writtenVerses.add(row.key);
        } else {
          outcome.noWrite.push(row.verseId);
          trackUnsettle(row.anchor);
        }
      }
      await pacer.pace(result.rowCount ?? 0, deps.signal);
    };

    // The test seam forces one row's failure; those rows keep the single-row
    // path, so the batch writer never sees them.
    const soloRows: AprWrite[] = [];
    const batchedRows: AprWrite[] = [];
    for (const row of rows) {
      if (deps.hooks?.failVerseWrite?.(row.verseId) === true) soloRows.push(row);
      else batchedRows.push(row);
    }
    for (const row of soloRows) await writeAprRow(row);
    for (const batch of chunkedBy(batchedRows, APR_WRITE_BATCH_VERSES)) {
      deps.signal?.throwIfAborted();
      try {
        await writeAprBatch(batch);
      } catch (error) {
        if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
        if (!canRetryPerRow(error)) throw error;
        log.warn(
          { chainId, rows: batch.length, error: errorMessage(error) },
          'rollup lane APR batch write failed; retrying row by row',
        );
        for (const row of batch) await writeAprRow(row);
      }
    }
    return outcome;
  };
}

/**
 * Hand verse ids whose verse_totals row is missing to the structure lane
 * (the cross-lane repair channel: the rollup lane cannot insert the row
 * itself — `raise_asset` is first-seen data it does not know). Rows that
 * exist are skipped here, so an idempotent replay never queues noise.
 */
export async function enqueueMissingVerseRows(
  ctx: RollupRoundContext,
  chainId: number,
  verseIds: readonly bigint[],
): Promise<number> {
  const { deps, log } = ctx;
  if (verseIds.length === 0) return 0;
  const params: unknown[] = [chainId];
  const tuples = verseIds.map((verseId) => {
    params.push(verseId.toString());
    return `($${params.length}::numeric)`;
  });
  const result = await query(
    deps.pool,
    `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
     SELECT $1, refs.verse_id, 'structure', 0, now()
     FROM (VALUES ${tuples.join(', ')}) AS refs(verse_id)
     WHERE NOT EXISTS (SELECT 1 FROM verse_totals t WHERE t.verse_id = refs.verse_id)
     ON CONFLICT (chain_id, verse_id, lane) DO NOTHING`,
    params,
  );
  if ((result.rowCount ?? 0) > 0) {
    log.warn(
      { chainId, count: result.rowCount ?? 0 },
      'rollup lane queued missing verse_totals rows for the structure lane',
    );
  }
  return result.rowCount ?? 0;
}

/** Decay a quiet accrual to 0 with a local UPDATE, behind the per-chain gate. */
export async function applyAprDecay(
  ctx: RollupRoundContext,
  decayBatchRows: number,
): Promise<void> {
  const { deps, log, now, pacer, aprTouched, writtenVerses, decayExcludedChains } = ctx;
  // A stored value whose accrual is older than the whole window is a real 0.
  // The per-chain gate: a completed sweep within the freshness window, no
  // consecutive failed rounds, and a stored sweep head. The completion path
  // already proved that head was fresh when the sweep ran, so this query must
  // not re-test it against the current wall clock: the weekly re-sweep would
  // otherwise close the decay for most of the week. The current round's head
  // freshness is carried by `failures` (a stale changed-page head sets it);
  // chains whose state row could not be read this round are excluded entirely.
  try {
    const decayCutoff = (now - APR_WINDOW_DAYS * DAY_SECONDS).toString();
    const freshnessCutoff = (now - DECAY_FRESHNESS_SECONDS).toString();
    for (let batch = 0; batch < DECAY_BATCHES_PER_ROUND; batch += 1) {
      deps.signal?.throwIfAborted();
      const decayed = await query<{ verse_id: string }>(
        deps.pool,
        `WITH due AS (
           SELECT t.verse_id
           FROM verse_totals t
           JOIN rollup_apr_state s ON s.chain_id = t.apr_chain_id
           WHERE (t.staking_apr <> 0::numeric OR t.staking_apr IS NULL)
             AND t.last_rate_at IS NOT NULL
             AND t.last_rate_at <= $1::bigint
             AND s.failures = 0
             AND s.swept_at IS NOT NULL
             AND s.swept_at >= $3::bigint
             AND s.swept_head IS NOT NULL
             AND NOT (s.chain_id = ANY($4::int[]))
           ORDER BY t.last_rate_at
           LIMIT $2::int
         ), batch AS (
           SELECT verse_id FROM due ORDER BY verse_id
         )
         UPDATE verse_totals t
         SET staking_apr = 0, updated_at = now()
         FROM batch
         WHERE t.verse_id = batch.verse_id
         RETURNING t.verse_id::text AS verse_id`,
        [decayCutoff, decayBatchRows, freshnessCutoff, decayExcludedChains],
      );
      for (const row of decayed.rows) {
        aprTouched.add(row.verse_id);
        writtenVerses.add(row.verse_id);
      }
      if (decayed.rows.length > 0) await pacer.pace(decayed.rows.length, deps.signal);
      if (decayed.rows.length < decayBatchRows) break;
    }
  } catch (error) {
    if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
    log.error({ error: errorMessage(error) }, 'rollup lane APR decay failed');
    throw error;
  }
}
