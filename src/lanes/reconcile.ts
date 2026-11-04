// Reconcile lane (spec §8.1: "对账 | 1 d | 抽样 + 漏行检查 | 修正 + 报告").
// It is the daily safety net, not a second writer: the structure lane remains
// the only writer of the structural columns, so a sampled mismatch is turned
// into a dirty(structure) row and repaired by that lane's own compute path.
// The writes this lane owns:
//   - missing rows (present in the Graph, absent in the DB), inserted with the
//     same identity/structural columns the structure lane inserts on first
//     sight, then queued for structure so omni_* settles through the real path.
//     The queue entry is written BEFORE the insert: if the insert fails, the
//     structure lane still receives the repair request.
//   - local_supply, re-read once a day for every sealed row: Transfer is not
//     indexed, so cross-chain OFT movement changes each chain's share without
//     changing the verse total (the locked-time read alone goes stale).
//
// Candidate selection is a rotating PK window, not `updated_at`: updated_at is
// a fleet-wide write marker (treasury/price refresh it), so an `updated_at <
// now() - 7d` filter re-selects the same rows forever and starves the tail.
// Each round reads the next `sampleSize` verse_ids after a persisted cursor
// and wraps at the end of the chain. With R stored rows per chain the whole
// table is verified once every ceil(R / sampleSize) rounds; the cursor lives
// in the reconcile heartbeat note, so a restart resumes instead of restarting.
// `stale` in the report is informational: how many of the examined rows had
// not been touched by any lane for 7 days.
//
// Failure paths never masquerade as a clean round: every swallowed error
// increments `errors` and sets `partial`, the report is persisted for health,
// and the worker records lane.lastError when the result is partial.
import { DatabaseError, type Pool, type QueryResult, type QueryResultRow } from 'pg';
import type { Logger } from 'pino';

import type { Config } from '../config.ts';
import { queryLong } from '../db.ts';
import { RECONCILE_LANE_ID } from '../health.ts';
import type { DirtyStore } from '../ingest/dirty.ts';
import type { GraphReader, VerseRow } from '../ingest/graph.ts';
import { beatHeartbeat } from '../ingest/watermark.ts';
import { logger as defaultLogger } from '../logger.ts';
import { errorMessageOf } from '../redact.ts';
import { progressOf, sizeOf, type FundraisingLegs } from '../metrics/derive.ts';
import { createRaiseAssetResolver, type RaiseAssetResolver } from '../metrics/treasury-assets.ts';
import { createPacer, createSharedWritePacer, type Pacer } from '../pacing.ts';
import type { StructureLanePorts } from './structure.ts';
import type { TreasuryGovernorReader } from './treasury.ts';

export { RECONCILE_LANE_ID };

/** Spec §8.1: the daily lane samples at least 100 rows per chain. */
export const DEFAULT_RECONCILE_SAMPLE_SIZE = 100;
/** Target whole-table verification period, in rounds/days. */
export const DEFAULT_RECONCILE_COVERAGE_DAYS = 30;
/** The cadence the worker mounts and the self-gate enforces. */
export const RECONCILE_LANE_MS = 24 * 60 * 60_000;
/** The old stale cutoff, now only used to label examined rows in the report. */
export const RECONCILE_STALE_MS = 7 * 24 * 60 * 60_000;
/** How many omni-incomplete rows are queued per chain per round. */
export const DEFAULT_RECONCILE_OMNI_LIMIT = 1_000;

/** The Graph's hard page cap; one existence check per page keeps memory flat. */
const MISSING_CHECK_PAGE = 1000;
/** Same batch size as the structure lane's supply multicall. */
const SUPPLY_BATCH = 500;
/** Keeps the heartbeat note bounded while counters stay exact. */
const MAX_REPORTED_MISMATCHES = 100;

export type ReconcileDeps = {
  pool: Pool;
  config: Pick<Config, 'chains' | 'treasuryWhitelist' | 'writeRate'> & {
    /** Target days for one full-table cycle (defaults to 30). */
    reconcileCoverageDays?: number;
  };
  reader: GraphReader;
  /** The structure lane's RPC port (totalSupply + threshold reads). */
  ports: Pick<StructureLanePorts, 'readThresholds' | 'readTotalSupplies'>;
  dirty: Pick<DirtyStore, 'enqueueDirty'>;
  /** `Verse.governor` from the subgraph — decides whether a treasury exists. */
  governors: TreasuryGovernorReader;
  logger?: Logger;
  /**
   * Minimum rows sampled per chain per round (default 100). The effective
   * sample grows to ceil(rows / coverageDays) so a large table still completes
   * a full cycle on the target cadence.
   */
  sampleSize?: number;
  /** Label threshold for the informational `stale` count (default 7 days). */
  staleAfterMs?: number;
  /** Omni-incomplete rows queued per chain per round (default 1000). */
  omniLimit?: number;
  /** Minimum age of the previous round before this one runs (default 1 day). */
  runIntervalMs?: number;
  /** Row-based read budget per second (defaults to config.writeRate). */
  readRate?: number;
};

/** The persisted diff plus the outcome the worker needs to surface failures. */
export type ReconcileResult = {
  fixed: number;
  mismatched: number;
  errors: number;
  partial: boolean;
  /** Verses whose landed_chain_ids != the stored-row set; null = probe failed. */
  landedDivergent: number | null;
  /** True when the self-gate found the previous round too recent. */
  skipped?: boolean;
};

export type ReconcileChainReport = {
  chainId: number;
  /** Verses the Graph returned during the missing-row walk. */
  graphRows: number;
  /** Rows stored on this chain at round start (coverage denominator). */
  rows: number | null;
  /** ceil(rows / sampleSize); null when rows is unknown or sampling is off. */
  coverageDays: number | null;
  missing: number;
  sampled: number;
  /** Examined rows whose updated_at was older than staleAfterMs. */
  dormantCandidates: number;
  mismatched: number;
  supplyUpdated: number;
  treasuryQueued: number;
  omniQueued: number;
  errors: number;
  partial: boolean;
  /** Keyset cursor for the next rotation window (0 = wrapped to the start). */
  nextSampleVerseId: string;
  /** Keyset cursor for the next omni-incomplete scan (0 = wrapped). */
  nextOmniVerseId: string;
};

export type ReconcileMismatch = {
  chainId: number;
  verseId: string;
  fields: string[];
  /** The examined row had not been touched by any lane for staleAfterMs. */
  dormant: boolean;
};

/** Per-chain cursors persisted in the heartbeat note between rounds. */
export type ReconcileCursors = Record<string, { sampleVerseId: string; omniVerseId: string }>;

export type ReconcileDiffReport = {
  generatedAt: string;
  /** Rows this lane repaired directly: missing inserts + local_supply updates. */
  fixed: number;
  /** Rows handed to dirty(structure); never written by this lane. */
  mismatched: number;
  missing: number;
  /** Examined rows untouched by any lane for staleAfterMs. */
  dormantCandidates: number;
  supplyUpdated: number;
  treasuryQueued: number;
  omniQueued: number;
  /** Verses whose landed_chain_ids != the stored-row set; null = probe failed. */
  landedDivergent: number | null;
  /** Rows compared against the Graph this round (the rotation window). */
  sampled: number;
  /**
   * Whole-table rotation period at this chain's sampleSize, max over chains:
   * ceil(rows / sampleSize), null when no chain could be counted.
   */
  coverageDays: number | null;
  /** Swallowed failures this round; `partial` is true when any occurred. */
  errors: number;
  partial: boolean;
  /** Chains whose round did not complete; health surfaces this list. */
  partialChains: number[];
  chains: ReconcileChainReport[];
  mismatches: ReconcileMismatch[];
  cursors: ReconcileCursors;
};

type CandidateRow = {
  verse_id: string;
  chain_id: number;
  stage: string;
  /** Verse-level identity from verse_totals; null when the row is missing. */
  raise_asset: string | null;
  flash_genesis: boolean | null;
  landed_chain_ids: number[] | null;
  created_at_epoch: string | null;
  genesis_raised: string;
  leverage_interest: string;
  preorder_raised: string;
  local_holders: number | null;
  local_supply: string | null;
  progress_sort: string | null;
  ends_at_epoch: string | null;
  unlocks_at_epoch: string | null;
  treasury_assets: unknown;
  treasury_usd: string | null;
  dormant: boolean;
};

type ChainReportState = ReconcileChainReport & { mismatches: ReconcileMismatch[] };

type PreviousState = {
  recent: boolean;
  cursors: Map<number, { sample: bigint; omni: bigint }>;
};

type SupplyPageRow = { verse_id: string; local_supply: string | null };

function errorMessage(error: unknown): string {
  return errorMessageOf(error);
}

/** Spec §8.3: retry a deadlock (40P01) exactly once. */
async function query<Row extends QueryResultRow>(
  pool: Pool,
  sql: string,
  params: readonly unknown[],
): Promise<QueryResult<Row>> {
  try {
    return await pool.query<Row>(sql, params as unknown[]);
  } catch (error) {
    if (error instanceof DatabaseError && error.code === '40P01') {
      return await pool.query<Row>(sql, params as unknown[]);
    }
    throw error;
  }
}

/** Mark the round partial and count one swallowed failure. */
function fail(state: ChainReportState, log: Logger, message: string, error?: unknown): void {
  state.errors += 1;
  state.partial = true;
  log.error(
    error === undefined
      ? { chainId: state.chainId, partial: true }
      : { chainId: state.chainId, partial: true, error: errorMessage(error) },
    message,
  );
}

const CANDIDATE_COLUMNS = `
  m.verse_id::text AS verse_id,
  m.chain_id,
  m.stage,
  t.raise_asset,
  t.flash_genesis,
  t.landed_chain_ids,
  EXTRACT(EPOCH FROM m.created_at)::bigint::text AS created_at_epoch,
  m.genesis_raised::text AS genesis_raised,
  m.leverage_interest::text AS leverage_interest,
  m.preorder_raised::text AS preorder_raised,
  m.local_holders,
  m.local_supply::text AS local_supply,
  m.progress_sort::text AS progress_sort,
  EXTRACT(EPOCH FROM m.ends_at)::bigint::text AS ends_at_epoch,
  EXTRACT(EPOCH FROM m.unlocks_at)::bigint::text AS unlocks_at_epoch,
  t.treasury_assets,
  t.treasury_usd::text AS treasury_usd`;

// Rotation window: the next `LIMIT` verse_ids after the persisted cursor.
// One extra row is read to distinguish "end of chain" from "exactly filled".
// ORDER BY is qualified: the output alias `verse_id` is cast to text, and an
// unqualified ORDER BY would sort the text form (lexicographic, not numeric).
// Treasury is verse-level (verse_totals); a verse with no totals row reads as
// NULL and is queued as missing.
// Exported so the plan-regression test can EXPLAIN the exact production SQL.
export const ROTATION_SQL = `
  SELECT ${CANDIDATE_COLUMNS},
         (m.updated_at < now() - ($4::bigint * interval '1 millisecond')) AS dormant
  FROM verse_metrics m
  LEFT JOIN verse_totals t ON t.verse_id = m.verse_id
  WHERE m.chain_id = $1 AND m.verse_id >= $2::numeric
  ORDER BY m.verse_id
  LIMIT $3`;

// Omni backfill channel: rows whose verse-level sum was never written while
// every landed sibling row exists. The sibling NOT EXISTS keeps legitimately
// incomplete verses (a landed chain has no row yet) out of the queue. The
// omni_supply arm waits for its inputs the same way: supply is a post-lock
// quantity (a genesis row legitimately has none) and a missing supply is
// healed by the daily re-read below, so the arm fires only once every landed
// row is past genesis and holds a supply — covering both never-written sums
// and stale keep-last sums left behind after a sibling's supply healed.
const OMNI_PENDING_SQL = `
  SELECT m.verse_id::text AS verse_id
  FROM verse_metrics m
  LEFT JOIN verse_totals t ON t.verse_id = m.verse_id
  WHERE m.chain_id = $1
    AND m.verse_id >= $2::numeric
    AND (
      COALESCE(t.omni_complete, false) = false
      OR t.omni_raised IS NULL
      OR (
        t.omni_supply IS DISTINCT FROM (
          SELECT SUM(sibling.local_supply) FROM verse_metrics sibling
          WHERE sibling.verse_id = m.verse_id
            AND sibling.chain_id = ANY(t.landed_chain_ids)
        )
        AND NOT EXISTS (
          SELECT 1 FROM verse_metrics sibling
          WHERE sibling.verse_id = m.verse_id
            AND sibling.chain_id = ANY(t.landed_chain_ids)
            AND (sibling.stage = 'genesis' OR sibling.local_supply IS NULL)
        )
      )
    )
    AND NOT EXISTS (
      SELECT 1
      FROM unnest(t.landed_chain_ids) AS landed(chain_id)
      WHERE NOT EXISTS (
        SELECT 1 FROM verse_metrics sibling
        WHERE sibling.verse_id = m.verse_id AND sibling.chain_id = landed.chain_id
      )
    )
  ORDER BY m.verse_id
  LIMIT $3`;

// Landed-set integrity probe: the stored landed set must equal, in both
// directions, the chain ids that actually hold rows. A request-only id that
// never landed (pre-repair seeding, or a wrong-order deploy re-poisoning
// after migration 006) permanently nulls omni and market cap; a chain the
// set lost to a migration/write race under-counts both forever. The omni
// queue above cannot see either shape, so detection lives here. Read-only by
// charter: a non-zero count is a runbook alarm (re-run the 006 UPDATE with
// the lanes paused), never a lane write.
const LANDED_DIVERGENT_SQL = `
  SELECT count(*)::int AS divergent
  FROM verse_totals t
  WHERE t.landed_chain_ids IS DISTINCT FROM
    (SELECT ARRAY(SELECT m.chain_id FROM verse_metrics m
                  WHERE m.verse_id = t.verse_id ORDER BY m.chain_id))`;

// Exported for the plan-regression test: the cursor always exists (-1 starts
// before every non-negative verse id), so the PK range is usable on page one.
// ORDER BY is qualified for the same reason as ROTATION_SQL.
export const SUPPLY_PAGE_SQL = `
  SELECT verse_id::text AS verse_id, local_supply::text AS local_supply
  FROM verse_metrics
  WHERE chain_id = $1
    AND stage IN ('locked', 'unlocked')
    AND verse_id > $2::numeric
  ORDER BY verse_metrics.verse_id
  LIMIT $3`;

// The state read doubles as the self-gate: `recent` is computed by Postgres so
// the app clock cannot disagree with the stored beat.
const PREVIOUS_STATE_SQL = `
  SELECT note,
         ($2::bigint > 0 AND beat_at > now() - ($2::bigint * interval '1 millisecond')) AS recent
  FROM service_heartbeat
  WHERE id = $1`;

// Missing-row insert: the structure lane's first-sight structural columns for
// the chain row, plus the verse-level identity row in verse_totals. A
// concurrent structure write wins; this lane never overwrites a row that
// appeared between the existence check and here.
const INSERT_MISSING_SQL = `
  INSERT INTO verse_metrics (
    verse_id, chain_id, stage, created_at,
    genesis_raised, leverage_interest, preorder_raised, local_holders, local_supply,
    progress_sort, ends_at, unlocks_at, updated_at)
  VALUES (
    $1::numeric, $2, $3, to_timestamp($4::double precision),
    $5::numeric, $6::numeric, $7::numeric, $8, NULL,
    $9::numeric, to_timestamp($10::double precision),
    to_timestamp($11::double precision), now())
  ON CONFLICT (verse_id, chain_id) DO NOTHING`;

// landed_chain_ids is derived from stored rows (the chain row above was just
// inserted), never from the Graph's omnichainIds: the request set is not
// landing evidence, and a requested chain that never landed must not enter
// the set.
const INSERT_MISSING_TOTALS_SQL = `
  INSERT INTO verse_totals (
    verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset, updated_at)
  VALUES (
    $1::numeric, $2, $3,
    (SELECT COALESCE(ARRAY(SELECT chain_id FROM verse_metrics
                           WHERE verse_id = $1::numeric ORDER BY chain_id), '{}'::int[])),
    $4::numeric, now())
  ON CONFLICT (verse_id) DO NOTHING`;

function treasuryMissing(row: CandidateRow): boolean {
  if (row.treasury_usd !== null) return false;
  // No verse_totals row at all is the strongest missing signal.
  if (row.treasury_assets === null) return true;
  const assets = row.treasury_assets;
  if (typeof assets !== 'object' || Array.isArray(assets)) return false;
  return Object.keys(assets).length === 0;
}

/**
 * Structural diff between the stored row and the Graph row. Only fields the
 * structure lane owns are compared; progress is skipped when no threshold is
 * known (a failed read must not manufacture a mismatch) and when the computed
 * value is null — the structure lane's COALESCE keeps the old value then.
 */
function diffStructure(
  row: CandidateRow,
  graphRow: VerseRow,
  thresholds: ReadonlyMap<string, bigint | null>,
  raiseAssetOf: RaiseAssetResolver,
): string[] {
  const fields: string[] = [];
  if (row.stage !== graphRow.stage) fields.push('stage');

  const raiseAsset =
    raiseAssetOf(graphRow.chainId, graphRow.uAsset) ?? graphRow.uAsset.toLowerCase();
  if (row.raise_asset !== raiseAsset) fields.push('raise_asset');
  if (row.flash_genesis !== graphRow.flashGenesis) fields.push('flash_genesis');
  // landed_chain_ids is first-insert identity (spec §8.3): no lane refreshes
  // it, so diffing it would re-flag the same verse forever. The structure lane
  // unions stored sibling sets when it computes omni_* instead.
  if (row.created_at_epoch !== graphRow.registeredAtTimestamp.toString()) fields.push('created_at');
  if (row.genesis_raised !== graphRow.genesisRaised.toString()) fields.push('genesis_raised');
  if (row.leverage_interest !== graphRow.leverageInterest.toString()) {
    fields.push('leverage_interest');
  }
  if (row.preorder_raised !== graphRow.preorderRaised.toString()) fields.push('preorder_raised');
  if (row.local_holders !== graphRow.participantCount) fields.push('local_holders');

  const legs: FundraisingLegs = {
    normal: graphRow.genesisRaised,
    leverage: graphRow.leverageInterest,
    preorder: graphRow.preorderRaised,
  };

  const threshold = thresholds.get(raiseAsset);
  if (threshold !== undefined && threshold !== null) {
    const progress = progressOf(legs, threshold);
    if (progress !== null && row.progress_sort !== progress.toFixed(6)) {
      fields.push('progress_sort');
    }
  }

  if (row.ends_at_epoch !== graphRow.endTime.toString()) fields.push('ends_at');
  if (row.unlocks_at_epoch !== graphRow.unlockTime.toString()) fields.push('unlocks_at');
  return fields;
}

/** Thresholds in the symbol domain the stored `raise_asset` column uses. */
async function readThresholds(
  deps: ReconcileDeps,
  log: Logger,
  chainId: number,
  raiseAssetOf: RaiseAssetResolver,
  state: ChainReportState,
): Promise<{ thresholds: Map<string, bigint | null>; ok: boolean }> {
  const out = new Map<string, bigint | null>();
  try {
    const byAddress = await deps.ports.readThresholds(chainId);
    for (const [address, value] of byAddress) {
      const symbol = raiseAssetOf(chainId, address);
      if (symbol !== null) out.set(symbol, value);
    }
    return { thresholds: out, ok: true };
  } catch (error) {
    // A failed threshold read is not a zero: the whole progress comparison
    // would be skipped, so the round is partial and the window is NOT advanced.
    fail(
      state,
      log,
      'reconcile threshold read failed; progress comparisons skipped and window not advanced',
      error,
    );
    return { thresholds: out, ok: false };
  }
}

// ---------------------------------------------------------------------------
// Self-gate + cursor state
// ---------------------------------------------------------------------------

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function decimalCursor(value: unknown): bigint | null {
  if (typeof value !== 'string' || !/^\d+$/.test(value)) return null;
  return BigInt(value);
}

/**
 * Parse the previous round's note: the cursors are the only part reused. A
 * note from another lane/version is ignored (fresh cursor), never an error.
 */
function parseCursors(note: string | null): Map<number, { sample: bigint; omni: bigint }> {
  const out = new Map<number, { sample: bigint; omni: bigint }>();
  if (note === null) return out;
  let parsed: unknown;
  try {
    parsed = JSON.parse(note);
  } catch {
    return out;
  }
  if (!isRecord(parsed) || !isRecord(parsed.cursors)) return out;
  for (const [key, value] of Object.entries(parsed.cursors)) {
    const chainId = Number(key);
    if (!Number.isSafeInteger(chainId) || !isRecord(value)) continue;
    const sample = decimalCursor(value.sampleVerseId) ?? 0n;
    const omni = decimalCursor(value.omniVerseId) ?? 0n;
    out.set(chainId, { sample, omni });
  }
  return out;
}

async function loadPreviousState(
  deps: ReconcileDeps,
  log: Logger,
  runIntervalMs: number,
): Promise<PreviousState> {
  try {
    const { rows } = await query<{ note: string | null; recent: boolean }>(
      deps.pool,
      PREVIOUS_STATE_SQL,
      [RECONCILE_LANE_ID, runIntervalMs.toString()],
    );
    const row = rows[0];
    if (row === undefined) return { recent: false, cursors: new Map() };
    return { recent: row.recent, cursors: parseCursors(row.note) };
  } catch (error) {
    // Failing to read the gate must not silently double-run the daily scan:
    // proceed (fail-open) but make the read failure visible in the log.
    log.warn(
      { error: errorMessage(error) },
      'reconcile previous-state read failed; gate and cursors unavailable this round',
    );
    return { recent: false, cursors: new Map() };
  }
}

// ---------------------------------------------------------------------------
// Missing rows
// ---------------------------------------------------------------------------

type InsertOutcome = 'inserted' | 'present' | 'failed';

/**
 * Queue the repair first, then insert. If the insert fails the dirty row is
 * already durable, so the structure lane still performs the insert/omni work;
 * if the queue write fails nothing is inserted (the next round retries).
 */
async function insertMissingRow(
  deps: ReconcileDeps,
  log: Logger,
  graphRow: VerseRow,
  thresholds: ReadonlyMap<string, bigint | null>,
  raiseAssetOf: RaiseAssetResolver,
): Promise<InsertOutcome> {
  try {
    await deps.dirty.enqueueDirty(graphRow.chainId, graphRow.verseId, 'structure');
  } catch (error) {
    log.error(
      {
        chainId: graphRow.chainId,
        verseId: graphRow.verseId.toString(),
        error: errorMessage(error),
      },
      'reconcile missing-row enqueue failed; insert skipped this round',
    );
    return 'failed';
  }

  const legs: FundraisingLegs = {
    normal: graphRow.genesisRaised,
    leverage: graphRow.leverageInterest,
    preorder: graphRow.preorderRaised,
  };
  const resolved = raiseAssetOf(graphRow.chainId, graphRow.uAsset);
  if (resolved === null) {
    log.warn(
      { chainId: graphRow.chainId, uAsset: graphRow.uAsset },
      'uAsset is not in the treasury whitelist; storing the address as raise_asset',
    );
  }
  const raiseAsset = resolved ?? graphRow.uAsset.toLowerCase();
  const threshold = thresholds.get(raiseAsset);
  const progress = progressOf(legs, threshold === undefined ? null : threshold);
  try {
    const result = await query(
      deps.pool,
      INSERT_MISSING_SQL,
      [
        graphRow.verseId.toString(),
        graphRow.chainId,
        graphRow.stage,
        graphRow.registeredAtTimestamp.toString(),
        graphRow.genesisRaised.toString(),
        graphRow.leverageInterest.toString(),
        graphRow.preorderRaised.toString(),
        graphRow.participantCount,
        progress === null ? null : progress.toFixed(6),
        graphRow.endTime.toString(),
        graphRow.unlockTime.toString(),
      ],
    );
    if ((result.rowCount ?? 0) > 0) {
      // Verse-level identity is written only when this round actually inserted
      // the chain row; DO NOTHING keeps a concurrent structure write's values.
      await query(deps.pool, INSERT_MISSING_TOTALS_SQL, [
        graphRow.verseId.toString(),
        raiseAsset,
        graphRow.flashGenesis,
        sizeOf(legs).toString(),
      ]);
    }
    return (result.rowCount ?? 0) === 0 ? 'present' : 'inserted';
  } catch (error) {
    log.error(
      {
        chainId: graphRow.chainId,
        verseId: graphRow.verseId.toString(),
        error: errorMessage(error),
      },
      'reconcile missing-row insert failed; dirty(structure) will repair it',
    );
    return 'failed';
  }
}

/**
 * Graph-side missing-row check: walk every verse once a day and test each page
 * against the DB. The existence query is per page (1000 ids), so memory stays
 * flat regardless of verse count.
 */
async function repairMissingRows(
  deps: ReconcileDeps,
  log: Logger,
  chainId: number,
  thresholds: ReadonlyMap<string, bigint | null>,
  raiseAssetOf: RaiseAssetResolver,
  pacer: Pacer,
  state: ChainReportState,
): Promise<void> {
  try {
    for await (const page of deps.reader.fetchChangedVerses(chainId, 0n, '', MISSING_CHECK_PAGE)) {
      if (page.verses.length === 0) continue;
      state.graphRows += page.verses.length;
      const ids = page.verses.map((row) => row.verseId.toString());
      const { rows } = await query<{ verse_id: string }>(
        deps.pool,
        `SELECT verse_id::text AS verse_id FROM verse_metrics
         WHERE chain_id = $1 AND verse_id = ANY($2::numeric[])`,
        [chainId, ids],
      );
      const present = new Set(rows.map((row) => row.verse_id));
      let inserted = 0;
      for (const graphRow of page.verses) {
        if (present.has(graphRow.verseId.toString())) continue;
        const outcome = await insertMissingRow(deps, log, graphRow, thresholds, raiseAssetOf);
        if (outcome === 'inserted') {
          state.missing += 1;
          inserted += 1;
        } else if (outcome === 'failed') {
          fail(state, log, 'reconcile missing-row repair failed');
        }
      }
      await pacer.pace(inserted);
    }
  } catch (error) {
    // A failed walk leaves the chain's missing check partial; the next daily
    // round retries it. Never let one chain abort the others.
    fail(state, log, 'reconcile missing-row walk failed; chain report is partial', error);
  }
}

// ---------------------------------------------------------------------------
// Rotation window + structural comparison
// ---------------------------------------------------------------------------

/**
 * Next rotation window. One extra row is requested so "exactly full" and
 * "end of chain" are distinguishable; at the end the cursor wraps to 0.
 */
async function loadCandidates(
  deps: ReconcileDeps,
  log: Logger,
  chainId: number,
  cursor: bigint,
  sampleSize: number,
  staleAfterMs: number,
  state: ChainReportState,
): Promise<{ candidates: CandidateRow[]; nextCursor: bigint }> {
  if (sampleSize <= 0) return { candidates: [], nextCursor: 0n };
  try {
    const page = await query<CandidateRow>(deps.pool, ROTATION_SQL, [
      chainId,
      cursor.toString(),
      sampleSize + 1,
      staleAfterMs.toString(),
    ]);
    const candidates = page.rows.slice(0, sampleSize);
    const nextCursor =
      page.rows.length > sampleSize && candidates.length > 0
        ? BigInt(candidates[candidates.length - 1]!.verse_id) + 1n
        : 0n;
    return { candidates, nextCursor };
  } catch (error) {
    fail(state, log, 'reconcile rotation query failed; same window retried next round', error);
    return { candidates: [], nextCursor: cursor };
  }
}

/** Compare the window against one Graph batch; queue each mismatch. */
async function compareCandidates(
  deps: ReconcileDeps,
  log: Logger,
  chainId: number,
  candidates: readonly CandidateRow[],
  thresholds: ReadonlyMap<string, bigint | null>,
  raiseAssetOf: RaiseAssetResolver,
  state: ChainReportState,
): Promise<boolean> {
  if (candidates.length === 0) return true;
  state.sampled += candidates.length;
  for (const candidate of candidates) if (candidate.dormant) state.dormantCandidates += 1;

  let graphById: Map<string, VerseRow>;
  try {
    const page = await deps.reader.fetchVersesByIds(
      chainId,
      candidates.map((candidate) => BigInt(candidate.verse_id)),
    );
    graphById = new Map(page.verses.map((row) => [row.verseId.toString(), row]));
  } catch (error) {
    // The cursor must not advance: these rows were not actually verified.
    fail(state, log, 'reconcile comparison read failed; window not advanced', error);
    return false;
  }

  for (const candidate of candidates) {
    const graphRow = graphById.get(candidate.verse_id);
    if (graphRow === undefined) continue;
    const fields = diffStructure(candidate, graphRow, thresholds, raiseAssetOf);
    if (fields.length === 0) continue;
    state.mismatched += 1;
    try {
      await deps.dirty.enqueueDirty(chainId, BigInt(candidate.verse_id), 'structure');
    } catch (error) {
      fail(state, log, 'reconcile mismatch enqueue failed', error);
    }
    if (state.mismatches.length < MAX_REPORTED_MISMATCHES) {
      state.mismatches.push({
        chainId,
        verseId: candidate.verse_id,
        fields,
        dormant: candidate.dormant,
      });
    }
  }
  return true;
}

// ---------------------------------------------------------------------------
// Daily totalSupply re-read
// ---------------------------------------------------------------------------

/**
 * Daily totalSupply re-read for every sealed row on the chain. This is the
 * lane's only metric write: cross-chain OFT transfers change the per-chain
 * distribution without changing the verse total, so the locked-time read goes
 * stale. Reads are paced as well as writes; a failed batch stops this chain's
 * pass (no zero is ever written) and marks the round partial.
 */
async function refreshSupplies(
  deps: ReconcileDeps,
  log: Logger,
  chainId: number,
  writePacer: Pacer,
  readPacer: Pacer,
  state: ChainReportState,
): Promise<void> {
  // verse_id is non-negative, so -1 is a valid "before the first row" cursor
  // and the query never needs a NULL-cursor OR branch.
  let cursor = '-1';
  while (true) {
    // The daily supply pass walks every sealed row; it is the second known
    // long scan and gets the elevated per-query timeout.
    const page: QueryResult<SupplyPageRow> = await queryLong<SupplyPageRow>(
      deps.pool,
      SUPPLY_PAGE_SQL,
      [chainId, cursor, SUPPLY_BATCH],
    );
    if (page.rows.length === 0) return;
    const verseIds = page.rows.map((row) => BigInt(row.verse_id));
    let read: Map<string, bigint | null>;
    try {
      read = await deps.ports.readTotalSupplies(chainId, verseIds);
    } catch (error) {
      fail(
        state,
        log,
        'reconcile totalSupply read failed; remaining sealed rows keep their stored supply',
        error,
      );
      return;
    }
    await readPacer.pace(verseIds.length);
    let updated = 0;
    for (const row of page.rows) {
      const value = read.get(row.verse_id);
      if (value === undefined || value === null) continue;
      if (row.local_supply !== null && BigInt(row.local_supply) === value) continue;
      await query(
        deps.pool,
        `UPDATE verse_metrics SET local_supply = $3::numeric, updated_at = now()
         WHERE chain_id = $1 AND verse_id = $2::numeric`,
        [chainId, row.verse_id, value.toString()],
      );
      state.supplyUpdated += 1;
      updated += 1;
    }
    await writePacer.pace(updated);
    cursor = page.rows[page.rows.length - 1]!.verse_id;
    if (page.rows.length < SUPPLY_BATCH) return;
  }
}

// ---------------------------------------------------------------------------
// Treasury + omni repair requests
// ---------------------------------------------------------------------------

/**
 * Treasury repair requests: a verse whose treasury snapshot was never written
 * (treasury_usd is null with empty balances) and whose governor exists on a
 * whitelisted landed chain gets a dirty(treasury) row. The treasury lane does
 * the actual balance read; this lane only detects the gap.
 */
async function queueMissingTreasury(
  deps: ReconcileDeps,
  log: Logger,
  candidates: readonly CandidateRow[],
  state: ChainReportState,
): Promise<void> {
  for (const candidate of candidates) {
    if (!treasuryMissing(candidate)) continue;
    const verseId = BigInt(candidate.verse_id);
    const chains = [
      ...new Set([candidate.chain_id, ...(candidate.landed_chain_ids ?? [])]),
    ].sort((a, b) => a - b);
    for (const chainId of chains) {
      if ((deps.config.treasuryWhitelist[chainId]?.length ?? 0) === 0) continue;
      let governor: string | null;
      try {
        governor = await deps.governors.resolveGovernor(chainId, verseId);
      } catch (error) {
        fail(state, log, 'reconcile governor read failed; treasury gap not concluded', error);
        continue;
      }
      if (governor === null) continue;
      try {
        await deps.dirty.enqueueDirty(chainId, verseId, 'treasury');
        state.treasuryQueued += 1;
      } catch (error) {
        fail(state, log, 'reconcile treasury enqueue failed', error);
      }
      break;
    }
  }
}

/**
 * Historical-backfill channel: queue structure repairs for rows whose
 * verse-level omni sum was never written while all landed sibling rows exist.
 * The scan is a keyset window like the comparison rotation; a failed enqueue
 * keeps the cursor so the same rows are retried next round.
 */
async function queueOmniPending(
  deps: ReconcileDeps,
  log: Logger,
  chainId: number,
  cursor: bigint,
  limit: number,
  state: ChainReportState,
): Promise<bigint> {
  if (limit <= 0) return cursor;
  let rows: { verse_id: string }[];
  try {
    // No +1 probe: the wrap rule is "empty window only", so an exactly-full
    // window keeps advancing and a short window is not treated as the end.
    // The supply arm's correlated subqueries run per row on the wrap-to-end
    // scan over healthy verses, so this is one of the known long scans.
    const page = await queryLong<{ verse_id: string }>(deps.pool, OMNI_PENDING_SQL, [
      chainId,
      cursor.toString(),
      limit,
    ]);
    rows = page.rows;
  } catch (error) {
    fail(state, log, 'reconcile omni-incomplete scan failed; cursor not advanced', error);
    return cursor;
  }
  for (const row of rows) {
    try {
      await deps.dirty.enqueueDirty(chainId, BigInt(row.verse_id), 'structure');
      state.omniQueued += 1;
    } catch (error) {
      fail(state, log, 'reconcile omni enqueue failed; cursor not advanced', error);
      return cursor;
    }
  }
  // Only an empty window wraps. A short window still advances, so rows that
  // can never settle (structure keeps failing) are not re-scanned every round
  // from the start; the chain reaches the end, sees an empty window, wraps.
  if (rows.length === 0) return 0n;
  return BigInt(rows[rows.length - 1]!.verse_id) + 1n;
}

// ---------------------------------------------------------------------------
// Round assembly
// ---------------------------------------------------------------------------

/** Stored rows on one chain; null when the count read failed (round partial). */
async function countChainRows(
  deps: ReconcileDeps,
  log: Logger,
  chainId: number,
  state: ChainReportState,
): Promise<number | null> {
  try {
    // A full-table count is one of the two documented long scans: it runs
    // under the elevated statement timeout instead of the 5 s pool default.
    const { rows } = await queryLong<{ count: string }>(
      deps.pool,
      'SELECT count(*)::text AS count FROM verse_metrics WHERE chain_id = $1',
      [chainId],
    );
    return Number(rows[0]?.count ?? 0);
  } catch (error) {
    fail(state, log, 'reconcile row count failed; coverage unknown this round', error);
    return null;
  }
}

/**
 * Effective rows examined per chain per round. The floor keeps small tables
 * cheap; for large tables the sample grows to ceil(rows / coverageDays) so a
 * full cycle finishes on the target cadence instead of spanning years. A
 * non-positive floor disables sampling (reconcile rounds that only run the
 * omni-backfill channel).
 */
export function reconcileSampleSize(
  rows: number,
  floor: number,
  coverageDays: number,
): number {
  if (floor <= 0) return floor;
  if (!Number.isFinite(rows) || rows <= 0 || coverageDays <= 0) return floor;
  return Math.max(floor, Math.ceil(rows / coverageDays));
}

async function reconcileChain(
  deps: ReconcileDeps,
  log: Logger,
  chainId: number,
  sampleSize: number,
  coverageDays: number,
  staleAfterMs: number,
  omniLimit: number,
  cursor: { sample: bigint; omni: bigint },
  raiseAssetOf: RaiseAssetResolver,
): Promise<ChainReportState> {
  const state: ChainReportState = {
    chainId,
    graphRows: 0,
    rows: null,
    coverageDays: null,
    missing: 0,
    sampled: 0,
    dormantCandidates: 0,
    mismatched: 0,
    supplyUpdated: 0,
    treasuryQueued: 0,
    omniQueued: 0,
    errors: 0,
    partial: false,
    nextSampleVerseId: cursor.sample.toString(),
    nextOmniVerseId: cursor.omni.toString(),
    mismatches: [],
  };
  const rows = await countChainRows(deps, log, chainId, state);
  state.rows = rows;
  // Scale this chain's window with its row count. Counting first is what makes
  // coverageDays the target instead of ceil(rows / constant).
  let effectiveSampleSize = sampleSize;
  if (rows !== null && sampleSize > 0) {
    effectiveSampleSize = reconcileSampleSize(rows, sampleSize, coverageDays);
    state.coverageDays = Math.ceil(rows / effectiveSampleSize);
  }
  const thresholdRead = await readThresholds(deps, log, chainId, raiseAssetOf, state);
  // Writes share the process-wide budget; reads are a separate row count and
  // must not consume the write allowance.
  const writePacer = createSharedWritePacer(deps.config.writeRate);
  const readPacer = createPacer(deps.readRate ?? deps.config.writeRate);

  await repairMissingRows(deps, log, chainId, thresholdRead.thresholds, raiseAssetOf, writePacer, state);

  // Without thresholds every progress comparison would be skipped; advancing
  // the window would silently drop those rows for a whole coverage cycle, so
  // the window stays put and the next round retries it.
  let sampleCursor = cursor.sample;
  let candidates: CandidateRow[] = [];
  if (thresholdRead.ok) {
    const loaded = await loadCandidates(
      deps,
      log,
      chainId,
      sampleCursor,
      effectiveSampleSize,
      staleAfterMs,
      state,
    );
    candidates = loaded.candidates;
    const compared = await compareCandidates(
      deps,
      log,
      chainId,
      candidates,
      thresholdRead.thresholds,
      raiseAssetOf,
      state,
    );
    if (compared) sampleCursor = loaded.nextCursor;
  }

  try {
    await refreshSupplies(deps, log, chainId, writePacer, readPacer, state);
  } catch (error) {
    fail(state, log, 'reconcile supply refresh failed; chain report is partial', error);
  }
  try {
    await queueMissingTreasury(deps, log, candidates, state);
  } catch (error) {
    fail(state, log, 'reconcile treasury scan failed; chain report is partial', error);
  }

  let omniCursor = cursor.omni;
  try {
    omniCursor = await queueOmniPending(deps, log, chainId, omniCursor, omniLimit, state);
  } catch (error) {
    fail(state, log, 'reconcile omni scan failed; chain report is partial', error);
  }

  state.nextSampleVerseId = sampleCursor.toString();
  state.nextOmniVerseId = omniCursor.toString();
  return state;
}

/**
 * One reconcile round across every configured chain. The self-gate reads the
 * previous heartbeat first: a round that ran less than runIntervalMs ago is
 * skipped (deploy/crash loops must not trigger full Graph walks). The full
 * diff report is persisted in service_heartbeat for health, and the returned
 * outcome tells the worker whether the round was partial.
 */
export async function runReconcile(deps: ReconcileDeps): Promise<ReconcileResult> {
  const log = deps.logger ?? defaultLogger;
  const sampleSize = deps.sampleSize ?? DEFAULT_RECONCILE_SAMPLE_SIZE;
  const coverageDays = deps.config.reconcileCoverageDays ?? DEFAULT_RECONCILE_COVERAGE_DAYS;
  const staleAfterMs = deps.staleAfterMs ?? RECONCILE_STALE_MS;
  const omniLimit = deps.omniLimit ?? DEFAULT_RECONCILE_OMNI_LIMIT;
  const runIntervalMs = deps.runIntervalMs ?? RECONCILE_LANE_MS;
  const raiseAssetOf = createRaiseAssetResolver(deps.config.treasuryWhitelist);

  const previous = await loadPreviousState(deps, log, runIntervalMs);
  if (previous.recent) {
    log.info(
      { runIntervalMs },
      'reconcile skipped: the previous round is younger than the daily interval',
    );
    return {
      fixed: 0,
      mismatched: 0,
      errors: 0,
      partial: false,
      landedDivergent: null,
      skipped: true,
    };
  }

  const chains: ReconcileChainReport[] = [];
  const mismatches: ReconcileMismatch[] = [];
  for (const chainId of deps.config.chains) {
    const cursor = previous.cursors.get(chainId) ?? { sample: 0n, omni: 0n };
    try {
      const state = await reconcileChain(
        deps,
        log,
        chainId,
        sampleSize,
        coverageDays,
        staleAfterMs,
        omniLimit,
        cursor,
        raiseAssetOf,
      );
      chains.push({
        chainId: state.chainId,
        graphRows: state.graphRows,
        rows: state.rows,
        coverageDays: state.coverageDays,
        missing: state.missing,
        sampled: state.sampled,
        dormantCandidates: state.dormantCandidates,
        mismatched: state.mismatched,
        supplyUpdated: state.supplyUpdated,
        treasuryQueued: state.treasuryQueued,
        omniQueued: state.omniQueued,
        errors: state.errors,
        partial: state.partial,
        nextSampleVerseId: state.nextSampleVerseId,
        nextOmniVerseId: state.nextOmniVerseId,
      });
      mismatches.push(...state.mismatches);
    } catch (error) {
      // Last-resort guard: keep the chain in the report (and its cursor
      // unchanged) instead of losing the failure from the diff entirely.
      log.error(
        { chainId, error: errorMessage(error) },
        'reconcile chain failed; continuing with the remaining chains',
      );
      chains.push({
        chainId,
        graphRows: 0,
        rows: null,
        coverageDays: null,
        missing: 0,
        sampled: 0,
        dormantCandidates: 0,
        mismatched: 0,
        supplyUpdated: 0,
        treasuryQueued: 0,
        omniQueued: 0,
        errors: 1,
        partial: true,
        nextSampleVerseId: cursor.sample.toString(),
        nextOmniVerseId: cursor.omni.toString(),
      });
    }
  }

  // Verse-level integrity probe (see LANDED_DIVERGENT_SQL): one count over
  // all verses, so it runs at round level, not per chain. The third known
  // full-table scan, hence queryLong (see db.ts). A failed probe is reported
  // as null — it must not fail the round's real findings.
  let landedDivergent: number | null = null;
  try {
    const probe = await queryLong<{ divergent: number }>(deps.pool, LANDED_DIVERGENT_SQL, []);
    landedDivergent = probe.rows[0]?.divergent ?? null;
  } catch (error) {
    log.error({ error: errorMessage(error) }, 'landed-set divergence probe failed');
  }

  const sum = (pick: (chain: ReconcileChainReport) => number): number =>
    chains.reduce((total, chain) => total + pick(chain), 0);
  const missing = sum((chain) => chain.missing);
  if (landedDivergent !== null && landedDivergent > 0) {
    log.warn(
      { landedDivergent, missing },
      'landed_chain_ids diverges from stored rows (request-set poison or a migration/write race). '
        + 'A non-zero missing count this round means the divergence may be the missing-row '
        + "repair's own transient (a row was inserted but its totals union lands next structure "
        + 'round) — wait one round before running the 006 rebuild UPDATE playbook; when you do, '
        + 'pause the lanes first',
    );
  }
  const supplyUpdated = sum((chain) => chain.supplyUpdated);
  const partialChains = chains.filter((chain) => chain.partial).map((chain) => chain.chainId);
  const coverageValues = chains
    .map((chain) => chain.coverageDays)
    .filter((value): value is number => value !== null);
  const report: ReconcileDiffReport = {
    generatedAt: new Date().toISOString(),
    fixed: missing + supplyUpdated,
    mismatched: sum((chain) => chain.mismatched),
    missing,
    dormantCandidates: sum((chain) => chain.dormantCandidates),
    supplyUpdated,
    treasuryQueued: sum((chain) => chain.treasuryQueued),
    omniQueued: sum((chain) => chain.omniQueued),
    landedDivergent,
    sampled: sum((chain) => chain.sampled),
    coverageDays: coverageValues.length === 0 ? null : Math.max(...coverageValues),
    errors: sum((chain) => chain.errors),
    partial: partialChains.length > 0,
    partialChains,
    chains,
    mismatches,
    cursors: Object.fromEntries(
      chains.map((chain) => [
        String(chain.chainId),
        { sampleVerseId: chain.nextSampleVerseId, omniVerseId: chain.nextOmniVerseId },
      ]),
    ),
  };

  let reportWritten = true;
  try {
    await beatHeartbeat(deps.pool, {
      id: RECONCILE_LANE_ID,
      note: JSON.stringify(report),
    });
  } catch (error) {
    reportWritten = false;
    // The diff is still returned to the worker; losing the ops row must not
    // turn a round with real findings into a clean success.
    log.error({ error: errorMessage(error) }, 'could not record the reconcile diff report');
  }

  return {
    fixed: report.fixed,
    mismatched: report.mismatched,
    errors: report.errors + (reportWritten ? 0 : 1),
    partial: report.partial || !reportWritten,
    landedDivergent,
  };
}
