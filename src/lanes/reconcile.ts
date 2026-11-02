// Reconcile lane (spec §8.1: "对账 | 1 d | 抽样 + 漏行检查 | 修正 + 报告").
// It is the daily safety net, not a second writer: the structure lane remains
// the only writer of the structural columns, so a sampled mismatch is turned
// into a dirty(structure) row and repaired by that lane's own compute path.
// The two writes this lane owns are:
//   - missing rows (present in the Graph, absent in the DB), inserted with the
//     same identity/structural columns the structure lane inserts on first
//     sight, then queued for structure so omni_* settles through the real path;
//   - local_supply, re-read once a day for every sealed row: Transfer is not
//     indexed, so cross-chain OFT movement changes each chain's share without
//     changing the verse total (the locked-time read alone goes stale).
// The diff report is persisted as a JSON service_heartbeat row under
// RECONCILE_LANE_ID — the same schema-free channel health already reads — and
// returned to the worker through the lane result.
import { DatabaseError, type Pool, type QueryResult, type QueryResultRow } from 'pg';
import type { Logger } from 'pino';

import type { Config } from '../config.ts';
import type { DirtyStore } from '../ingest/dirty.ts';
import type { GraphReader, VerseRow } from '../ingest/graph.ts';
import { beatHeartbeat } from '../ingest/watermark.ts';
import { logger as defaultLogger } from '../logger.ts';
import { progressOf, sizeOf, type FundraisingLegs } from '../metrics/derive.ts';
import {
  createRaiseAssetResolver,
  type RaiseAssetResolver,
} from '../metrics/treasury-assets.ts';
import type { StructureLanePorts } from './structure.ts';
import type { TreasuryGovernorReader } from './treasury.ts';

/** Spec §8.1: the daily lane samples 100 rows per chain. */
export const DEFAULT_RECONCILE_SAMPLE_SIZE = 100;
/** Rows untouched for this long are recomputed (spec §8: 7 天未更新). */
export const RECONCILE_STALE_MS = 7 * 24 * 60 * 60_000;
/** service_heartbeat id carrying the machine-readable diff report. */
export const RECONCILE_LANE_ID = 'reconcile-lane';

/** The Graph's hard page cap; one existence check per page keeps memory flat. */
const MISSING_CHECK_PAGE = 1000;
/** Same batch size as the structure lane's supply multicall. */
const SUPPLY_BATCH = 500;
/** Keeps the heartbeat note bounded while counters stay exact. */
const MAX_REPORTED_MISMATCHES = 100;

export type ReconcileDeps = {
  pool: Pool;
  config: Pick<Config, 'chains' | 'treasuryWhitelist' | 'writeRate'>;
  reader: GraphReader;
  /** The structure lane's RPC port (totalSupply + threshold reads). */
  ports: Pick<StructureLanePorts, 'readThresholds' | 'readTotalSupplies'>;
  dirty: Pick<DirtyStore, 'enqueueDirty'>;
  /** `Verse.governor` from the subgraph — decides whether a treasury exists. */
  governors: TreasuryGovernorReader;
  logger?: Logger;
  /** Rows sampled per chain per round (default 100). */
  sampleSize?: number;
  /** Age after which a row counts as stale (default 7 days). */
  staleAfterMs?: number;
};

/** The brief's return shape; the full report travels through the heartbeat. */
export type ReconcileResult = { fixed: number; mismatched: number };

export type ReconcileChainReport = {
  chainId: number;
  /** Verses the Graph returned during the missing-row walk. */
  graphRows: number;
  missing: number;
  sampled: number;
  stale: number;
  mismatched: number;
  supplyUpdated: number;
  treasuryQueued: number;
};

export type ReconcileMismatch = {
  chainId: number;
  verseId: string;
  fields: string[];
  stale: boolean;
};

export type ReconcileDiffReport = {
  generatedAt: string;
  /** Rows this lane repaired directly: missing inserts + local_supply updates. */
  fixed: number;
  /** Rows handed to dirty(structure); never written by this lane. */
  mismatched: number;
  missing: number;
  /** Rows older than staleAfterMs that were recomputed. */
  stale: number;
  supplyUpdated: number;
  treasuryQueued: number;
  /** Rows compared against the Graph this round (sample ∪ stale). */
  sampled: number;
  chains: ReconcileChainReport[];
  mismatches: ReconcileMismatch[];
};

type CandidateRow = {
  verse_id: string;
  chain_id: number;
  stage: string;
  raise_asset: string;
  flash_genesis: boolean;
  landed_chain_ids: number[];
  created_at_epoch: string | null;
  genesis_raised: string;
  leverage_interest: string;
  preorder_raised: string;
  local_holders: number | null;
  local_supply: string | null;
  size_uasset: string;
  progress_sort: string | null;
  ends_at_epoch: string | null;
  unlocks_at_epoch: string | null;
  treasury_assets: unknown;
  treasury_usd: string | null;
};

type Candidate = { row: CandidateRow; stale: boolean };

type SupplyPageRow = { verse_id: string; local_supply: string | null };

type ChainReportState = ReconcileChainReport & { mismatches: ReconcileMismatch[] };

/** Same pacing discipline as the other lanes (spec §8.2): rows per second. */
type Pacer = { pace(rows: number): Promise<void> };

function createPacer(rowsPerSecond: number): Pacer {
  const startedAt = Date.now();
  let rows = 0;
  return {
    async pace(count: number) {
      rows += count;
      if (!Number.isFinite(rowsPerSecond) || rowsPerSecond <= 0) return;
      const remaining = (rows * 1000) / rowsPerSecond - (Date.now() - startedAt);
      if (remaining > 1) await new Promise((resolve) => setTimeout(resolve, remaining));
    },
  };
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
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

/** The stored row shape every candidate query returns. */
const CANDIDATE_COLUMNS = `
  verse_id::text AS verse_id,
  chain_id,
  stage,
  raise_asset,
  flash_genesis,
  landed_chain_ids,
  EXTRACT(EPOCH FROM created_at)::bigint::text AS created_at_epoch,
  genesis_raised::text AS genesis_raised,
  leverage_interest::text AS leverage_interest,
  preorder_raised::text AS preorder_raised,
  local_holders,
  local_supply::text AS local_supply,
  size_uasset::text AS size_uasset,
  progress_sort::text AS progress_sort,
  EXTRACT(EPOCH FROM ends_at)::bigint::text AS ends_at_epoch,
  EXTRACT(EPOCH FROM unlocks_at)::bigint::text AS unlocks_at_epoch,
  treasury_assets,
  treasury_usd::text AS treasury_usd`;

const SAMPLE_SQL = `
  SELECT ${CANDIDATE_COLUMNS}
  FROM verse_metrics
  WHERE chain_id = $1
  ORDER BY md5(verse_id::text || $2)
  LIMIT $3`;

const STALE_SQL = `
  SELECT ${CANDIDATE_COLUMNS}
  FROM verse_metrics
  WHERE chain_id = $1 AND updated_at < now() - ($2::bigint * interval '1 millisecond')
  ORDER BY updated_at ASC, verse_id ASC
  LIMIT $3`;

const SUPPLY_PAGE_SQL = `
  SELECT verse_id::text AS verse_id, local_supply::text AS local_supply
  FROM verse_metrics
  WHERE chain_id = $1
    AND stage IN ('locked', 'unlocked')
    AND ($2::numeric IS NULL OR verse_id > $2::numeric)
  ORDER BY verse_id
  LIMIT $3`;

// Missing-row insert: the structure lane's first-sight identity + structural
// columns, with no update arm. A concurrent structure write wins; this lane
// never overwrites a row that appeared between the existence check and here.
const INSERT_MISSING_SQL = `
  INSERT INTO verse_metrics (
    verse_id, chain_id, stage, raise_asset, flash_genesis, landed_chain_ids, created_at,
    genesis_raised, leverage_interest, preorder_raised, local_holders, local_supply,
    size_uasset, progress_sort, ends_at, unlocks_at, updated_at)
  VALUES (
    $1::numeric, $2, $3, $4, $5, $6, to_timestamp($7::double precision),
    $8::numeric, $9::numeric, $10::numeric, $11, NULL,
    $12::numeric, $13::numeric, to_timestamp($14::double precision),
    to_timestamp($15::double precision), now())
  ON CONFLICT (verse_id, chain_id) DO NOTHING`;

function sameLanded(stored: readonly number[], expected: readonly number[]): boolean {
  if (stored.length !== expected.length) return false;
  const left = [...stored].sort((a, b) => a - b);
  const right = [...expected].sort((a, b) => a - b);
  return left.every((value, index) => value === right[index]);
}

function treasuryMissing(row: CandidateRow): boolean {
  if (row.treasury_usd !== null) return false;
  const assets = row.treasury_assets;
  if (typeof assets !== 'object' || assets === null || Array.isArray(assets)) return false;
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
  if (!sameLanded(row.landed_chain_ids, graphRow.omnichainIds.map((chain) => Number(chain)))) {
    fields.push('landed_chain_ids');
  }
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
  if (row.size_uasset !== sizeOf(legs).toString()) fields.push('size_uasset');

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
): Promise<Map<string, bigint | null>> {
  const out = new Map<string, bigint | null>();
  try {
    const byAddress = await deps.ports.readThresholds(chainId);
    for (const [address, value] of byAddress) {
      const symbol = raiseAssetOf(chainId, address);
      if (symbol !== null) out.set(symbol, value);
    }
  } catch (error) {
    // A failed threshold read is not a zero: progress comparisons are skipped
    // this round (the same way the structure lane keeps old values).
    log.warn(
      { chainId, error: errorMessage(error) },
      'reconcile threshold read failed; progress comparisons skipped this round',
    );
  }
  return out;
}

/**
 * Insert one Graph row the DB never received and queue it for the structure
 * lane so omni_* is assembled by the lane that owns those columns.
 */
async function insertMissingRow(
  deps: ReconcileDeps,
  log: Logger,
  graphRow: VerseRow,
  thresholds: ReadonlyMap<string, bigint | null>,
  raiseAssetOf: RaiseAssetResolver,
): Promise<boolean> {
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
        raiseAsset,
        graphRow.flashGenesis,
        graphRow.omnichainIds.map((chain) => Number(chain)),
        graphRow.registeredAtTimestamp.toString(),
        graphRow.genesisRaised.toString(),
        graphRow.leverageInterest.toString(),
        graphRow.preorderRaised.toString(),
        graphRow.participantCount,
        sizeOf(legs).toString(),
        progress === null ? null : progress.toFixed(6),
        graphRow.endTime.toString(),
        graphRow.unlockTime.toString(),
      ],
    );
    if ((result.rowCount ?? 0) === 0) return false;
  } catch (error) {
    log.error(
      { chainId: graphRow.chainId, verseId: graphRow.verseId.toString(), error: errorMessage(error) },
      'reconcile missing-row insert failed',
    );
    return false;
  }
  await deps.dirty.enqueueDirty(graphRow.chainId, graphRow.verseId, 'structure');
  return true;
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
        if (await insertMissingRow(deps, log, graphRow, thresholds, raiseAssetOf)) {
          state.missing += 1;
          inserted += 1;
        }
      }
      await pacer.pace(inserted);
    }
  } catch (error) {
    // A failed walk leaves the chain's missing check partial; the next daily
    // round retries it. Never let one chain abort the others.
    log.error(
      { chainId, error: errorMessage(error) },
      'reconcile missing-row walk failed; chain report is partial',
    );
  }
}

/** Sample ∪ stale candidates, deduplicated by verse id; stale wins the flag. */
async function loadCandidates(
  deps: ReconcileDeps,
  chainId: number,
  sampleSize: number,
  staleAfterMs: number,
): Promise<Candidate[]> {
  const candidates = new Map<string, Candidate>();
  if (sampleSize > 0) {
    const dayKey = Math.floor(Date.now() / 86_400_000).toString();
    const sampled = await query<CandidateRow>(deps.pool, SAMPLE_SQL, [chainId, dayKey, sampleSize]);
    for (const row of sampled.rows) candidates.set(row.verse_id, { row, stale: false });
  }
  const stale = await query<CandidateRow>(deps.pool, STALE_SQL, [
    chainId,
    staleAfterMs.toString(),
    sampleSize,
  ]);
  for (const row of stale.rows) {
    // The stale flag is the stronger signal: a row that is both sampled and
    // stale must be reported once, as stale.
    candidates.set(row.verse_id, { row, stale: true });
  }
  return [...candidates.values()];
}

/** Compare the candidate set against one Graph batch; queue each mismatch. */
async function compareCandidates(
  deps: ReconcileDeps,
  log: Logger,
  chainId: number,
  candidates: readonly Candidate[],
  thresholds: ReadonlyMap<string, bigint | null>,
  raiseAssetOf: RaiseAssetResolver,
  state: ChainReportState,
): Promise<void> {
  if (candidates.length === 0) return;
  let graphById: Map<string, VerseRow>;
  try {
    const page = await deps.reader.fetchVersesByIds(
      chainId,
      candidates.map((candidate) => BigInt(candidate.row.verse_id)),
    );
    graphById = new Map(page.verses.map((row) => [row.verseId.toString(), row]));
  } catch (error) {
    log.error(
      { chainId, error: errorMessage(error) },
      'reconcile comparison read failed; no mismatch conclusions this round',
    );
    return;
  }

  for (const candidate of candidates) {
    state.sampled += 1;
    if (candidate.stale) state.stale += 1;
    const graphRow = graphById.get(candidate.row.verse_id);
    if (graphRow === undefined) continue;
    const fields = diffStructure(candidate.row, graphRow, thresholds, raiseAssetOf);
    if (fields.length === 0) continue;
    state.mismatched += 1;
    await deps.dirty.enqueueDirty(chainId, BigInt(candidate.row.verse_id), 'structure');
    if (state.mismatches.length < MAX_REPORTED_MISMATCHES) {
      state.mismatches.push({
        chainId,
        verseId: candidate.row.verse_id,
        fields,
        stale: candidate.stale,
      });
    }
  }
}

/**
 * Daily totalSupply re-read for every sealed row on the chain. This is the
 * lane's only metric write: cross-chain OFT transfers change the per-chain
 * distribution without changing the verse total, so the locked-time read goes
 * stale. A failed batch stops this chain's pass (no zero is ever written).
 */
async function refreshSupplies(
  deps: ReconcileDeps,
  log: Logger,
  chainId: number,
  pacer: Pacer,
  state: ChainReportState,
): Promise<void> {
  let cursor: string | null = null;
  while (true) {
    const page: QueryResult<SupplyPageRow> = await query<SupplyPageRow>(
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
      log.warn(
        { chainId, error: errorMessage(error) },
        'reconcile totalSupply read failed; remaining sealed rows keep their stored supply',
      );
      return;
    }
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
    await pacer.pace(updated);
    cursor = page.rows[page.rows.length - 1]!.verse_id;
    if (page.rows.length < SUPPLY_BATCH) return;
  }
}

/**
 * Treasury repair requests: a verse whose treasury snapshot was never written
 * (treasury_usd is null with empty balances) and whose governor exists on a
 * whitelisted landed chain gets a dirty(treasury) row. The treasury lane does
 * the actual balance read; this lane only detects the gap.
 */
async function queueMissingTreasury(
  deps: ReconcileDeps,
  log: Logger,
  candidates: readonly Candidate[],
  state: ChainReportState,
): Promise<void> {
  for (const candidate of candidates) {
    if (!treasuryMissing(candidate.row)) continue;
    const verseId = BigInt(candidate.row.verse_id);
    const chains = [
      ...new Set([candidate.row.chain_id, ...candidate.row.landed_chain_ids]),
    ].sort((a, b) => a - b);
    for (const chainId of chains) {
      if ((deps.config.treasuryWhitelist[chainId]?.length ?? 0) === 0) continue;
      let governor: string | null;
      try {
        governor = await deps.governors.resolveGovernor(chainId, verseId);
      } catch (error) {
        log.warn(
          { chainId, verseId: verseId.toString(), error: errorMessage(error) },
          'reconcile governor read failed; treasury gap not concluded',
        );
        continue;
      }
      if (governor === null) continue;
      await deps.dirty.enqueueDirty(chainId, verseId, 'treasury');
      state.treasuryQueued += 1;
      break;
    }
  }
}

async function reconcileChain(
  deps: ReconcileDeps,
  log: Logger,
  chainId: number,
  sampleSize: number,
  staleAfterMs: number,
  raiseAssetOf: RaiseAssetResolver,
): Promise<ChainReportState> {
  const state: ChainReportState = {
    chainId,
    graphRows: 0,
    missing: 0,
    sampled: 0,
    stale: 0,
    mismatched: 0,
    supplyUpdated: 0,
    treasuryQueued: 0,
    mismatches: [],
  };
  const thresholds = await readThresholds(deps, log, chainId, raiseAssetOf);
  const pacer = createPacer(deps.config.writeRate);

  await repairMissingRows(deps, log, chainId, thresholds, raiseAssetOf, pacer, state);

  let candidates: Candidate[] = [];
  try {
    candidates = await loadCandidates(deps, chainId, sampleSize, staleAfterMs);
  } catch (error) {
    log.error({ chainId, error: errorMessage(error) }, 'reconcile candidate query failed');
  }
  await compareCandidates(deps, log, chainId, candidates, thresholds, raiseAssetOf, state);
  await refreshSupplies(deps, log, chainId, pacer, state);
  await queueMissingTreasury(deps, log, candidates, state);
  return state;
}

/**
 * One reconcile round across every configured chain. Always returns the
 * brief's `{ fixed, mismatched }`; the full diff report is persisted for
 * health/ops in service_heartbeat and logged summary counters are exact.
 */
export async function runReconcile(deps: ReconcileDeps): Promise<ReconcileResult> {
  const log = deps.logger ?? defaultLogger;
  const sampleSize = deps.sampleSize ?? DEFAULT_RECONCILE_SAMPLE_SIZE;
  const staleAfterMs = deps.staleAfterMs ?? RECONCILE_STALE_MS;
  const raiseAssetOf = createRaiseAssetResolver(deps.config.treasuryWhitelist);

  const chains: ReconcileChainReport[] = [];
  const mismatches: ReconcileMismatch[] = [];
  for (const chainId of deps.config.chains) {
    try {
      const state = await reconcileChain(
        deps,
        log,
        chainId,
        sampleSize,
        staleAfterMs,
        raiseAssetOf,
      );
      chains.push({
        chainId: state.chainId,
        graphRows: state.graphRows,
        missing: state.missing,
        sampled: state.sampled,
        stale: state.stale,
        mismatched: state.mismatched,
        supplyUpdated: state.supplyUpdated,
        treasuryQueued: state.treasuryQueued,
      });
      mismatches.push(...state.mismatches);
    } catch (error) {
      log.error(
        { chainId, error: errorMessage(error) },
        'reconcile chain failed; continuing with the remaining chains',
      );
    }
  }

  const sum = (pick: (chain: ReconcileChainReport) => number): number =>
    chains.reduce((total, chain) => total + pick(chain), 0);
  const missing = sum((chain) => chain.missing);
  const supplyUpdated = sum((chain) => chain.supplyUpdated);
  const report: ReconcileDiffReport = {
    generatedAt: new Date().toISOString(),
    fixed: missing + supplyUpdated,
    mismatched: sum((chain) => chain.mismatched),
    missing,
    stale: sum((chain) => chain.stale),
    supplyUpdated,
    treasuryQueued: sum((chain) => chain.treasuryQueued),
    sampled: sum((chain) => chain.sampled),
    chains,
    mismatches,
  };

  try {
    await beatHeartbeat(deps.pool, {
      id: RECONCILE_LANE_ID,
      note: JSON.stringify(report),
    });
  } catch (error) {
    // The diff is still returned to the worker; losing the ops row must not
    // turn a completed round into a failed lane tick.
    log.warn({ error: errorMessage(error) }, 'could not record the reconcile diff report');
  }

  return { fixed: report.fixed, mismatched: report.mismatched };
}
