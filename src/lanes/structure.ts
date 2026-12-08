// Structure lane: the 5-minute writer of verse identity + structural metrics.
// Consumes the ingest layer (graph reader, watermark, dirty queue) and the
// derive layer (sizeOf / progressOf). Single-writer discipline:
// this lane owns the identity columns (insert-if-missing; stage tracks the
// lifecycle), the structural metric columns, local_supply (one RPC read per
// locked transition) and the verse-level omni_* columns — sums over the
// verse's stored sibling-chain rows, never Graph sibling-chain queries.
// Money-path numerics are bigint in memory and exact decimal strings across
// SQL; only integer counters pass through Number.
import { type Pool } from 'pg';
import type { Logger } from 'pino';
import { erc20Abi, type Address, type PublicClient } from 'viem';

import type { Config } from '../config.ts';
import { chunked } from '../chunk.ts';
import { queryWithRetry as query, readDatabaseNowPrecise } from '../db.ts';
import { createSharedWritePacer, type Pacer } from '../pacing.ts';
import { createOutrunClient } from '../rpc.ts';
import { dirtyRefKey, requeueDirty, type DirtyStore, type DirtyRow } from '../ingest/dirty.ts';
import { requestSignal, type GraphReader, type VerseRow } from '../ingest/graph.ts';
import type { WatermarkStore } from '../ingest/watermark.ts';
import { logger as defaultLogger } from '../logger.ts';
import { errorMessageOf, isAbortError } from '../redact.ts';
import { progressOf, sizeOf, type FundraisingLegs } from '../metrics/derive.ts';
import {
  createRaiseAssetResolver,
  type RaiseAssetResolver,
} from '../metrics/treasury-assets.ts';

/** Each round rescans "bookmark − 10 minutes". */
export const STRUCTURE_LOOKBACK_SECONDS = 600n;

/** Batches of 200–1000 rows, sorted by verse_id for lock order. */
export const STRUCTURE_BATCH_ROWS = 500;

/**
 * Rows per dirty take. A batch size, not the round's work cap: the round is
 * bounded by the write rate, so `drainDirty` keeps taking batches until the
 * queue drains or its drain budget is spent.
 */
const DIRTY_BATCH_ROWS = 500;
const ZERO_ADDRESS = '0x0000000000000000000000000000000000000000';

// ---------------------------------------------------------------------------
// Ports: RPC reads the lane needs (viem multicall behind injected clients)
// ---------------------------------------------------------------------------

/**
 * Launcher views the lane needs. `getMemeverseByVerseId` declares only a
 * prefix of the on-chain struct: viem decoding ignores tuple tail fields past
 * the declared components, and `memecoin` (the only field read) sits inside
 * the prefix.
 */
export const memeverseViewAbi = [
  {
    type: 'function',
    name: 'getMemeverseByVerseId',
    stateMutability: 'view',
    inputs: [{ name: 'verseId', type: 'uint256' }],
    outputs: [
      {
        name: 'verse',
        type: 'tuple',
        internalType: 'struct IMemeverseLauncher.Memeverse',
        components: [
          { name: 'name', type: 'string' },
          { name: 'symbol', type: 'string' },
          { name: 'uri', type: 'string' },
          { name: 'desc', type: 'string' },
          { name: 'uAsset', type: 'address' },
          { name: 'currentStage', type: 'uint8' },
          { name: 'flashGenesis', type: 'bool' },
          { name: 'memecoin', type: 'address' },
        ],
      },
    ],
  },
] as const;

/** `fundMetaDatas(uAsset) -> (minTotalFund, fundBasedAmount)` on the launcher. */
export const fundMetaAbi = [
  {
    type: 'function',
    name: 'fundMetaDatas',
    stateMutability: 'view',
    inputs: [{ name: 'uAsset', type: 'address' }],
    outputs: [
      { name: '', type: 'uint256' },
      { name: '', type: 'uint256' },
    ],
  },
] as const;

export type StructureLanePorts = {
  /**
   * uAsset (lowercase) -> minTotalFund for one chain; a null value means the
   * combo read failed (no change conclusion may be drawn from it).
   */
  readThresholds(chainId: number): Promise<Map<string, bigint | null>>;
  /**
   * verseId (string) -> memecoin totalSupply for the chain's locked
   * transitions; null means the read failed for that verse.
   */
  readTotalSupplies(
    chainId: number,
    verseIds: readonly bigint[],
  ): Promise<Map<string, bigint | null>>;
  /**
   * One-off `decimals()` sample for the chain's uAssets (the 18-decimal
   * assumption, checked once by backfill). Keyed by lowercase address; a null
   * value means that token's read failed (unknown, not a zero).
   */
  readUAssetDecimals(
    chainId: number,
    assets: readonly Address[],
  ): Promise<Map<string, number | null>>;
};

export type ViemStructurePortsOptions = {
  chains: ReadonlyArray<{ chainId: number; rpcUrls: readonly string[] }>;
  /** MemeverseLauncher address per chain (verse -> memecoin, fund metadata). */
  launcher: Readonly<Record<number, Address>>;
  /** uAsset addresses to poll per chain — the 9 (chain, uAsset) combos. */
  uAssets: Readonly<Record<number, readonly Address[]>>;
};

/** Build the lane's RPC ports from viem public clients over per-chain HTTP RPC. */
export function createViemStructurePorts(options: ViemStructurePortsOptions): StructureLanePorts {
  const clients = new Map<number, PublicClient>();
  for (const { chainId, rpcUrls } of options.chains) {
    clients.set(chainId, createOutrunClient(chainId, rpcUrls));
  }
  const clientFor = (chainId: number): PublicClient => {
    const client = clients.get(chainId);
    if (client === undefined) throw new Error(`no RPC client configured for chain ${chainId}`);
    return client;
  };
  const launcherFor = (chainId: number): Address => {
    const address = options.launcher[chainId];
    if (address === undefined) {
      throw new Error(`no MemeverseLauncher configured for chain ${chainId}`);
    }
    return address;
  };

  return {
    async readThresholds(chainId) {
      const assets = options.uAssets[chainId] ?? [];
      const out = new Map<string, bigint | null>();
      if (assets.length === 0) return out;
      // viem's generic inference over mapped contract arrays stays wide, so the
      // result shape is pinned structurally here (no any, exact fields).
      const results = (await clientFor(chainId).multicall({
        contracts: assets.map((asset) => ({
          address: launcherFor(chainId),
          abi: fundMetaAbi,
          functionName: 'fundMetaDatas',
          args: [asset],
        })),
        allowFailure: true,
      })) as unknown as Array<
        { status: 'success'; result: [bigint, bigint] } | { status: 'failure'; result: null }
      >;
      results.forEach((entry, index) => {
        out.set(assets[index]!.toLowerCase(), entry.status === 'success' ? entry.result[0] : null);
      });
      return out;
    },

    async readTotalSupplies(chainId, verseIds) {
      const out = new Map<string, bigint | null>();
      if (verseIds.length === 0) return out;
      const client = clientFor(chainId);
      const launcher = launcherFor(chainId);
      const verses = (await client.multicall({
        contracts: verseIds.map((verseId) => ({
          address: launcher,
          abi: memeverseViewAbi,
          functionName: 'getMemeverseByVerseId',
          args: [verseId],
        })),
        allowFailure: true,
      })) as unknown as Array<
        | { status: 'success'; result: { memecoin: Address } }
        | { status: 'failure'; result: null }
      >;
      const resolved: Array<{ verseId: bigint; memecoin: Address }> = [];
      verses.forEach((entry, index) => {
        if (entry.status === 'success' && entry.result.memecoin !== ZERO_ADDRESS) {
          resolved.push({ verseId: verseIds[index]!, memecoin: entry.result.memecoin });
        }
      });
      if (resolved.length === 0) return out;
      const supplies = (await client.multicall({
        contracts: resolved.map((row) => ({
          address: row.memecoin,
          abi: erc20Abi,
          functionName: 'totalSupply',
        })),
        allowFailure: true,
      })) as unknown as Array<
        { status: 'success'; result: bigint } | { status: 'failure'; result: null }
      >;
      resolved.forEach((row, index) => {
        const entry = supplies[index]!;
        out.set(row.verseId.toString(), entry.status === 'success' ? entry.result : null);
      });
      return out;
    },

    async readUAssetDecimals(chainId, assets) {
      const out = new Map<string, number | null>();
      if (assets.length === 0) return out;
      const results = (await clientFor(chainId).multicall({
        contracts: assets.map((asset) => ({
          address: asset,
          abi: erc20Abi,
          functionName: 'decimals',
        })),
        allowFailure: true,
      })) as unknown as Array<
        { status: 'success'; result: number } | { status: 'failure'; result: null }
      >;
      assets.forEach((asset, index) => {
        const entry = results[index]!;
        out.set(asset.toLowerCase(), entry.status === 'success' ? Number(entry.result) : null);
      });
      return out;
    },
  };
}

// ---------------------------------------------------------------------------
// Lane
// ---------------------------------------------------------------------------

export type StructureLaneDeps = {
  pool: Pool;
  config: Config;
  /**
   * Chains the readiness/threshold/scan phases process; defaults to
   * `config.chains`. /recompute narrows it to the requested chain (its dirty
   * store is already verse-scoped) instead of building a scoped Config.
   */
  chains?: readonly number[];
  reader: GraphReader;
  watermark: WatermarkStore;
  dirty: DirtyStore;
  ports: StructureLanePorts;
  logger?: Logger;
  /** Rows per second cap; defaults to config.writeRate. */
  writeRate?: number;
  /** Override the 500-row processing batch (tests). */
  batchSize?: number;
  /**
   * Wall-clock budget for draining dirty(structure) this round (the worker
   * passes half the lane period). Absent or 0 keeps the single-batch
   * behaviour for callers that are not the timed lane (the /recompute path).
   */
  drainBudgetMs?: number;
  /**
   * Run the threshold sync (read the live thresholds and apply any change).
   * The /recompute request path sets false: it recomputes one verse's
   * structural columns but does not publish threshold-derived progress, so no
   * marker/batch snapshot can race the timed lane's batch. The timed lane is
   * the sole progress publisher.
   */
  applyThresholdChanges?: boolean;
  /**
   * The worker's shutdown signal. Once it aborts the round leaves at its next
   * loop boundary, before writing anything more; absent for callers that are
   * not the timed lane (the /recompute request path).
   */
  signal?: AbortSignal;
};

/** A chain whose indexer failed the round-start readiness probe. */
export type NotReadyChain = { chainId: number; reason: string };

export type StructureLaneResult = {
  scanned: number;
  written: number;
  /** Present only when a chain is not ready: that chain was skipped this round
   *  (no threshold sync, no dirty re-read, no scan); the others still ran, so
   *  `scanned`/`written` may be non-zero. */
  notReady?: NotReadyChain[];
};

/** Minimal readiness probe: fails when the deployed indexer lacks either field it
 *  reads (lastActivityAt is the walk cursor; totalLeveragedDebt feeds the genesis
 *  market cap, so an indexer without them must stop the lanes, not be queried). */
const READINESS_QUERY = `query IndexerReadiness {
  verses(first: 1, orderBy: lastActivityAt, orderDirection: desc) { lastActivityAt totalLeveragedDebt }
}`;

/**
 * The indexer readiness probe, exported so the worker's startup self-check
 * applies exactly the same rule as the lane (the lane re-checks at round start;
 * the worker uses this to refuse to write at all until the indexer is ready).
 * `signal` is the caller's shutdown: it cuts a probe in flight short, and the
 * probe then rejects with the abort itself — never an "unready" verdict about
 * the indexer, which the lane would otherwise carry through a shutdown.
 */
export async function probeIndexerReadiness(
  endpoint: string,
  timeoutMs: number,
  signal?: AbortSignal,
): Promise<string | null> {
  let response: Response;
  try {
    response = await fetch(endpoint, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ query: READINESS_QUERY }),
      signal: requestSignal(timeoutMs, signal),
    });
  } catch (cause) {
    if (signal?.aborted) throw cause;
    return `probe request failed: ${errorMessage(cause)}`;
  }
  let body: { data?: { verses?: { lastActivityAt?: string }[] }; errors?: { message: string }[] };
  try {
    body = (await response.json()) as typeof body;
  } catch (cause) {
    if (signal?.aborted) throw cause;
    if (isAbortError(cause)) {
      return `probe timed out after ${timeoutMs}ms (HTTP ${response.status})`;
    }
    return `probe returned non-JSON (HTTP ${response.status})`;
  }
  if (!response.ok) return `probe answered HTTP ${response.status}`;
  if (body.errors !== undefined && body.errors.length > 0) {
    return `indexer lacks lastActivityAt/totalLeveragedDebt: ${body.errors.map((e) => e.message).join('; ')}`;
  }
  const top = body.data?.verses?.[0];
  if (top !== undefined) {
    const raw = top.lastActivityAt ?? '';
    const newest = /^[+-]?\d+$/.test(raw) ? BigInt(raw) : 0n;
    if (newest === 0n) {
      return 'newest verse still reports lastActivityAt = 0 (indexer backfill incomplete)';
    }
  }
  return null;
}

function errorMessage(error: unknown): string {
  return errorMessageOf(error);
}


function byVerseId(a: VerseRow, b: VerseRow): number {
  return a.verseId < b.verseId ? -1 : a.verseId > b.verseId ? 1 : 0;
}

type ExistingVerseRow = {
  verse_id: string;
  stage: string;
  local_supply: string | null;
};

type SiblingLegRow = {
  verse_id: string;
  chain_id: number;
  landed_chain_ids: number[];
  genesis_raised: string;
  leverage_interest: string;
  local_holders: number | null;
  local_supply: string | null;
};

type RoundContext = {
  deps: StructureLaneDeps;
  log: Logger;
  /** The chains the readiness/threshold/scan phases process (deps.chains or config.chains). */
  chains: readonly number[];
  /** chainId -> (raise_asset symbol -> threshold | null-combo-failed) */
  thresholds: Map<number, Map<string, bigint | null>>;
  /** chainId -> last_activity_ts at round start (omni_as_of source). */
  syncTs: Map<number, bigint>;
  /** Chains whose indexer failed the round-start probe: every per-chain step
   *  (threshold sync, dirty re-read, change scan) skips them this round. */
  notReady: ReadonlySet<number>;
  /** uAsset address -> `raise_asset` symbol (the stored column's domain). */
  raiseAssetOf: RaiseAssetResolver;
  pacer: Pacer;
};

type VerseOutcome = { verseId: bigint; error: string | null };

// Local-row upsert. Insert arm carries the identity columns (first sight);
// update arm refreshes only what this lane owns — stage tracks the lifecycle,
// the other identity columns keep their first-seen values. progress and
// local_supply coalesce so a missing read never clobbers the last good value,
// which also makes replaying a row a no-op (idempotent restart mid tie group).
// Verse-level identity (raise_asset/flash_genesis/landed_chain_ids) and the
// verse-level size live in verse_totals and are written by UPSERT_TOTALS_SQL.
// leverage_debt is the borrowed principal behind the leveraged leg (only the genesis
// market cap reads it); every write carries it, so a NULL value is unknown and is
// healed when its queued re-read lands.
const UPSERT_VERSE_SQL = `
  INSERT INTO verse_metrics (
    verse_id, chain_id, stage, created_at,
    genesis_raised, leverage_interest, leverage_debt, preorder_raised, local_holders, local_supply,
    progress_sort, ends_at, unlocks_at, updated_at)
  VALUES (
    $1::numeric, $2, $3, to_timestamp($4::double precision),
    $5::numeric, $6::numeric, $13::numeric, $7::numeric, $8, $9::numeric,
    $10::numeric, to_timestamp($11::double precision), to_timestamp($12::double precision), now())
  ON CONFLICT (verse_id, chain_id) DO UPDATE SET
    stage = EXCLUDED.stage,
    genesis_raised = EXCLUDED.genesis_raised,
    leverage_interest = EXCLUDED.leverage_interest,
    leverage_debt = EXCLUDED.leverage_debt,
    preorder_raised = EXCLUDED.preorder_raised,
    local_holders = EXCLUDED.local_holders,
    local_supply = COALESCE(EXCLUDED.local_supply, verse_metrics.local_supply),
    progress_sort = COALESCE(EXCLUDED.progress_sort, verse_metrics.progress_sort),
    ends_at = EXCLUDED.ends_at,
    unlocks_at = EXCLUDED.unlocks_at,
    updated_at = now()`;

// Verse-level identity + aggregate size: one row per verse. The landed set is
// unioned with the stored value so a concurrent chain round cannot drop a
// chain that just landed. size_uasset is the sum of every landed chain's
// genesis+leverage.
const UPSERT_TOTALS_SQL = `
  INSERT INTO verse_totals (
    verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset, updated_at)
  VALUES ($1::numeric, $2, $3, $4::int[], $5::numeric, now())
  ON CONFLICT (verse_id) DO UPDATE SET
    -- First-seen symbol wins; an address-shaped value (or NULL) is healed.
    raise_asset = CASE
      WHEN verse_totals.raise_asset IS NULL
        OR verse_totals.raise_asset ~ '^0x[0-9a-fA-F]{40}$'
      THEN EXCLUDED.raise_asset
      ELSE verse_totals.raise_asset
    END,
    landed_chain_ids = ARRAY(
      SELECT DISTINCT u FROM unnest(verse_totals.landed_chain_ids || EXCLUDED.landed_chain_ids) AS u
      ORDER BY u
    ),
    size_uasset = EXCLUDED.size_uasset,
    updated_at = now()`;

// Verse-level omni write: omni_raised / omni_holders are the readable-chain
// aggregates, always published — never null, never a kept stale value.
// `complete` is the informational "every landed chain was readable" bit that
// drives the reconcile omni queue. omni_supply follows the readable-chain rule,
// but when no landed chain's supply is readable there is no sum to publish and
// the COALESCE keeps the stored one. Inserts from the existing totals row (created by UPSERT_TOTALS_SQL above), so it never
// fabricates identity values.
const OMNI_WRITE_SQL = `
  INSERT INTO verse_totals (
    verse_id, raise_asset, omni_raised, omni_holders, omni_supply, omni_complete, omni_as_of, updated_at)
  SELECT t.verse_id, t.raise_asset, $2::numeric, $3, $5::numeric, $6,
         to_timestamp($4::double precision), now()
  FROM verse_totals t WHERE t.verse_id = $1::numeric
  ON CONFLICT (verse_id) DO UPDATE SET
    omni_raised = EXCLUDED.omni_raised,
    omni_holders = EXCLUDED.omni_holders,
    omni_supply = COALESCE(EXCLUDED.omni_supply, verse_totals.omni_supply),
    omni_complete = EXCLUDED.omni_complete,
    omni_as_of = EXCLUDED.omni_as_of,
    updated_at = now()`;

// Threshold-change refresh: one of the 9 combos changed -> refresh progress
// for all rows of that (chain, asset). Each write batch is bounded at 200–1000
// rows, so the combo is paged by verse_id and each page is one short statement
// instead of one unbounded UPDATE that cannot fit the 5 s pool
// statement_timeout. The modulo form keeps the integer division exact in
// Postgres numeric and matches derive's truncation at 6 decimals, saturating at
// the numeric(18,6) column bound: floor(g * 100 * 10^6 / t) / 10^6.
const THRESHOLD_BATCH_ROWS = 1_000;

const PROGRESS_BATCH_IDS_SQL = `
  SELECT m.verse_id
  FROM verse_metrics m
  JOIN verse_totals t ON t.verse_id = m.verse_id
  WHERE m.chain_id = $1 AND t.raise_asset = $2 AND m.verse_id > $3::numeric
  ORDER BY m.verse_id
  LIMIT $4`;

const PROGRESS_BATCH_WRITE_SQL = `
  UPDATE verse_metrics m
  SET progress_sort = CASE
        WHEN $3::numeric <= 0 THEN NULL
        ELSE LEAST(
          trunc(
            ((GREATEST(m.genesis_raised, m.leverage_interest) * 100000000
              - (GREATEST(m.genesis_raised, m.leverage_interest) * 100000000) % $3::numeric)
             / $3::numeric) / 1000000, 6),
          999999999999.999999)
      END,
      updated_at = now()
  WHERE m.chain_id = $1 AND m.verse_id = ANY($2::numeric[])`;

async function writeVerse(
  ctx: RoundContext,
  chainId: number,
  verse: VerseRow,
  prior: ExistingVerseRow | undefined,
  siblingRows: readonly SiblingLegRow[] | undefined,
  supplies: ReadonlyMap<string, bigint>,
): Promise<void> {
  const legs: FundraisingLegs = {
    normal: verse.genesisRaised,
    leverage: verse.leverageInterest,
    leverageDebt: verse.leveragedDebt,
    preorder: verse.preorderRaised,
  };
  const size = sizeOf(legs);
  // `raise_asset` is the symbol domain; the Graph hands us an
  // address. An unmapped uAsset is a config gap: keep the run alive but make it
  // visible instead of silently writing a value no filter can match.
  const resolved = ctx.raiseAssetOf(chainId, verse.uAsset);
  if (resolved === null) {
    ctx.log.warn(
      { chainId, uAsset: verse.uAsset },
      'uAsset is not in the treasury whitelist; storing the address as raise_asset',
    );
  }
  const raiseAsset = resolved ?? verse.uAsset.toLowerCase();
  const threshold = ctx.thresholds.get(chainId)?.get(raiseAsset);
  const progress = progressOf(legs, threshold === undefined ? null : threshold);

  // The verse's landed set is derived from verified row presence only — this
  // chain's row (written below) plus every stored sibling row — never from
  // `verse.omnichainIds`, which is the registration REQUEST set: a delivery
  // that failed and is retried past endTime reverts RegistrationExpired
  // forever, so a requested chain may never land, and seeding it here would
  // null the verse's omni sums and market cap permanently. Sibling stored
  // sets stay in the union so a chain whose row landed between this row's
  // insert and its totals write is not dropped. Consequence: a brand-new
  // verse publishes its landed-subset sums as complete on the first round; a
  // sibling that lands later is unioned in and the omni values are
  // overwritten next round — the live lane's landed-set semantics. The NULL
  // and keep-last arms below only guard stored supersets and missing holder
  // counts. Chain ids are uint32 (Number is exact).
  const landed = new Set<number>([chainId]);
  const siblingByChain = new Map(siblingRows?.map((row) => [row.chain_id, row]) ?? []);
  for (const sibling of siblingRows ?? []) {
    landed.add(sibling.chain_id);
    for (const chain of sibling.landed_chain_ids) landed.add(chain);
  }
  const landedChains = [...landed].sort((a, b) => a - b);

  // `complete` = every landed chain was readable (row + holder count). It
  // does not gate the published value — the omni aggregates below always sum
  // the readable chains — it only tells the reconcile omni queue to keep
  // retrying until every chain is readable.
  const missing = landedChains.filter((chain) => {
    if (chain === chainId) return false; // this row is being written with verse.participantCount
    const sibling = siblingByChain.get(chain);
    return sibling === undefined || sibling.local_holders === null;
  });
  const complete = missing.length === 0;

  // Verse-level size = every landed chain's genesis+leverage; the site ranks
  // across chains, so totals holds the sum.
  let verseSize = size;
  for (const chain of landedChains) {
    if (chain === chainId) continue;
    const sibling = siblingByChain.get(chain);
    if (sibling !== undefined) {
      verseSize += BigInt(sibling.genesis_raised) + BigInt(sibling.leverage_interest);
    }
  }

  // omni_supply is the same readable-chain sum as omni_raised/omni_holders
  // below: every landed chain with a stored supply contributes it (0 on a
  // chain that has not locked yet — the memecoin exists from registration,
  // so the read is not stage-bound), a chain without one contributes nothing.
  // With no readable supply at all there is nothing to publish and
  // OMNI_WRITE_SQL's COALESCE keeps the stored sum.
  const supply = supplies.get(verse.verseId.toString());
  const ownSupply = supply ?? (prior?.local_supply != null ? BigInt(prior.local_supply) : null);
  let supplySum: bigint | null = ownSupply;
  for (const chain of landedChains) {
    if (chain === chainId) continue;
    const sibling = siblingByChain.get(chain);
    if (sibling === undefined || sibling.local_supply === null) continue;
    supplySum = (supplySum ?? 0n) + BigInt(sibling.local_supply);
  }

  // omni_raised / omni_holders are always the sum over the readable chains — a
  // landed chain without a row or a holder count contributes nothing; they
  // never null the verse's totals and no stale value is kept. omni_supply keeps
  // the stored sum only when no landed chain's supply is readable.
  let omniHolders = verse.participantCount;
  const contributed: number[] = [chainId];
  for (const chain of landedChains) {
    if (chain === chainId) continue;
    const sibling = siblingByChain.get(chain);
    if (sibling === undefined || sibling.local_holders === null) continue;
    contributed.push(chain);
    omniHolders += sibling.local_holders;
  }
  // omni_as_of = min watermark across the chains that actually contributed;
  // a contributed chain with no watermark yet makes the as-of unknown rather
  // than silently newer.
  let asOf: bigint | null = null;
  for (const chain of contributed) {
    const ts = ctx.syncTs.get(chain);
    if (ts === undefined) {
      asOf = null;
      break;
    }
    if (asOf === null || ts < asOf) asOf = ts;
  }

  const verseIdStr = verse.verseId.toString();
  // Each payload statement bills the shared pacer its own affected-row count
  // (row versions: one verse_metrics row plus two verse_totals upserts per verse).
  // The dirty / watermark bookkeeping around them is not billed, as in the other lanes.
  const verseWrite = await query(ctx.deps.pool, UPSERT_VERSE_SQL, [
    verseIdStr,
    chainId,
    verse.stage,
    verse.registeredAtTimestamp.toString(),
    verse.genesisRaised.toString(),
    verse.leverageInterest.toString(),
    verse.preorderRaised.toString(),
    verse.participantCount,
    supply === undefined ? null : supply.toString(),
    progress,
    verse.endTime.toString(),
    verse.unlockTime.toString(),
    verse.leveragedDebt.toString(),
  ]);
  await ctx.pacer.pace(verseWrite.rowCount ?? 0, ctx.deps.signal);
  // Identity + verse-level size: one row per verse, independent of chain count.
  const totalsWrite = await query(ctx.deps.pool, UPSERT_TOTALS_SQL, [
    verseIdStr,
    raiseAsset,
    verse.flashGenesis,
    landedChains,
    verseSize.toString(),
  ]);
  await ctx.pacer.pace(totalsWrite.rowCount ?? 0, ctx.deps.signal);

  const omniWrite = await query(ctx.deps.pool, OMNI_WRITE_SQL, [
    verseIdStr,
    verseSize.toString(),
    omniHolders,
    asOf === null ? null : asOf.toString(),
    supplySum === null ? null : supplySum.toString(),
    complete,
  ]);
  await ctx.pacer.pace(omniWrite.rowCount ?? 0, ctx.deps.signal);

  await requeueDirty(ctx.deps.dirty, chainId, verse.verseId, 'price');
  // Treasury balances are event-driven: read them on first
  // sight AND when the verse enters its settled stages, because a verse is
  // first inserted while still in genesis (no governor exists yet, so that read
  // writes the empty/NULL placeholder) and the governor only appears at
  // settlement. ChangeStage updates lastActivityAt, so this row is rescanned
  // exactly when the transition is indexed. Waiting for reconcile would leave
  // a settled verse out of the treasury sort for up to a full coverage cycle.
  const justSealed =
    prior !== undefined &&
    prior.stage !== verse.stage &&
    (verse.stage === 'locked' || verse.stage === 'unlocked');
  if (prior === undefined || justSealed) {
    await requeueDirty(ctx.deps.dirty, chainId, verse.verseId, 'treasury');
  }
}

async function processVerses(
  ctx: RoundContext,
  chainId: number,
  verses: readonly VerseRow[],
): Promise<VerseOutcome[]> {
  const pool = ctx.deps.pool;
  const ids = verses.map((verse) => verse.verseId.toString());

  const existing = new Map<string, ExistingVerseRow>();
  const siblings = new Map<string, SiblingLegRow[]>();
  for (const chunk of chunked(ids, STRUCTURE_BATCH_ROWS)) {
    const selfRows = await query<ExistingVerseRow>(
      pool,
      `SELECT verse_id, stage, local_supply
       FROM verse_metrics
       WHERE chain_id = $1 AND verse_id = ANY($2::numeric[])`,
      [chainId, chunk],
    );
    for (const row of selfRows.rows) existing.set(row.verse_id, row);
    const legRows = await query<SiblingLegRow>(
      pool,
      `SELECT m.verse_id, m.chain_id, COALESCE(t.landed_chain_ids, '{}'::int[]) AS landed_chain_ids,
              m.genesis_raised, m.leverage_interest, m.local_holders, m.local_supply
       FROM verse_metrics m
       LEFT JOIN verse_totals t ON t.verse_id = m.verse_id
       WHERE m.verse_id = ANY($1::numeric[])`,
      [chunk],
    );
    for (const row of legRows.rows) {
      const list = siblings.get(row.verse_id) ?? [];
      list.push(row);
      siblings.set(row.verse_id, list);
    }
  }

  // One supply multicall per chain per call, for every row that has no stored
  // supply yet or just changed stage. The read is not stage-bound: the memecoin
  // exists from registration (totalSupply is 0 until the chain locks, plus
  // whatever OFT moved in), so a first-sight genesis row reads it like a
  // locked one, and a failed read leaves the row without a supply for the next
  // reprocess to retry. A row first seen at `unlocked` (rebuild or a worker
  // outage spanning the lock transition) gets the read too, or it stays null
  // and drops out of the market-cap ranking.
  const needSupply = verses.filter((verse) => {
    const prior = existing.get(verse.verseId.toString());
    return prior === undefined || prior.stage !== verse.stage || prior.local_supply === null;
  });
  const supplies = new Map<string, bigint>();
  if (needSupply.length > 0) {
    try {
      const read = await ctx.deps.ports.readTotalSupplies(
        chainId,
        needSupply.map((verse) => verse.verseId),
      );
      for (const [id, supply] of read) {
        if (supply !== null) supplies.set(id, supply);
      }
    } catch (error) {
      if (ctx.deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      ctx.log.warn(
        { chainId, error: errorMessage(error) },
        'totalSupply multicall failed; local_supply stays null this round',
      );
    }
  }

  const outcomes: VerseOutcome[] = [];
  for (const verse of verses) {
    const verseIdStr = verse.verseId.toString();
    try {
      await writeVerse(
        ctx,
        chainId,
        verse,
        existing.get(verseIdStr),
        siblings.get(verseIdStr),
        supplies,
      );
      outcomes.push({ verseId: verse.verseId, error: null });
    } catch (error) {
      if (ctx.deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      outcomes.push({ verseId: verse.verseId, error: errorMessage(error) });
    }
  }
  return outcomes;
}

/** threshold_state sync: read the 9 combos, batch-refresh progress on change. */
async function syncThresholds(ctx: RoundContext): Promise<void> {
  const pool = ctx.deps.pool;
  const storedRows = await query<{ chain_id: number; u_asset: string; min_total_fund: string | null }>(
    pool,
    'SELECT chain_id, u_asset, min_total_fund FROM threshold_state',
    [],
  );
  const stored = new Map(
    storedRows.rows.map((row) => [`${row.chain_id}:${row.u_asset}`, row.min_total_fund]),
  );

  for (const chainId of ctx.chains) {
    // Thresholds come from the launcher over RPC, but the batch update they
    // drive writes this chain's rows: leave the chain alone while its indexer
    // is unready, like every other per-chain step.
    if (ctx.notReady.has(chainId)) continue;
    ctx.deps.signal?.throwIfAborted();
    let observedByAddress: Map<string, bigint | null>;
    try {
      observedByAddress = await ctx.deps.ports.readThresholds(chainId);
    } catch (error) {
      if (ctx.deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      ctx.log.warn(
        { chainId, error: errorMessage(error) },
        'threshold multicall failed; threshold_state untouched, verse progress keeps stored values',
      );
      // The marker is the last applied value for this chain. Reusing it keeps
      // this round's scan/drain consistent with the rows already on disk; the
      // next successful read applies any real change.
      const applied = new Map<string, bigint>();
      const prefix = `${chainId}:`;
      for (const [key, storedValue] of stored) {
        if (!key.startsWith(prefix) || storedValue === null) continue;
        applied.set(key.slice(prefix.length), BigInt(storedValue));
      }
      ctx.thresholds.set(chainId, applied);
      continue;
    }
    // The RPC port keys by uAsset address (what the contract call takes); the
    // stored column and the progress batch both live in the symbol domain.
    const observed = new Map<string, bigint | null>();
    for (const [address, value] of observedByAddress) {
      const symbol = ctx.raiseAssetOf(chainId, address);
      if (symbol === null) continue;
      observed.set(symbol, value);
    }
    ctx.thresholds.set(chainId, observed);
    for (const [asset, value] of observed) {
      if (value === null) continue; // combo read failed — no change conclusion
      if (stored.get(`${chainId}:${asset}`) === value.toString()) continue;
      try {
        // Pending: the marker is absent while the rows are rewritten, so a
        // failure or crash — or an owner reverting the threshold — always makes
        // the next round retry instead of trusting a stale "synced" value.
        await query(
          pool,
          'DELETE FROM threshold_state WHERE chain_id = $1 AND u_asset = $2',
          [chainId, asset],
        );
        let cursor = '-1';
        for (;;) {
          ctx.deps.signal?.throwIfAborted();
          const page = await query<{ verse_id: string }>(pool, PROGRESS_BATCH_IDS_SQL, [
            chainId,
            asset,
            cursor,
            THRESHOLD_BATCH_ROWS,
          ]);
          if (page.rows.length === 0) break;
          const ids = page.rows.map((row) => row.verse_id);
          // Pace before the write: charging a whole page after it would let the
          // statement burst past the shared write budget.
          await ctx.pacer.pace(ids.length, ctx.deps.signal);
          await query(pool, PROGRESS_BATCH_WRITE_SQL, [chainId, ids, value.toString()]);
          cursor = ids[ids.length - 1]!;
        }
        await query(
          pool,
          `INSERT INTO threshold_state (chain_id, u_asset, min_total_fund, observed_at)
           VALUES ($1, $2, $3::numeric, now())
           ON CONFLICT (chain_id, u_asset)
           DO UPDATE SET min_total_fund = EXCLUDED.min_total_fund, observed_at = now()`,
          [chainId, asset, value.toString()],
        );
      } catch (error) {
        if (ctx.deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
        // Leave this combo unsynced for the next round. One combo's DB failure
        // must not skip the other combos, the dirty drain, or the scan.
        ctx.log.error(
          { chainId, asset, error: errorMessage(error) },
          'threshold change batch failed; threshold_state left unsynced for retry',
        );
      }
    }
  }
}

/**
 * dirty(structure) drain: take batches until the queue drains or the round's
 * drain budget is spent, settling each batch before the next take (takeDirty
 * does not claim rows, so an unsettled row would come back in the next batch).
 * Rows this round already attempted are filtered out: their backoff can elapse
 * mid-drain and re-taking them would spend a second attempt on the same
 * evidence — they stay queued for the next round instead.
 */
async function drainDirty(ctx: RoundContext): Promise<number> {
  const budgetMs = ctx.deps.drainBudgetMs ?? 0;
  const startedAt = Date.now();
  const attempted = new Set<string>();
  let written = 0;
  for (;;) {
    ctx.deps.signal?.throwIfAborted();
    // Ask for the rows this round can serve: an unready chain's backlog must
    // not fill the take window and starve the ready chains behind it.
    const taken = await ctx.deps.dirty.takeDirty(
      'structure',
      DIRTY_BATCH_ROWS,
      ctx.notReady.size > 0 ? { excludeChainIds: [...ctx.notReady] } : undefined,
    );
    const rows = taken.filter((row) => !attempted.has(dirtyRefKey(row)));
    if (rows.length === 0) break;
    const batch = await drainDirtyBatch(ctx, rows);
    written += batch.written;
    for (const row of batch.failed) attempted.add(dirtyRefKey(row));
    // Taken but not attempted (unready chain): re-reading a take that skips the
    // round must not spin on the same rows until the drain budget runs out.
    for (const row of batch.skipped) attempted.add(dirtyRefKey(row));
    if (taken.length < DIRTY_BATCH_ROWS) break;
    if (Date.now() - startedAt >= budgetMs) break;
  }
  return written;
}

/** One dirty(structure) batch: reprocess by id, clear on success, report failure. */
async function drainDirtyBatch(
  ctx: RoundContext,
  rows: readonly DirtyRow[],
): Promise<{ written: number; failed: DirtyRow[]; skipped: DirtyRow[] }> {
  const byChain = new Map<number, DirtyRow[]>();
  for (const row of rows) {
    const list = byChain.get(row.chainId) ?? [];
    list.push(row);
    byChain.set(row.chainId, list);
  }
  let written = 0;
  const failed: DirtyRow[] = [];
  const skipped: DirtyRow[] = [];
  for (const [chainId, group] of byChain) {
    // An unready chain cannot answer the by-id read: leave its rows due for the
    // next round instead of failing them toward the retry cap.
    if (ctx.notReady.has(chainId)) {
      skipped.push(...group);
      continue;
    }
    let verses: VerseRow[];
    let settledAt: string;
    try {
      // The settle stamp is taken before the Graph read: an invalidation enqueued
      // while that read is in flight is newer and must survive the clear.
      settledAt = await readDatabaseNowPrecise(ctx.deps.pool);
      verses = (
        await ctx.deps.reader.fetchVersesByIds(
          chainId,
          group.map((row) => row.verseId),
          ctx.deps.signal,
        )
      ).verses;
    } catch (error) {
      if (ctx.deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      const message = errorMessage(error);
      ctx.log.error({ chainId, error: message }, 'dirty(structure) re-read failed');
      await ctx.deps.dirty.markDirtyFailed(group, message);
      failed.push(...group);
      continue;
    }
    const sorted = [...verses].sort(byVerseId);
    const outcomes = new Map(
      (await processVerses(ctx, chainId, sorted)).map((outcome) => [
        outcome.verseId.toString(),
        outcome,
      ]),
    );
    // One statement per settlement class instead of one per row: the store
    // batches the VALUES list, and the drain budget pays for every trip.
    const settled: DirtyRow[] = [];
    const failedByMessage = new Map<string, DirtyRow[]>();
    const pushFailed = (message: string, row: DirtyRow): void => {
      const existing = failedByMessage.get(message);
      if (existing === undefined) failedByMessage.set(message, [row]);
      else existing.push(row);
    };
    for (const row of group) {
      const outcome = outcomes.get(row.verseId.toString());
      if (outcome === undefined) {
        pushFailed('verse missing from subgraph', row);
        continue;
      }
      if (outcome.error === null) {
        settled.push(row);
        written += 1;
      } else {
        ctx.log.error(
          { chainId, verseId: row.verseId.toString(), error: outcome.error },
          'dirty(structure) reprocess failed',
        );
        pushFailed(outcome.error, row);
      }
    }
    if (settled.length > 0) await ctx.deps.dirty.clearDirty(settled, settledAt);
    for (const [message, rows] of failedByMessage) {
      await ctx.deps.dirty.markDirtyFailed(rows, message);
      failed.push(...rows);
    }
  }
  return { written, failed, skipped };
}

async function scanChain(
  ctx: RoundContext,
  chainId: number,
): Promise<{ scanned: number; written: number }> {
  const watermark = await ctx.deps.watermark.readWatermark(chainId);
  // Walk rows after "bookmark − 10 minutes". The round-start cursor
  // is the time window with an empty id component: the reader filters
  // `lastActivityAt_gte $since`, so resuming from the watermark's verse id
  // would exclude every verse at or before that id — including the bookmark
  // verse's own next change, the lane's core change-detection case. Inside a
  // walk the reader itself advances the (lastActivityAt, id) cursor page by
  // page. The watermark advances after EACH fully written page: after backfill
  // seeds it at 0, one round can walk a million rows, so buffering the whole
  // walk would write nothing until the end and lose all progress on a crash.
  // Writes are idempotent, so a crash replays at most the current page.
  const since =
    watermark === null || watermark.lastActivityTs <= STRUCTURE_LOOKBACK_SECONDS
      ? 0n
      : watermark.lastActivityTs - STRUCTURE_LOOKBACK_SECONDS;

  const batchSize = ctx.deps.batchSize ?? STRUCTURE_BATCH_ROWS;
  let scanned = 0;
  let written = 0;
  const walk = ctx.deps.reader.fetchChangedVerses(chainId, since, '', undefined, ctx.deps.signal);
  for await (const page of walk) {
    ctx.deps.signal?.throwIfAborted();
    if (page.verses.length === 0) continue;
    // Verse-id order inside the page keeps the lock order consistent; the
    // page itself is already in (lastActivityAt, id) order, so its last row is
    // the safe watermark target.
    const sorted = [...page.verses].sort(byVerseId);
    const failures: VerseOutcome[] = [];
    for (const chunk of chunked(sorted, batchSize)) {
      // A page must be whole before its watermark moves: cut short here, the
      // next round replays the page (writes are idempotent).
      ctx.deps.signal?.throwIfAborted();
      const outcomes = await processVerses(ctx, chainId, chunk);
      for (const outcome of outcomes) {
        if (outcome.error === null) written += 1;
        else failures.push(outcome);
      }
    }
    for (const failure of failures) {
      ctx.log.error(
        { chainId, verseId: failure.verseId.toString(), error: failure.error },
        'verse write failed; queued for dirty(structure) retry',
      );
      await ctx.deps.dirty.enqueueDirty(chainId, failure.verseId, 'structure');
    }
    const last = page.verses[page.verses.length - 1]!;
    await ctx.deps.watermark.advanceWatermark(chainId, last.lastActivityAt, last.verseId);
    await ctx.deps.watermark.advanceScanned(chainId, last.lastActivityAt, page.headBlock);
    scanned += page.verses.length;
  }
  return { scanned, written };
}

/**
 * One structure-lane round: readiness self-check, threshold sync,
 * dirty(structure) drain, then the per-chain change scan. A chain whose indexer
 * is not ready is skipped for the whole round — no threshold sync, no
 * dirty(structure) re-read, no scan — while the other chains proceed, and the
 * skipped chains come back in `notReady` so the worker keeps them on the lane
 * as its last error until a ready round. A chain with no data this round is
 * indistinguishable from one with no changes, which is the lane's normal state;
 * `omni_as_of` keeps the skipped chain's stored watermark, so the staleness is
 * published rather than hidden.
 */
export async function runStructureLane(deps: StructureLaneDeps): Promise<StructureLaneResult> {
  const log = deps.logger ?? defaultLogger;
  const chains = deps.chains ?? deps.config.chains;
  deps.signal?.throwIfAborted();
  const notReady: NotReadyChain[] = [];
  for (const chainId of chains) {
    deps.signal?.throwIfAborted();
    const endpoint = deps.config.subgraphUrls[chainId];
    const reason =
      endpoint === undefined
        ? 'no subgraph endpoint configured'
        : await probeIndexerReadiness(
            endpoint,
            deps.config.graphRequestTimeoutMs,
            deps.signal,
          );
    if (reason !== null) {
      log.error(
        { chainId, indexerNotReady: true, reason },
        'indexer not ready: structure lane skips this chain this round',
      );
      notReady.push({ chainId, reason });
    }
  }
  deps.signal?.throwIfAborted();

  const ctx: RoundContext = {
    deps,
    log,
    chains,
    thresholds: new Map(),
    syncTs: new Map(),
    notReady: new Set(notReady.map((chain) => chain.chainId)),
    raiseAssetOf: createRaiseAssetResolver(deps.config.treasuryWhitelist),
    pacer: createSharedWritePacer(deps.writeRate ?? deps.config.writeRate),
  };
  const syncRows = await query<{ chain_id: number; last_activity_ts: string }>(
    deps.pool,
    'SELECT chain_id, last_activity_ts FROM sync_state',
    [],
  );
  for (const row of syncRows.rows) ctx.syncTs.set(row.chain_id, BigInt(row.last_activity_ts));

  if (deps.applyThresholdChanges !== false) {
    // A failed threshold read aborts the round before any write: the worker
    // records the lane error and the next round retries. Per-combo batch
    // failures are handled inside syncThresholds and do not block drain/scan.
    await syncThresholds(ctx);
  }
  let written = await drainDirty(ctx);
  let scanned = 0;
  for (const chainId of chains) {
    if (ctx.notReady.has(chainId)) continue;
    try {
      const result = await scanChain(ctx, chainId);
      scanned += result.scanned;
      written += result.written;
    } catch (error) {
      if (ctx.deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      // Each fully written page advances the watermark; a failed page leaves
      // the bookmark there, so the next round resumes from that page.
      log.error(
        { chainId, error: errorMessage(error) },
        'structure scan failed for chain; watermark kept at the last written page',
      );
    }
  }
  return notReady.length > 0 ? { scanned, written, notReady } : { scanned, written };
}
