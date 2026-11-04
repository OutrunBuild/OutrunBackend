// Structure lane: the 5-minute writer of verse identity + structural metrics.
// Consumes the ingest layer (graph reader, watermark, dirty queue) and the
// derive layer (sizeOf / progressOf). Single-writer discipline (spec §8.3):
// this lane owns the identity columns (insert-if-missing; stage tracks the
// lifecycle), the structural metric columns, local_supply (one RPC read per
// locked transition) and the verse-level omni_* columns — sums over the
// verse's stored sibling-chain rows, never Graph sibling-chain queries.
// Money-path numerics are bigint in memory and strings across SQL; only
// progress_sort (numeric(18,6)) and integer counters pass through Number.
import { DatabaseError, type Pool, type QueryResult, type QueryResultRow } from 'pg';
import type { Logger } from 'pino';
import {
  createPublicClient,
  defineChain,
  erc20Abi,
  http,
  type Address,
  type PublicClient,
} from 'viem';

import type { Config } from '../config.ts';
import { createSharedWritePacer } from '../pacing.ts';
import type { DirtyStore, DirtyRow } from '../ingest/dirty.ts';
import type { GraphReader, VerseRow } from '../ingest/graph.ts';
import type { WatermarkStore } from '../ingest/watermark.ts';
import { logger as defaultLogger } from '../logger.ts';
import { errorMessageOf, isAbortError } from '../redact.ts';
import { progressOf, sizeOf, type FundraisingLegs } from '../metrics/derive.ts';
import {
  createRaiseAssetResolver,
  type RaiseAssetResolver,
} from '../metrics/treasury-assets.ts';

/** Spec §8.2: each round rescans "bookmark − 10 minutes". */
export const STRUCTURE_LOOKBACK_SECONDS = 600n;

/** Spec §8.3: batches of 200–1000 rows, sorted by verse_id for lock order. */
export const STRUCTURE_BATCH_ROWS = 500;

const DIRTY_TAKE_LIMIT = 500;
const CANONICAL_MULTICALL3 = '0xca11bde05977b3631167028862be2a173976ca11';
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
   * One-off `decimals()` sample for the chain's uAssets (spec §3.2's 18-decimal
   * assumption, checked once by backfill). Keyed by lowercase address; a null
   * value means that token's read failed (unknown, not a zero).
   */
  readUAssetDecimals(
    chainId: number,
    assets: readonly Address[],
  ): Promise<Map<string, number | null>>;
};

export type ViemStructurePortsOptions = {
  chains: ReadonlyArray<{ chainId: number; rpcUrl: string }>;
  /** MemeverseLauncher address per chain (verse -> memecoin, fund metadata). */
  launcher: Readonly<Record<number, Address>>;
  /** uAsset addresses to poll per chain — the 9 (chain, uAsset) combos. */
  uAssets: Readonly<Record<number, readonly Address[]>>;
};

/** Build the lane's RPC ports from viem public clients over per-chain HTTP RPC. */
export function createViemStructurePorts(options: ViemStructurePortsOptions): StructureLanePorts {
  const clients = new Map<number, PublicClient>();
  for (const { chainId, rpcUrl } of options.chains) {
    clients.set(
      chainId,
      createPublicClient({
        chain: defineChain({
          id: chainId,
          name: `outrun-${chainId}`,
          nativeCurrency: { name: 'Ether', symbol: 'ETH', decimals: 18 },
          rpcUrls: { default: { http: [rpcUrl] } },
          contracts: { multicall3: { address: CANONICAL_MULTICALL3 } },
        }),
        transport: http(rpcUrl),
      }),
    );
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
  reader: GraphReader;
  watermark: WatermarkStore;
  dirty: DirtyStore;
  ports: StructureLanePorts;
  logger?: Logger;
  /** Rows per second cap (spec §8.2); defaults to config.writeRate. */
  writeRate?: number;
  /** Override the 500-row processing batch (tests). */
  batchSize?: number;
};

export type StructureLaneResult = { scanned: number; written: number };

/** Minimal readiness probe: fails when the deployed indexer lacks the field. */
const READINESS_QUERY = `query IndexerReadiness {
  verses(first: 1, orderBy: lastActivityAt, orderDirection: desc) { lastActivityAt }
}`;

/**
 * The indexer readiness probe, exported so the worker's startup self-check
 * applies exactly the same rule as the lane (the lane re-checks at round start;
 * the worker uses this to refuse to write at all until the indexer is ready).
 */
export async function probeIndexerReadiness(
  endpoint: string,
  timeoutMs: number,
): Promise<string | null> {
  let response: Response;
  try {
    response = await fetch(endpoint, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ query: READINESS_QUERY }),
      signal: AbortSignal.timeout(timeoutMs),
    });
  } catch (cause) {
    return `probe request failed: ${errorMessage(cause)}`;
  }
  let body: { data?: { verses?: { lastActivityAt?: string }[] }; errors?: { message: string }[] };
  try {
    body = (await response.json()) as typeof body;
  } catch (cause) {
    if (isAbortError(cause)) {
      return `probe timed out after ${timeoutMs}ms (HTTP ${response.status})`;
    }
    return `probe returned non-JSON (HTTP ${response.status})`;
  }
  if (!response.ok) return `probe answered HTTP ${response.status}`;
  if (body.errors !== undefined && body.errors.length > 0) {
    return `indexer lacks lastActivityAt: ${body.errors.map((e) => e.message).join('; ')}`;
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

function* chunked<T>(items: readonly T[], size: number): Generator<T[]> {
  for (let offset = 0; offset < items.length; offset += size) {
    yield items.slice(offset, offset + size);
  }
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
  /** chainId -> (raise_asset symbol -> threshold | null-combo-failed) */
  thresholds: Map<number, Map<string, bigint | null>>;
  /** chainId -> last_activity_ts at round start (omni_as_of source). */
  syncTs: Map<number, bigint>;
  /** uAsset address -> `raise_asset` symbol (the stored column's domain). */
  raiseAssetOf: RaiseAssetResolver;
  pacer: { pace(rows: number): Promise<void> };
};

type VerseOutcome = { verseId: bigint; error: string | null };

// Local-row upsert. Insert arm carries the identity columns (first sight);
// update arm refreshes only what this lane owns — stage tracks the lifecycle,
// the other identity columns keep their first-seen values. progress and
// local_supply coalesce so a missing read never clobbers the last good value,
// which also makes replaying a row a no-op (idempotent restart mid tie group).
// Verse-level identity (raise_asset/flash_genesis/landed_chain_ids) and the
// verse-level size live in verse_totals and are written by UPSERT_TOTALS_SQL.
const UPSERT_VERSE_SQL = `
  INSERT INTO verse_metrics (
    verse_id, chain_id, stage, created_at,
    genesis_raised, leverage_interest, preorder_raised, local_holders, local_supply,
    progress_sort, ends_at, unlocks_at, updated_at)
  VALUES (
    $1::numeric, $2, $3, to_timestamp($4::double precision),
    $5::numeric, $6::numeric, $7::numeric, $8, $9::numeric,
    $10::numeric, to_timestamp($11::double precision), to_timestamp($12::double precision), now())
  ON CONFLICT (verse_id, chain_id) DO UPDATE SET
    stage = EXCLUDED.stage,
    genesis_raised = EXCLUDED.genesis_raised,
    leverage_interest = EXCLUDED.leverage_interest,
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
// genesis+leverage (the old per-chain column only held this chain's share).
const UPSERT_TOTALS_SQL = `
  INSERT INTO verse_totals (
    verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset, updated_at)
  VALUES ($1::numeric, $2, $3, $4::int[], $5::numeric, now())
  ON CONFLICT (verse_id) DO UPDATE SET
    landed_chain_ids = ARRAY(
      SELECT DISTINCT u FROM unnest(verse_totals.landed_chain_ids || EXCLUDED.landed_chain_ids) AS u
      ORDER BY u
    ),
    size_uasset = EXCLUDED.size_uasset,
    updated_at = now()`;

// Verse-level omni write: the readable-chain aggregates, always published
// (口径裁定 F-007 — never null, never a kept stale value). `complete` is the
// informational "every landed chain was readable" bit that drives the
// reconcile omni queue. omni_supply keeps its own independent completeness
// rule (see writeVerse): the COALESCE holds the last complete sum while any
// supply input is missing. Inserts from the existing totals row (created by
// UPSERT_TOTALS_SQL above), so it never fabricates identity values.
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

// Threshold-change batch path (spec §8.1: one of the 9 combos changed ->
// refresh progress for all rows of that (chain, asset)). The modulo form keeps
// the integer division exact in Postgres numeric and matches derive's
// truncation at 6 decimals: floor(g * 100 * 10^6 / t) / 10^6.
const PROGRESS_BATCH_SQL = `
  UPDATE verse_metrics m
  SET progress_sort = q.progress, updated_at = now()
  FROM (
    SELECT verse_id,
           CASE WHEN $3::numeric <= 0 THEN NULL
                ELSE trunc(
                  ((g * 100000000 - (g * 100000000) % $3::numeric) / $3::numeric) / 1000000, 6)
           END AS progress
    FROM (SELECT m.verse_id, GREATEST(m.genesis_raised, m.leverage_interest) AS g
          FROM verse_metrics m
          JOIN verse_totals t ON t.verse_id = m.verse_id
          WHERE m.chain_id = $1 AND t.raise_asset = $2) legs
  ) q
  WHERE m.verse_id = q.verse_id AND m.chain_id = $1`;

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
    preorder: verse.preorderRaised,
  };
  const size = sizeOf(legs);
  // `raise_asset` is the symbol domain (spec §6/§7); the Graph hands us an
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
  // overwritten next round — the live rung's landed-set semantics. The NULL
  // and keep-last arms below only guard stored supersets (pre-repair rows)
  // and missing holder counts. Chain ids are uint32 (Number is exact).
  const landed = new Set<number>([chainId]);
  const siblingByChain = new Map(siblingRows?.map((row) => [row.chain_id, row]) ?? []);
  for (const sibling of siblingRows ?? []) {
    landed.add(sibling.chain_id);
    for (const chain of sibling.landed_chain_ids) landed.add(chain);
  }
  const landedChains = [...landed].sort((a, b) => a - b);

  // `complete` = every landed chain was readable (row + holder count). Under
  // the 口径裁定 (F-007) it no longer gates the published value — the omni
  // aggregates below always sum the readable chains — it only tells the
  // reconcile omni queue to keep retrying until every chain is readable.
  const missing = landedChains.filter((chain) => {
    if (chain === chainId) return false; // this row is being written with verse.participantCount
    const sibling = siblingByChain.get(chain);
    return sibling === undefined || sibling.local_holders === null;
  });
  const complete = missing.length === 0;

  // Verse-level size = every landed chain's genesis+leverage. The old
  // verse_metrics.size_uasset only carried this chain's share; the site ranks
  // across chains, so totals holds the sum.
  let verseSize = size;
  for (const chain of landedChains) {
    if (chain === chainId) continue;
    const sibling = siblingByChain.get(chain);
    if (sibling !== undefined) {
      verseSize += BigInt(sibling.genesis_raised) + BigInt(sibling.leverage_interest);
    }
  }

  // omni_supply runs on its own completeness rule, independent of the holder
  // read below: supply is a post-lock quantity (the read happens at the locked
  // transition), so a genesis-stage verse has none by design and a missing
  // supply must not withhold omni_raised/omni_holders. The sum publishes only
  // when every landed chain's stored supply is known; a missing input keeps
  // the last complete sum (OMNI_WRITE_SQL's COALESCE), never a partial one.
  const supply = supplies.get(verse.verseId.toString());
  const ownSupply = supply ?? (prior?.local_supply != null ? BigInt(prior.local_supply) : null);
  let supplySum: bigint | null = ownSupply;
  if (supplySum !== null) {
    for (const chain of landedChains) {
      if (chain === chainId) continue;
      const sibling = siblingByChain.get(chain);
      if (sibling === undefined || sibling.local_supply === null) {
        supplySum = null;
        break;
      }
      supplySum += BigInt(sibling.local_supply);
    }
  }

  // 口径裁定 (F-007): the omni aggregates are always the sum over the
  // readable chains — a landed chain without a row or a holder count
  // contributes nothing; it never nulls the verse's totals and no stale
  // value is kept.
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
  await query(ctx.deps.pool, UPSERT_VERSE_SQL, [
    verseIdStr,
    chainId,
    verse.stage,
    verse.registeredAtTimestamp.toString(),
    verse.genesisRaised.toString(),
    verse.leverageInterest.toString(),
    verse.preorderRaised.toString(),
    verse.participantCount,
    supply === undefined ? null : supply.toString(),
    progress === null ? null : progress.toFixed(6),
    verse.endTime.toString(),
    verse.unlockTime.toString(),
  ]);
  // Identity + verse-level size: one row per verse, independent of chain count.
  await query(ctx.deps.pool, UPSERT_TOTALS_SQL, [
    verseIdStr,
    raiseAsset,
    verse.flashGenesis,
    landedChains,
    verseSize.toString(),
  ]);

  await query(ctx.deps.pool, OMNI_WRITE_SQL, [
    verseIdStr,
    verseSize.toString(),
    omniHolders,
    asOf === null ? null : asOf.toString(),
    supplySum === null ? null : supplySum.toString(),
    complete,
  ]);

  await ctx.deps.dirty.enqueueDirty(chainId, verse.verseId, 'price');
  // First sight also requests the treasury snapshot: treasury balances are
  // event-driven and otherwise only backfill/reconcile would ever read them,
  // so a verse registered after launch would keep an empty snapshot forever.
  // The treasury lane resolves the governor first, so an unsettled verse costs
  // one Graph lookup, not seven balance calls (spec §16).
  if (prior === undefined) {
    await ctx.deps.dirty.enqueueDirty(chainId, verse.verseId, 'treasury');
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

  // One supply multicall per chain per call: locked/unlocked rows plus retries
  // of rows whose supply never landed. A row first seen at `unlocked` (rebuild
  // or a worker outage spanning the lock transition) needs the read too, or it
  // stays null and drops out of the market-cap ranking.
  const needSupply = verses.filter((verse) => {
    if (verse.stage !== 'locked' && verse.stage !== 'unlocked') return false;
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

  for (const chainId of ctx.deps.config.chains) {
    let observedByAddress: Map<string, bigint | null>;
    try {
      observedByAddress = await ctx.deps.ports.readThresholds(chainId);
    } catch (error) {
      ctx.log.warn(
        { chainId, error: errorMessage(error) },
        'threshold multicall failed; threshold_state untouched, verse progress keeps old values',
      );
      ctx.thresholds.set(chainId, new Map());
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
      await query(
        pool,
        `INSERT INTO threshold_state (chain_id, u_asset, min_total_fund, observed_at)
         VALUES ($1, $2, $3::numeric, now())
         ON CONFLICT (chain_id, u_asset)
         DO UPDATE SET min_total_fund = EXCLUDED.min_total_fund, observed_at = now()`,
        [chainId, asset, value.toString()],
      );
      const batch = await query(pool, PROGRESS_BATCH_SQL, [chainId, asset, value.toString()]);
      if (batch.rowCount !== null && batch.rowCount > 0) await ctx.pacer.pace(batch.rowCount);
    }
  }
}

/** dirty(structure) drain: reprocess by id, clear on success, report failure. */
async function drainDirty(ctx: RoundContext): Promise<number> {
  const rows = await ctx.deps.dirty.takeDirty('structure', DIRTY_TAKE_LIMIT);
  if (rows.length === 0) return 0;
  const byChain = new Map<number, DirtyRow[]>();
  for (const row of rows) {
    const list = byChain.get(row.chainId) ?? [];
    list.push(row);
    byChain.set(row.chainId, list);
  }
  let written = 0;
  for (const [chainId, group] of byChain) {
    let verses: VerseRow[];
    try {
      verses = (
        await ctx.deps.reader.fetchVersesByIds(
          chainId,
          group.map((row) => row.verseId),
        )
      ).verses;
    } catch (error) {
      const message = errorMessage(error);
      ctx.log.error({ chainId, error: message }, 'dirty(structure) re-read failed');
      await ctx.deps.dirty.markDirtyFailed(group, message);
      continue;
    }
    const sorted = [...verses].sort(byVerseId);
    await ctx.pacer.pace(sorted.length);
    const outcomes = new Map(
      (await processVerses(ctx, chainId, sorted)).map((outcome) => [
        outcome.verseId.toString(),
        outcome,
      ]),
    );
    for (const row of group) {
      const outcome = outcomes.get(row.verseId.toString());
      if (outcome === undefined) {
        await ctx.deps.dirty.markDirtyFailed([row], 'verse missing from subgraph');
        continue;
      }
      if (outcome.error === null) {
        await ctx.deps.dirty.clearDirty([row]);
        written += 1;
      } else {
        ctx.log.error(
          { chainId, verseId: row.verseId.toString(), error: outcome.error },
          'dirty(structure) reprocess failed',
        );
        await ctx.deps.dirty.markDirtyFailed([row], outcome.error);
      }
    }
  }
  return written;
}

async function scanChain(
  ctx: RoundContext,
  chainId: number,
): Promise<{ scanned: number; written: number }> {
  const watermark = await ctx.deps.watermark.readWatermark(chainId);
  // Spec §8.2: walk rows after "bookmark − 10 minutes". The round-start cursor
  // is the time window with an empty id component: the reader filters
  // `lastActivityAt_gte $since`, so resuming from the watermark's verse id
  // would exclude every verse at or before that id — including the bookmark
  // verse's own next change, the lane's core change-detection case. Inside a
  // walk the reader itself advances the (lastActivityAt, id) cursor page by
  // page. The watermark advances after EACH fully written page: after backfill
  // seeds it at 0, one round can walk a million rows, and the old whole-walk
  // buffer wrote nothing until the end (and lost all progress on a crash).
  // Writes are idempotent, so a crash replays at most the current page.
  const since =
    watermark === null || watermark.lastActivityTs <= STRUCTURE_LOOKBACK_SECONDS
      ? 0n
      : watermark.lastActivityTs - STRUCTURE_LOOKBACK_SECONDS;

  const batchSize = ctx.deps.batchSize ?? STRUCTURE_BATCH_ROWS;
  let scanned = 0;
  let written = 0;
  for await (const page of ctx.deps.reader.fetchChangedVerses(chainId, since, '')) {
    if (page.verses.length === 0) continue;
    // Verse-id order inside the page keeps the lock order consistent; the
    // page itself is already in (lastActivityAt, id) order, so its last row is
    // the safe watermark target.
    const sorted = [...page.verses].sort(byVerseId);
    const failures: VerseOutcome[] = [];
    for (const chunk of chunked(sorted, batchSize)) {
      const outcomes = await processVerses(ctx, chainId, chunk);
      await ctx.pacer.pace(chunk.length);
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
 * dirty(structure) drain, then the per-chain change scan. When any chain's
 * indexer is not ready the round writes nothing at all — no rows, no
 * watermark, no threshold_state — and logs the reason for the health task.
 */
export async function runStructureLane(deps: StructureLaneDeps): Promise<StructureLaneResult> {
  const log = deps.logger ?? defaultLogger;
  for (const chainId of deps.config.chains) {
    const endpoint = deps.config.subgraphUrls[chainId];
    const reason =
      endpoint === undefined
        ? 'no subgraph endpoint configured'
        : await probeIndexerReadiness(endpoint, deps.config.graphRequestTimeoutMs);
    if (reason !== null) {
      log.error(
        { chainId, indexerNotReady: true, reason },
        'indexer not ready: structure lane wrote nothing this round',
      );
      return { scanned: 0, written: 0 };
    }
  }

  const ctx: RoundContext = {
    deps,
    log,
    thresholds: new Map(),
    syncTs: new Map(),
    raiseAssetOf: createRaiseAssetResolver(deps.config.treasuryWhitelist),
    pacer: createSharedWritePacer(deps.writeRate ?? deps.config.writeRate),
  };
  const syncRows = await query<{ chain_id: number; last_activity_ts: string }>(
    deps.pool,
    'SELECT chain_id, last_activity_ts FROM sync_state',
    [],
  );
  for (const row of syncRows.rows) ctx.syncTs.set(row.chain_id, BigInt(row.last_activity_ts));

  await syncThresholds(ctx);
  let written = await drainDirty(ctx);
  let scanned = 0;
  for (const chainId of deps.config.chains) {
    try {
      const result = await scanChain(ctx, chainId);
      scanned += result.scanned;
      written += result.written;
    } catch (error) {
      // The watermark only advances after a fully processed walk, so the next
      // round replays this chain from the same bookmark.
      log.error(
        { chainId, error: errorMessage(error) },
        'structure scan failed for chain; watermark not advanced',
      );
    }
  }
  return { scanned, written };
}
