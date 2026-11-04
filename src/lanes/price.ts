// Price lane: the 10-minute writer of the three market-value columns
// (local_market_value_uasset, chain_market_cap_uasset, market_cap_uasset).
// Candidate set per round (spec §8.2): verses with a VerseHourData bucket in
// the rolling 1-hour window ∪ dirty(price) — swaps never trigger per-event.
// The write unit is the verse: ONE statement updates every landed-chain row
// (the verse-level market_cap_uasset is identical on each; the 2–3× row write
// amplification is accepted design), and single-writer discipline (spec §8.3)
// keeps this lane off every column it does not own. Null propagation follows
// spec §3.3: any landed chain whose price/supply/stage cannot be resolved, or
// that has no verse_metrics row yet, nulls the verse sum — never a partial
// sum. One owner rule sits on top: every read failure here is transient
// (subgraph indexing lag, one chain's Graph outage, a worker restart, a pool
// not yet initialized), so a verse that already holds a complete stored sum
// keeps it untouched for the round instead of dropping out of the ranking.
// The stored value is a complete sum from an earlier round; keeping it is
// strictly better than replacing it with null, and never writing a partial
// sum (or refreshing some chains while keeping others) keeps the row internally
// consistent — the per-chain contributions still add up to the verse total.
// Only a verse that has never been computed writes null.
// Money-path numerics are bigint in memory and strings across SQL.
import { DatabaseError, type Pool, type QueryResult, type QueryResultRow } from 'pg';
import type { Logger } from 'pino';

import type { Config } from '../config.ts';
import { createSharedWritePacer } from '../pacing.ts';
import type { DirtyStore } from '../ingest/dirty.ts';
import { GraphError } from '../ingest/graph.ts';
import { logger as defaultLogger } from '../logger.ts';
import { errorMessageOf, isAbortError } from '../redact.ts';
import {
  chainMarketCap,
  marketValueUasset,
  sumMarketCap,
  type ChainContributionRow,
  type ChainStage,
  type FundraisingLegs,
  type MemecoinTokenOrder,
} from '../metrics/derive.ts';
import { raiseAssetAddress } from '../metrics/treasury-assets.ts';

/** Spec §8.2: rolling activity window that defines the candidate set. */
export const PRICE_WINDOW_SECONDS = 3600n;

/** Spec §8.2/§8.3: paged Graph reads and batched writes stay under these sizes. */
export const PRICE_GRAPH_PAGE_MAX = 1000;
const PRICE_BATCH_ROWS = 500;
const DIRTY_TAKE_LIMIT = 500;

// The memecoin is an OutrunERC20Init token whose decimals() is fixed at 18
// (Memeverse src/common/token/OutrunERC20Init.sol, not overridden by Memecoin).
// The uAsset side is NOT hardcoded: a 6-decimal whitelist entry would make a
// hardcoded 18 produce a 1e12-wrong market cap silently, so its decimals are
// read from config/chains.json (spec §3.2).
const MEMECOIN_DECIMALS = 18;

// ---------------------------------------------------------------------------
// Graph reader: the two price-lane documents (hand-written GraphQL over fetch)
// ---------------------------------------------------------------------------

/** One main pool as the lane needs it: token sides + last swap price. */
export type PricePool = {
  verseId: bigint;
  currency0: string;
  currency1: string;
  /** Null until the pool reports a price (initialized from startPriceX96). */
  sqrtPriceX96: bigint | null;
};

export type PriceGraphReader = {
  /**
   * Distinct verse ids with a VerseHourData bucket at/after `since` on the
   * chain (keyset-paged on id, The Graph row cap respected).
   */
  fetchActiveVerseIds(chainId: number, since: bigint): Promise<bigint[]>;
  /** Main pools by verse id on the chain (`Pool.verseId` is main-pool-only). */
  fetchMainPools(chainId: number, verseIds: readonly bigint[]): Promise<Map<string, PricePool>>;
};

const ACTIVE_HOURS_QUERY = `query ActiveHours($since: BigInt!, $afterId: ID!, $first: Int!) {
  verseHourDatas(
    where: { hourStart_gte: $since, id_gt: $afterId }
    first: $first
    orderBy: id
    orderDirection: asc
  ) { id verseId }
}`;

const MAIN_POOLS_QUERY = `query MainPools($ids: [BigInt!]!, $first: Int!) {
  pools(
    where: { verseId_in: $ids }
    first: $first
    orderBy: id
    orderDirection: asc
  ) { verseId currency0 currency1 lastSqrtPriceX96 }
}`;

type HourPayload = { id: string; verseId: string };

type PoolPayload = {
  verseId: string;
  currency0: string;
  currency1: string;
  lastSqrtPriceX96: string | null;
};

type PriceGraphBody = {
  data?: { verseHourDatas?: HourPayload[]; pools?: PoolPayload[] };
  errors?: { message: string }[];
};

async function execute(
  config: Config,
  chainId: number,
  query: string,
  variables: Record<string, unknown>,
): Promise<PriceGraphBody['data']> {
  const endpoint = config.subgraphUrls[chainId];
  if (endpoint === undefined) {
    throw new GraphError(`no subgraph endpoint configured for chain ${chainId}`, chainId);
  }
  let response: Response;
  try {
    response = await fetch(endpoint, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ query, variables }),
      signal: AbortSignal.timeout(config.graphRequestTimeoutMs),
    });
  } catch (cause) {
    throw new GraphError(
      `subgraph request to chain ${chainId} failed: ${errorMessageOf(cause)}`,
      chainId,
    );
  }
  let body: PriceGraphBody;
  try {
    body = (await response.json()) as PriceGraphBody;
  } catch (cause) {
    if (isAbortError(cause)) {
      throw new GraphError(
        `subgraph for chain ${chainId} timed out after ${config.graphRequestTimeoutMs}ms (HTTP ${response.status})`,
        chainId,
      );
    }
    throw new GraphError(
      `subgraph for chain ${chainId} returned non-JSON (HTTP ${response.status})`,
      chainId,
    );
  }
  if (!response.ok) {
    throw new GraphError(`subgraph for chain ${chainId} answered HTTP ${response.status}`, chainId);
  }
  if (body.errors !== undefined && body.errors.length > 0) {
    throw new GraphError(
      `subgraph query errors on chain ${chainId}: ${body.errors.map((e) => e.message).join('; ')}`,
      chainId,
    );
  }
  return body.data;
}

function* chunkedBy<T>(items: readonly T[], size: number): Generator<T[]> {
  for (let offset = 0; offset < items.length; offset += size) {
    yield items.slice(offset, offset + size);
  }
}

export function createPriceGraphReader(config: Config): PriceGraphReader {
  return {
    async fetchActiveVerseIds(chainId, since) {
      const seen = new Set<string>();
      let afterId = '';
      while (true) {
        const data = await execute(config, chainId, ACTIVE_HOURS_QUERY, {
          since: since.toString(),
          afterId,
          first: PRICE_GRAPH_PAGE_MAX,
        });
        const page = data?.verseHourDatas ?? [];
        if (page.length === 0) return [...seen].map((id) => BigInt(id));
        for (const row of page) seen.add(row.verseId);
        if (page.length < PRICE_GRAPH_PAGE_MAX) return [...seen].map((id) => BigInt(id));
        // Ids are unique and ordered asc, so a full page's last row must move
        // the cursor strictly forward — a port that repeats a page would loop.
        const cursor = page[page.length - 1]!.id;
        if (cursor <= afterId) {
          throw new GraphError(
            `subgraph for chain ${chainId} returned an hour page that does not advance the keyset cursor`,
            chainId,
          );
        }
        afterId = cursor;
      }
    },

    async fetchMainPools(chainId, verseIds) {
      const out = new Map<string, PricePool>();
      for (const chunk of chunkedBy(verseIds, PRICE_GRAPH_PAGE_MAX)) {
        const data = await execute(config, chainId, MAIN_POOLS_QUERY, {
          ids: chunk.map((id) => id.toString()),
          first: chunk.length,
        });
        for (const pool of data?.pools ?? []) {
          out.set(pool.verseId, {
            verseId: BigInt(pool.verseId),
            currency0: pool.currency0,
            currency1: pool.currency1,
            sqrtPriceX96: pool.lastSqrtPriceX96 === null ? null : BigInt(pool.lastSqrtPriceX96),
          });
        }
      }
      return out;
    },
  };
}

// ---------------------------------------------------------------------------
// Lane
// ---------------------------------------------------------------------------

export type PriceLaneDeps = {
  pool: Pool;
  config: Config;
  reader: PriceGraphReader;
  dirty: DirtyStore;
  logger?: Logger;
  /** Rows per second cap (spec §8.2); defaults to config.writeRate. */
  writeRate?: number;
  /** Override the 500-verse DB read batch (tests). */
  batchSize?: number;
};

/**
 * Verses examined / written, plus the verses whose stored complete sum was
 * kept because a landed chain could not be read this round (`staleKept`).
 */
export type PriceLaneResult = { scanned: number; written: number; staleKept: number };

type VerseChainRow = {
  verse_id: string;
  chain_id: number;
  stage: string;
  /** Verse-level identity from verse_totals; null if that row is missing. */
  raise_asset: string | null;
  genesis_raised: string;
  leverage_interest: string;
  preorder_raised: string;
  local_supply: string | null;
  market_cap_uasset: string | null;
  landed_chain_ids: number[];
};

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

function byBigint(a: bigint, b: bigint): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

function parseStage(stage: string): ChainStage | null {
  return stage === 'genesis' || stage === 'locked' || stage === 'unlocked' || stage === 'refund'
    ? stage
    : null;
}

/**
 * Which side of the pool the memecoin occupies: the uAsset is the other side,
 * so exactly one currency must equal the raise asset. Neither (or a corrupt
 * both) means the token order is unresolvable -> the chain prices as missing.
 */
function memecoinOrderOf(pool: PricePool, raiseAsset: string): MemecoinTokenOrder | null {
  const c0 = pool.currency0.toLowerCase();
  const c1 = pool.currency1.toLowerCase();
  const asset = raiseAsset.toLowerCase();
  if (c0 === asset && c1 !== asset) return 'currency1';
  if (c1 === asset && c0 !== asset) return 'currency0';
  return null;
}

/**
 * The uAsset's configured decimal scale. `raise_asset` is stored as the
 * whitelist symbol, so this is the same config entry the address resolver uses.
 * Missing entry = unknown scale (never a silent 18).
 */
function uAssetDecimals(
  whitelist: Config['treasuryWhitelist'],
  chainId: number,
  raiseAsset: string,
): number | null {
  const entry = whitelist[chainId]?.find((asset) => asset.symbol === raiseAsset);
  return entry === undefined ? null : entry.decimals;
}

type VerseWriteRow = { chainId: number; localValue: string | null; chainCap: string | null };

type VerseWrite = {
  verseId: bigint;
  /** Verse-level identity needed to create a missing totals row. */
  raiseAsset: string | null;
  marketCap: string | null;
  rows: VerseWriteRow[];
  /** Landed chains this round could not read (why `marketCap` came out null). */
  unreadableChains: number[];
};

/**
 * Per-chain contributions and the verse-level total are different rows now:
 * local_market_value_uasset / chain_market_cap_uasset stay on verse_metrics,
 * while market_cap_uasset is one row in verse_totals. No verse-level value is
 * fanned out to N chain rows.
 */
function buildVerseUpdate(write: VerseWrite): {
  sql: string;
  params: unknown[];
  totals: { sql: string; params: unknown[] } | null;
} {
  const params: unknown[] = [write.verseId.toString()];
  const tuples = write.rows.map((row) => {
    params.push(row.chainId, row.localValue, row.chainCap);
    const first = params.length - 2; // 1-based placeholder of this tuple's chain_id
    return `($${first}::int, $${first + 1}::numeric, $${first + 2}::numeric)`;
  });
  const totals =
    write.raiseAsset === null
      ? null
      : {
          sql: `
            INSERT INTO verse_totals (verse_id, raise_asset, market_cap_uasset, updated_at)
            VALUES ($1::numeric, $2, $3::numeric, now())
            ON CONFLICT (verse_id) DO UPDATE
            SET market_cap_uasset = EXCLUDED.market_cap_uasset,
                updated_at = now()`,
          params: [write.verseId.toString(), write.raiseAsset, write.marketCap],
        };
  return {
    sql: `
      UPDATE verse_metrics m
      SET local_market_value_uasset = v.local_value,
          chain_market_cap_uasset = v.chain_cap,
          updated_at = now()
      FROM (VALUES ${tuples.join(', ')}) AS v(chain_id, local_value, chain_cap)
      WHERE m.verse_id = $1::numeric AND m.chain_id = v.chain_id`,
    params,
    totals,
  };
}

/**
 * Recompute one verse from its stored rows plus the round's pool reads. The
 * landed set is the UNION of the verse rows' landed_chain_ids — later
 * landings carry the fresher list — so a chain in that union without a row is
 * a missing input that nulls the sum (spec §3.3: 某条落地链还没进排名表).
 * `raise_asset` is stored as the whitelist symbol; `uAssetOf` resolves it back
 * to the chain's uAsset address for the pool token-order comparison.
 */
function computeVerse(
  verseId: bigint,
  rows: readonly VerseChainRow[],
  poolsByChain: ReadonlyMap<number, ReadonlyMap<string, PricePool>>,
  configuredChains: readonly number[],
  uAssetOf: (chainId: number, raiseAsset: string) => string | null,
  uAssetDecimalsOf: (chainId: number, raiseAsset: string) => number | null,
): VerseWrite {
  const landed = new Set<number>();
  for (const row of rows) {
    for (const chain of row.landed_chain_ids) landed.add(chain);
  }
  const byChain = new Map(rows.map((row) => [row.chain_id, row]));

  const contributions: ChainContributionRow[] = [];
  const writeRows: VerseWriteRow[] = [];
  const unreadableChains: number[] = [];
  let unresolvable = false;
  for (const chainId of [...landed].sort((a, b) => a - b)) {
    const row = byChain.get(chainId);
    if (row === undefined) {
      unresolvable = true; // landed chain without a row: no conclusion, no partial sum
      unreadableChains.push(chainId);
      continue;
    }
    const legs: FundraisingLegs = {
      normal: BigInt(row.genesis_raised),
      leverage: BigInt(row.leverage_interest),
      preorder: BigInt(row.preorder_raised),
    };
    const stage = parseStage(row.stage);
    let localValue: bigint | null = null;
    if (stage === 'locked' || stage === 'unlocked') {
      const pool = configuredChains.includes(chainId)
        ? poolsByChain.get(chainId)?.get(verseId.toString())
        : undefined;
      const assetAddress =
        row.raise_asset === null ? null : uAssetOf(chainId, row.raise_asset);
      const uAssetDecimals =
        row.raise_asset === null ? null : uAssetDecimalsOf(chainId, row.raise_asset);
      const order = pool === undefined || assetAddress === null
        ? null
        : memecoinOrderOf(pool, assetAddress);
      if (
        pool !== undefined &&
        order !== null &&
        // A zero sqrt price is a poison row, not a price: the reciprocal
        // branch divides by sqrtPriceX96² and would throw every round.
        pool.sqrtPriceX96 !== null &&
        pool.sqrtPriceX96 > 0n &&
        row.local_supply !== null &&
        // An asset missing from the whitelist has no decimal scale; assuming
        // 18 would silently mis-scale the value by 10^(18-decimals).
        uAssetDecimals !== null
      ) {
        localValue = marketValueUasset(BigInt(row.local_supply), pool.sqrtPriceX96, order, {
          uAssetDecimals,
          memecoinDecimals: MEMECOIN_DECIMALS,
        });
      }
    }
    if (stage === null) {
      unresolvable = true; // unknown stage: no contribution conclusion may be drawn
      unreadableChains.push(chainId);
      writeRows.push({ chainId, localValue: null, chainCap: null });
      continue;
    }
    const chainCap = chainMarketCap(stage, legs, localValue);
    if (chainCap === null) unreadableChains.push(chainId); // locked/unlocked: price or supply missing
    contributions.push({ stage, legs, valueOrNull: localValue });
    writeRows.push({
      chainId,
      localValue: localValue === null ? null : localValue.toString(),
      chainCap: chainCap === null ? null : chainCap.toString(),
    });
  }
  const marketCap = unresolvable ? null : sumMarketCap(contributions);
  return {
    verseId,
    raiseAsset: rows.find((row) => row.raise_asset !== null)?.raise_asset ?? null,
    marketCap: marketCap === null ? null : marketCap.toString(),
    rows: writeRows,
    unreadableChains,
  };
}

/**
 * One price-lane round: take dirty(price) first, then the rolling 1-hour
 * activity buckets per chain (union of verse ids), batch-load the verse rows
 * and the main pools the candidates need, then write verse by verse in
 * verse_id order (consistent lock order). Per-verse failures are isolated;
 * scanned dirty rows clear on success and report failure otherwise.
 */
export async function runPriceLane(deps: PriceLaneDeps): Promise<PriceLaneResult> {
  const log = deps.logger ?? defaultLogger;
  const pacer = createSharedWritePacer(deps.writeRate ?? deps.config.writeRate);

  const dirtyRows = await deps.dirty.takeDirty('price', DIRTY_TAKE_LIMIT);
  const since = BigInt(Math.floor(Date.now() / 1000)) - PRICE_WINDOW_SECONDS;

  const candidates = new Map<string, bigint>();
  for (const row of dirtyRows) candidates.set(row.verseId.toString(), row.verseId);
  for (const chainId of deps.config.chains) {
    try {
      const active = await deps.reader.fetchActiveVerseIds(chainId, since);
      for (const verseId of active) candidates.set(verseId.toString(), verseId);
    } catch (error) {
      log.error(
        { chainId, error: errorMessage(error) },
        'price lane rolling-window query failed; chain contributes no candidates this round',
      );
    }
  }
  const verseIds = [...candidates.values()].sort(byBigint);
  if (verseIds.length === 0) return { scanned: 0, written: 0, staleKept: 0 };

  // Batch-load every candidate verse's rows (all landed chains at once).
  const rowsByVerse = new Map<string, VerseChainRow[]>();
  for (const chunk of chunkedBy(verseIds, deps.batchSize ?? PRICE_BATCH_ROWS)) {
    const result = await query<VerseChainRow>(
      deps.pool,
      `SELECT m.verse_id::text AS verse_id, m.chain_id, m.stage,
              t.raise_asset AS raise_asset,
              m.genesis_raised::text AS genesis_raised, m.leverage_interest::text AS leverage_interest,
              m.preorder_raised::text AS preorder_raised, m.local_supply::text AS local_supply,
              t.market_cap_uasset::text AS market_cap_uasset,
              COALESCE(t.landed_chain_ids, '{}'::int[]) AS landed_chain_ids
       FROM verse_metrics m
       LEFT JOIN verse_totals t ON t.verse_id = m.verse_id
       WHERE m.verse_id = ANY($1::numeric[])`,
      [chunk.map((verseId) => verseId.toString())],
    );
    for (const row of result.rows) {
      const list = rowsByVerse.get(row.verse_id) ?? [];
      list.push(row);
      rowsByVerse.set(row.verse_id, list);
    }
  }

  // Pool reads: one batched query per chain that hosts a locked/unlocked
  // candidate row. Genesis/refund chains have no pool to read.
  const poolNeeds = new Map<number, bigint[]>();
  for (const [verseIdStr, rows] of rowsByVerse) {
    for (const row of rows) {
      if (row.stage !== 'locked' && row.stage !== 'unlocked') continue;
      if (!deps.config.chains.includes(row.chain_id)) continue;
      const list = poolNeeds.get(row.chain_id) ?? [];
      list.push(BigInt(verseIdStr));
      poolNeeds.set(row.chain_id, list);
    }
  }
  const poolsByChain = new Map<number, ReadonlyMap<string, PricePool>>();
  for (const [chainId, verseIdsNeedingPools] of poolNeeds) {
    try {
      // Sorted ids keep the batched document deterministic regardless of the
      // database's row order.
      const sorted = [...verseIdsNeedingPools].sort(byBigint);
      poolsByChain.set(chainId, await deps.reader.fetchMainPools(chainId, sorted));
    } catch (error) {
      // A failed pool read prices those chains as missing this round — a
      // legitimate null (spec §3.3: 主池价读不到), not a lane failure.
      log.warn(
        { chainId, error: errorMessage(error) },
        'price lane pool read failed; affected verses price as missing this round',
      );
      poolsByChain.set(chainId, new Map());
    }
  }

  let written = 0;
  let staleKept = 0;
  const outcomes = new Map<string, string | null>();
  for (const verseId of verseIds) {
    const verseIdStr = verseId.toString();
    const rows = rowsByVerse.get(verseIdStr) ?? [];
    if (rows.length === 0) {
      // No rows yet (structure lane has not processed the verse): the
      // recompute is vacuously done and the structure lane's own write will
      // enqueue a fresh dirty(price).
      outcomes.set(verseIdStr, null);
      continue;
    }
    try {
      // Rows are written as one verse-level value, so any non-null row carries
      // the last complete sum this verse holds.
      const storedMarketCap =
        rows.find((row) => row.market_cap_uasset !== null)?.market_cap_uasset ?? null;
      const write = computeVerse(
        verseId,
        rows,
        poolsByChain,
        deps.config.chains,
        (chainId, raiseAsset) =>
          raiseAssetAddress(deps.config.treasuryWhitelist, chainId, raiseAsset),
        (chainId, raiseAsset) =>
          uAssetDecimals(deps.config.treasuryWhitelist, chainId, raiseAsset),
      );
      if (write.marketCap === null && storedMarketCap !== null) {
        // A null recompute means at least one landed chain was unreadable this
        // round (pool/supply/stage read or missing row) — transient causes
        // only. The stored value is a complete sum from an earlier round, so
        // keep every column (and updated_at) exactly as stored: replacing it
        // with null would drop the verse from the ranking and back for a full
        // round, and writing only the readable chains would leave the row's
        // per-chain contributions disagreeing with its verse total. Never a
        // partial sum.
        log.warn(
          { verseId: verseIdStr, chainId: write.unreadableChains[0] ?? null },
          'price lane could not read a landed chain; keeping the stored market cap',
        );
        staleKept += 1;
        outcomes.set(verseIdStr, null);
        continue;
      }
      if (write.rows.length > 0) {
        const { sql, params, totals } = buildVerseUpdate(write);
        await query(deps.pool, sql, params);
        if (totals !== null) await query(deps.pool, totals.sql, totals.params);
        await pacer.pace(write.rows.length);
        written += 1;
      }
      outcomes.set(verseIdStr, null);
    } catch (error) {
      const message = errorMessage(error);
      outcomes.set(verseIdStr, message);
      log.error({ verseId: verseIdStr, error: message }, 'price lane verse write failed');
    }
  }

  for (const row of dirtyRows) {
    const outcome = outcomes.get(row.verseId.toString());
    if (outcome !== undefined && outcome !== null) {
      await deps.dirty.markDirtyFailed([row], outcome);
    } else {
      await deps.dirty.clearDirty([row]);
    }
  }
  return { scanned: verseIds.length, written, staleKept };
}
