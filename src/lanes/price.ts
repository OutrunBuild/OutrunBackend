// Price lane: the 10-minute writer of the two per-chain market columns
// (local_market_value_uasset, chain_market_cap_uasset on verse_metrics) and the
// verse total (market_cap_uasset, one row in verse_totals).
// Candidate set per round: verses with a VerseHourData bucket in the current
// or last complete hour (hour-start aligned) ∪ dirty(price) — swaps never
// trigger per-event. The same bucket read is the write source for
// `verse_volume_hour`: the rollup lane sums the local table instead of
// re-reading 25h every hour, and the daily reconcile repairs the local window.
// The bucket rows are value-guarded, so a replay rewrites nothing and only
// real changes bill the shared pacer.
// The write unit is the batch: one UPDATE writes every landed chain row of up
// to PRICE_WRITE_BATCH_VERSES verses, then one upsert writes their verse_totals
// rows. A failed batch falls back to per-verse writes so one bad row does not
// park its neighbours. Single-writer discipline keeps this lane off every
// column it does not own.
// Null propagation: a chain whose price/supply/stage cannot be
// resolved contributes nothing; the published total is the readable chains'
// sum — a partial sum, not a whole-verse null. Every read failure here is
// treated as transient (subgraph indexing lag, one chain's Graph outage, a
// worker restart, a pool not yet initialized), so a verse with NO readable
// chain this round skips both writes and keeps every stored column (and
// updated_at): a stored sum survives the outage, and only a verse that has
// never been computed stays NULL.
// Money-path numerics are bigint in memory and strings across SQL.
import { type Pool } from 'pg';
import type { Logger } from 'pino';

import type { Config } from '../config.ts';
import { chunked as chunkedBy } from '../chunk.ts';
import { canRetryPerRow, queryWithRetry as query, readDatabaseNowPrecise } from '../db.ts';
import { createSharedWritePacer, type Pacer } from '../pacing.ts';
import { dirtyRefKey, type DirtyRow, type DirtyStore } from '../ingest/dirty.ts';
import { GRAPH_PAGE_MAX, executeRaw } from '../ingest/graph.ts';
import {
  BUCKET_BATCH_ROWS,
  HOUR_BUCKET_RETENTION_SECONDS,
  advanceHourBucketThrough,
  buildBucketUpsert,
  createHourBucketReader,
  readHourBucketThrough,
  type BucketWrite,
  type HourBucket,
} from '../ingest/hour-buckets.ts';
import { logger as defaultLogger } from '../logger.ts';
import { errorMessageOf } from '../redact.ts';
import {
  chainMarketCap,
  marketValueUasset,
  storedLeverageDebt,
  sumMarketCap,
  type ChainContributionRow,
  type ChainStage,
  type FundraisingLegs,
  type MemecoinTokenOrder,
} from '../metrics/derive.ts';
import { raiseAssetAddress } from '../metrics/treasury-assets.ts';

/** Candidate window span from the current hour start (current + last complete hour). */
export const PRICE_WINDOW_SECONDS = 3600n;

const PRICE_BATCH_ROWS = 500;
/**
 * Verses per batched write statement. 100 keeps the statement well inside the
 * 5 s statement timeout while amortizing the per-statement commit and round
 * trip, which dominate the lane's write cost at one statement per verse.
 */
const PRICE_WRITE_BATCH_VERSES = 100;
/** Hours of the 25h history one round ingests during a bootstrap/downtime fill. */
const GAP_FILL_HOURS = 6n;
const HOUR_SECONDS = 3600n;
/**
 * Rows per dirty take. A batch size, not the round's work cap: the round is
 * bounded by the write rate, so the lane keeps taking batches until the queue
 * drains or its drain budget is spent.
 */
const DIRTY_BATCH_ROWS = 500;

// The memecoin is an OutrunERC20Init token whose decimals() is fixed at 18
// (Memeverse src/common/token/OutrunERC20Init.sol, not overridden by Memecoin).
// The uAsset side is NOT hardcoded: a 6-decimal whitelist entry would make a
// hardcoded 18 produce a 1e12-wrong market cap silently, so its decimals are
// read from config/chains.json.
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
   * VerseHourData buckets at/after `since` on the chain (keyset-paged on id,
   * The Graph row cap respected). The same rows are the candidate source and
   * the local `verse_volume_hour` write. `signal` is the caller's shutdown: the
   * request in flight is cancelled and the read rejects with the abort itself.
   */
  fetchHourBuckets(
    chainId: number,
    since: bigint,
    signal?: AbortSignal,
    until?: bigint,
  ): Promise<HourBucket[]>;
  /** Main pools by verse id on the chain (`Pool.verseId` is main-pool-only). */
  fetchMainPools(
    chainId: number,
    verseIds: readonly bigint[],
    signal?: AbortSignal,
  ): Promise<Map<string, PricePool>>;
};

const MAIN_POOLS_QUERY = `query MainPools($ids: [BigInt!]!, $first: Int!) {
  pools(
    where: { verseId_in: $ids }
    first: $first
    orderBy: id
    orderDirection: asc
  ) { verseId currency0 currency1 lastSqrtPriceX96 }
}`;

type PoolPayload = {
  verseId: string;
  currency0: string;
  currency1: string;
  lastSqrtPriceX96: string | null;
};

type PriceGraphBody = {
  data?: { pools?: PoolPayload[] };
  errors?: { message: string }[];
};

async function execute(
  config: Config,
  chainId: number,
  query: string,
  variables: Record<string, unknown>,
  signal?: AbortSignal,
): Promise<PriceGraphBody['data']> {
  const data = await executeRaw(config, chainId, query, variables, undefined, signal);
  return data as PriceGraphBody['data'];
}

export function createPriceGraphReader(config: Config): PriceGraphReader {
  const buckets = createHourBucketReader(config);
  return {
    fetchHourBuckets: buckets.fetchHourBuckets,

    async fetchMainPools(chainId, verseIds, signal) {
      const out = new Map<string, PricePool>();
      for (const chunk of chunkedBy(verseIds, GRAPH_PAGE_MAX)) {
        const data = await execute(
          config,
          chainId,
          MAIN_POOLS_QUERY,
          {
            ids: chunk.map((id) => id.toString()),
            first: chunk.length,
          },
          signal,
        );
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
  /** Rows per second cap; defaults to config.writeRate. */
  writeRate?: number;
  /** Verses per batched write statement; defaults to 100. */
  writeBatchSize?: number;
  /** Write pacer override (tests); defaults to the process-wide shared limiter. */
  pacer?: Pacer;
  /** Override the 500-verse DB read batch (tests). */
  batchSize?: number;
  /**
   * False for the /recompute path: a verse-scoped lane must not ingest the
   * hour window or advance the shared cursor. Defaults to true.
   */
  ingestHourBuckets?: boolean;
  /**
   * Wall-clock budget for draining dirty(price) this round (the worker passes
   * half the lane period). Absent or 0 keeps the single-batch behaviour for
   * callers that are not the timed lane (the /recompute request path).
   */
  drainBudgetMs?: number;
  /**
   * The worker's shutdown signal. Once it aborts the round leaves at its next
   * loop boundary, before writing anything more; absent for callers that are
   * not the timed lane (the /recompute request path).
   */
  signal?: AbortSignal;
};

/**
 * Candidate verses processed and written across this round's batches, plus the
 * verses kept at their stored value because no chain was readable at all
 * (`staleKept` — the stored columns are kept untouched; the write site states
 * the rule). A verse can be counted once per batch it appears in; the worker
 * only logs these counters.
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
  /** Borrowed principal behind the leveraged leg; NULL means the value is unknown
   *  and is resolved by storedLeverageDebt. */
  leverage_debt: string | null;
  preorder_raised: string;
  local_supply: string | null;
  landed_chain_ids: number[];
};

function errorMessage(error: unknown): string {
  return errorMessageOf(error);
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
 * The uAsset's configured decimal scale. `raise_asset` is normally the
 * whitelist symbol; an address-shaped value is resolved through the same
 * whitelist instead of treating the row as unpriceable. Missing entry = unknown
 * scale (never a silent 18).
 */
function uAssetDecimals(
  whitelist: Config['treasuryWhitelist'],
  chainId: number,
  raiseAsset: string,
): number | null {
  const entries = whitelist[chainId] ?? [];
  const bySymbol = entries.find((asset) => asset.symbol === raiseAsset);
  if (bySymbol !== undefined) return bySymbol.decimals;
  if (!/^0x[0-9a-fA-F]{40}$/.test(raiseAsset)) return null;
  const address = raiseAsset.toLowerCase();
  return entries.find((asset) => asset.address.toLowerCase() === address)?.decimals ?? null;
}

type VerseWriteRow = { chainId: number; localValue: string | null; chainCap: string | null };

type VerseWrite = {
  verseId: bigint;
  /** Verse-level identity needed to create a missing totals row. */
  raiseAsset: string | null;
  marketCap: string;
  rows: VerseWriteRow[];
  /** Landed chains this round could not read (they contribute nothing). */
  unreadableChains: number[];
  /** Chains whose contribution was computable; 0 = nothing to publish. */
  readableChains: number;
  /**
   * True when at least one unreadable chain failed for a reason that can heal:
   * an indexer lag, a failed pool read, or a supply read that has not landed.
   * A one-shot dirty row is settled by an actual write, or by a deterministic
   * conclusion (poison price, whitelist gap); a transient failure must keep it
   * for a retry.
   */
  transient: boolean;
};

/**
 * Per-chain contributions and the verse-level total live in different rows:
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
 * The same two writes for a batch of verses: every verse's chain rows become
 * tuples of one UPDATE, and every verse with a raise asset becomes a row of one
 * verse_totals upsert. One statement per table per batch replaces one per
 * verse, which is where the commit and round-trip cost is paid.
 */
function buildBatchUpdate(writes: readonly VerseWrite[]): {
  sql: string;
  params: unknown[];
  totals: { sql: string; params: unknown[] } | null;
} {
  const params: unknown[] = [];
  const tuples: string[] = [];
  const totalsParams: unknown[] = [];
  const totalsTuples: string[] = [];
  for (const write of writes) {
    for (const row of write.rows) {
      params.push(write.verseId.toString(), row.chainId, row.localValue, row.chainCap);
      const first = params.length - 3;
      tuples.push(
        `($${first}::numeric, $${first + 1}::int, $${first + 2}::numeric, $${first + 3}::numeric)`,
      );
    }
    if (write.raiseAsset !== null) {
      totalsParams.push(write.verseId.toString(), write.raiseAsset, write.marketCap);
      const first = totalsParams.length - 2;
      totalsTuples.push(`($${first}::numeric, $${first + 1}, $${first + 2}::numeric, now())`);
    }
  }
  return {
    sql: `
      UPDATE verse_metrics m
      SET local_market_value_uasset = v.local_value,
          chain_market_cap_uasset = v.chain_cap,
          updated_at = now()
      FROM (VALUES ${tuples.join(', ')}) AS v(verse_id, chain_id, local_value, chain_cap)
      WHERE m.verse_id = v.verse_id AND m.chain_id = v.chain_id`,
    params,
    totals:
      totalsTuples.length === 0
        ? null
        : {
            sql: `
              INSERT INTO verse_totals (verse_id, raise_asset, market_cap_uasset, updated_at)
              VALUES ${totalsTuples.join(', ')}
              ON CONFLICT (verse_id) DO UPDATE
              SET market_cap_uasset = EXCLUDED.market_cap_uasset,
                  updated_at = now()`,
            params: totalsParams,
          },
  };
}

/**
 * Recompute one verse from its stored rows plus the round's pool reads. The
 * landed set is the UNION of the verse rows' landed_chain_ids — later
 * landings carry the fresher list. A chain in that union without a row, or
 * whose pool/supply/stage read failed, contributes nothing: a missing chain
 * never nulls the whole value; the published value is the readable chains'
 * sum. `raise_asset` is stored as the whitelist symbol; `uAssetOf` resolves it
 * back to the chain's uAsset address for the pool token-order comparison.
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
  let readableChains = 0;
  let transient = false;
  for (const chainId of [...landed].sort((a, b) => a - b)) {
    const row = byChain.get(chainId);
    if (row === undefined) {
      // Landed chain without a row: indexer lag or a repair in flight.
      unreadableChains.push(chainId);
      transient = true;
      continue;
    }
    const legs: FundraisingLegs = {
      normal: BigInt(row.genesis_raised),
      leverage: BigInt(row.leverage_interest),
      leverageDebt: storedLeverageDebt(
        row.leverage_debt === null ? null : BigInt(row.leverage_debt),
        BigInt(row.leverage_interest),
      ),
      preorder: BigInt(row.preorder_raised),
    };
    const stage = parseStage(row.stage);
    let localValue: bigint | null = null;
    if (stage === 'locked' || stage === 'unlocked') {
      const configured = configuredChains.includes(chainId);
      const pool = configured
        ? poolsByChain.get(chainId)?.get(verseId.toString())
        : undefined;
      const assetAddress =
        row.raise_asset === null ? null : uAssetOf(chainId, row.raise_asset);
      const uAssetDecimals =
        row.raise_asset === null ? null : uAssetDecimalsOf(chainId, row.raise_asset);
      const order = pool === undefined || assetAddress === null
        ? null
        : memecoinOrderOf(pool, assetAddress);
      // Classify the missing value: only a deterministic conclusion may settle
      // a one-shot dirty nudge; a read that can heal must keep it for a retry.
      let chainTransient = false;
      if (!configured) {
        // A chain this worker is not configured for can never be priced: a
        // deployment conclusion, not a transient read.
      } else if (pool === undefined) {
        // A failed pool read and a pool the indexer has not published yet are
        // indistinguishable here; both can heal on a later round.
        chainTransient = true;
      } else if (pool.sqrtPriceX96 === null) {
        chainTransient = true; // no swap yet
      } else if (pool.sqrtPriceX96 === 0n) {
        chainTransient = false; // poison price, a conclusion
      } else if (assetAddress === null || uAssetDecimals === null || order === null) {
        chainTransient = false; // whitelist / pool-side config, a conclusion
      } else if (row.local_supply === null) {
        chainTransient = true; // the supply read has not landed yet
      }
      transient = transient || chainTransient;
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
      // unknown stage: no contribution conclusion may be drawn
      unreadableChains.push(chainId);
      transient = true;
      writeRows.push({ chainId, localValue: null, chainCap: null });
      continue;
    }
    const chainCap = chainMarketCap(stage, legs, localValue);
    // locked/unlocked: price or supply missing; genesis: leveraged principal still unknown
    if (chainCap === null) {
      unreadableChains.push(chainId);
      // An unknown genesis/refund principal is re-read by the structure lane;
      // a deterministic locked-chain gap already left `transient` untouched.
      if (stage === 'genesis' || stage === 'refund') transient = true;
    } else readableChains += 1;
    contributions.push({ stage, legs, valueOrNull: localValue });
    writeRows.push({
      chainId,
      localValue: localValue === null ? null : localValue.toString(),
      chainCap: chainCap === null ? null : chainCap.toString(),
    });
  }
  const marketCap = sumMarketCap(contributions);
  return {
    verseId,
    raiseAsset: rows.find((row) => row.raise_asset !== null)?.raise_asset ?? null,
    marketCap: marketCap.toString(),
    rows: writeRows,
    unreadableChains,
    readableChains,
    transient,
  };
}

/**
 * One candidate batch: batch-load the verse rows and the main pools the
 * candidates need, then write batches of `writeBatchSize` verses in ascending
 * verse_id order (deterministic statement content and fallback order; a
 * multi-row UPDATE may still lock rows in a different order, so a deadlock is
 * retried once and aborts the round if it recurs). A failed batch falls back to
 * per-verse writes so the failure is attributed to the row that caused it; the
 * caller settles the batch's dirty rows from the returned outcomes.
 */
async function runPriceBatch(
  deps: PriceLaneDeps,
  pacer: Pacer,
  log: Logger,
  verseIds: readonly bigint[],
): Promise<{ written: number; staleKept: number; outcomes: Map<string, string | null> }> {
  // Batch-load every candidate verse's rows (all landed chains at once).
  const rowsByVerse = new Map<string, VerseChainRow[]>();
  for (const chunk of chunkedBy(verseIds, deps.batchSize ?? PRICE_BATCH_ROWS)) {
    const result = await query<VerseChainRow>(
      deps.pool,
      `SELECT m.verse_id::text AS verse_id, m.chain_id, m.stage,
              t.raise_asset AS raise_asset,
              m.genesis_raised::text AS genesis_raised, m.leverage_interest::text AS leverage_interest,
              m.leverage_debt::text AS leverage_debt,
              m.preorder_raised::text AS preorder_raised, m.local_supply::text AS local_supply,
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
      poolsByChain.set(chainId, await deps.reader.fetchMainPools(chainId, sorted, deps.signal));
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      // A failed pool read prices those chains as missing this round — a
      // legitimate null for the unreadable main-pool price, not a lane failure.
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
  const writeBatchSize = deps.writeBatchSize ?? PRICE_WRITE_BATCH_VERSES;
  let pendingWrites: VerseWrite[] = [];

  const writeGroup = async (writes: readonly VerseWrite[]): Promise<void> => {
    const single = writes.length === 1 ? writes[0] : null;
    const { sql, params, totals } =
      single === null ? buildBatchUpdate(writes) : buildVerseUpdate(single);
    const metrics = await query(deps.pool, sql, params);
    const verseTotal = totals === null ? null : await query(deps.pool, totals.sql, totals.params);
    // The shared pacer bills row versions, not verses (the totals row
    // counts too): every chain row the UPDATE touched plus the verse-level
    // upsert. The limiter reserves the bill in bounded slices, so a concurrent
    // lane's small write is not queued behind the whole batch.
    const billed = (metrics.rowCount ?? 0) + (verseTotal?.rowCount ?? 0);
    await pacer.pace(billed, deps.signal);
    written += writes.length;
    for (const write of writes) outcomes.set(write.verseId.toString(), null);
  };

  const flushWrites = async (): Promise<void> => {
    if (pendingWrites.length === 0) return;
    const group = pendingWrites;
    pendingWrites = [];
    try {
      await writeGroup(group);
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      // Only a row-scoped data/integrity error is worth one-row retries; any
      // other failure (connection, timeout, unknown) aborts the round.
      if (!canRetryPerRow(error)) throw error;
      const message = errorMessage(error);
      if (group.length === 1) {
        outcomes.set(group[0].verseId.toString(), message);
        log.error(
          { verseId: group[0].verseId.toString(), error: message },
          'price lane verse write failed',
        );
        return;
      }
      // A bad row must not park its whole batch: retry one verse at a time so
      // the failure is attributed to the row that caused it.
      log.warn(
        { verses: group.length, error: message },
        'price lane batched write failed; retrying verse by verse',
      );
      for (const write of group) {
        try {
          await writeGroup([write]);
        } catch (inner) {
          if (deps.signal?.aborted) throw inner;
          if (!canRetryPerRow(inner)) throw inner;
          const innerMessage = errorMessage(inner);
          outcomes.set(write.verseId.toString(), innerMessage);
          log.error(
            { verseId: write.verseId.toString(), error: innerMessage },
            'price lane verse write failed',
          );
        }
      }
    }
  };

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
    let pendingFlush = false;
    try {
      deps.signal?.throwIfAborted();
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
      if (write.readableChains === 0) {
        // A verse with NO readable chain this round has no aggregate to
        // publish — skip the write and keep every column (and updated_at)
        // exactly as stored. A stored value survives the outage;
        // a first-read verse enters the ranking on its first readable round.
        // Writing the 0n empty sum would pass a locked verse off as a refund
        // verse at 0.
        log.warn(
          { verseId: verseIdStr, chainId: write.unreadableChains[0] ?? null },
          'price lane found no readable chain; keeping the stored market cap',
        );
        staleKept += 1;
        // A dirty row is a one-shot recompute request: a deterministic
        // unpriced conclusion may settle it, but a transient failure must keep
        // it for the next tick (the attempt cap bounds a genuinely poison row).
        outcomes.set(
          verseIdStr,
          write.transient ? 'no readable chain this round (transient)' : null,
        );
        continue;
      }
      // Settle the outcome before the flush: a failed batch overwrites it with
      // the per-verse error, and the later success path must not erase that.
      outcomes.set(verseIdStr, null);
      if (write.rows.length > 0) {
        pendingWrites.push(write);
        pendingFlush = pendingWrites.length >= writeBatchSize;
      }
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      const message = errorMessage(error);
      outcomes.set(verseIdStr, message);
      log.error({ verseId: verseIdStr, error: message }, 'price lane verse write failed');
    }
    // A flush failure belongs to the whole batch, not to the verse that
    // triggered it: keep it outside the per-verse catch so it aborts the round
    // before any outcome can settle a dirty row whose write did not happen.
    if (pendingFlush) await flushWrites();
  }
  await flushWrites();

  return { written, staleKept, outcomes };
}

/**
 * One price-lane round: the current + last complete hour's activity buckets
 * per chain plus dirty(price), processed in batches. The round is bounded by
 * the write rate, not by a fixed row count: with a drain budget the lane keeps
 * taking dirty batches until the queue drains (a short batch) or the budget is
 * spent. Without one (the /recompute request path) it takes exactly one batch.
 *
 * Each batch settles its dirty rows from that batch's outcomes before the next
 * take: takeDirty is a plain SELECT (it does not claim rows), so an unsettled
 * row would be handed out again.
 */
export async function runPriceLane(deps: PriceLaneDeps): Promise<PriceLaneResult> {
  const log = deps.logger ?? defaultLogger;
  deps.signal?.throwIfAborted();
  const pacer = deps.pacer ?? createSharedWritePacer(deps.writeRate ?? deps.config.writeRate);

  // The current + last complete hour is the per-round candidate source (swaps
  // never trigger per-event). The hour-start alignment matters: a timestamp
  // window (`now - 1h`) would drop the previous bucket the moment a new hour
  // starts, leaving a swap from the previous hour unpriced. The same read is
  // the local `verse_volume_hour` write for the rollup lane. A persisted
  // cursor fills the older 25h history once after a start/downtime in bounded
  // chunks; the steady state reads only the window.
  const nowSec = BigInt(Math.floor(Date.now() / 1000));
  const hourStart = (nowSec / HOUR_SECONDS) * HOUR_SECONDS;
  const lastCompletedHour = hourStart - HOUR_SECONDS;
  const windowSince = hourStart - PRICE_WINDOW_SECONDS;
  const windowCandidates = new Map<string, bigint>();

  const upsertBuckets = async (buckets: readonly HourBucket[]): Promise<void> => {
    const writes: BucketWrite[] = buckets.map((bucket) => ({
      verseId: bucket.verseId.toString(),
      chainId: bucket.chainId,
      hourStart: bucket.hourStart.toString(),
      volume: bucket.volumeUAsset.toString(),
    }));
    for (const batch of chunkedBy(writes, BUCKET_BATCH_ROWS)) {
      deps.signal?.throwIfAborted();
      if (batch.length === 0) continue;
      const { sql, params } = buildBucketUpsert(batch);
      const result = await query(deps.pool, sql, params);
      // Value-guarded upsert: only real changes bill the shared pacer.
      const changed = result.rowCount ?? 0;
      if (changed > 0) await pacer.pace(changed, deps.signal);
    }
  };

  for (const chainId of deps.config.chains) {
    deps.signal?.throwIfAborted();
    // The request path (recompute) must not read or write the shared bucket
    // window, nor move its cursor; this gates the whole per-chain section.
    if (deps.ingestHourBuckets === false) continue;
    // Older history: only when the cursor has not reached the last completed
    // hour (a fresh database or a worker outage). Bounded to GAP_FILL_HOURS per
    // round so one bootstrap cannot pin the lane for the whole 25h window.
    try {
      const through = await readHourBucketThrough(deps.pool, chainId);
      const earliest = hourStart - HOUR_BUCKET_RETENTION_SECONDS;
      const resumed = through === null ? earliest : through + HOUR_SECONDS;
      // A cursor older than the retention (a long outage) resumes from the
      // oldest retained hour, not from months of history the rollup prunes.
      const from = resumed > earliest ? resumed : earliest;
      if (from <= lastCompletedHour) {
        const chunkEnd =
          from + (GAP_FILL_HOURS - 1n) * HOUR_SECONDS < lastCompletedHour
            ? from + (GAP_FILL_HOURS - 1n) * HOUR_SECONDS
            : lastCompletedHour;
        const gap = await deps.reader.fetchHourBuckets(
          chainId,
          from,
          deps.signal,
          chunkEnd + HOUR_SECONDS,
        );
        await upsertBuckets(gap);
        // Advance only after the rows commit; a failed fill retries the same
        // range next round.
        await advanceHourBucketThrough(deps.pool, chainId, chunkEnd);
      }
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      log.error(
        { chainId, error: errorMessage(error) },
        'price lane hour-bucket history fill failed; the cursor stays at the previous hour',
      );
    }

    let buckets: HourBucket[];
    try {
      buckets = await deps.reader.fetchHourBuckets(chainId, windowSince, deps.signal);
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      log.error(
        { chainId, error: errorMessage(error) },
        'price lane hour-bucket read failed; chain contributes no candidates this round',
      );
      continue;
    }
    for (const bucket of buckets) {
      windowCandidates.set(bucket.verseId.toString(), bucket.verseId);
    }
    try {
      await upsertBuckets(buckets);
    } catch (error) {
      if (deps.signal?.aborted) throw error;
      // A row-scoped error leaves the other buckets and this round's pricing
      // intact; anything else (connection, timeout, unknown) aborts the round.
      if (!canRetryPerRow(error)) throw error;
      // The price write can still proceed from the read rows; the missing
      // bucket rows are retried next round and the reconcile repairs them.
      log.error(
        { chainId, error: errorMessage(error) },
        'price lane hour-bucket write failed; chain volume rows stay stale this round',
      );
    }
  }

  const budgetMs = deps.drainBudgetMs ?? 0;
  const startedAt = Date.now();
  // Rows this round already attempted. A failed row's backoff can elapse
  // before the drain ends, and re-taking it would spend a second attempt on
  // the same evidence, so the filter leaves such rows for the next round.
  // Fresh mid-round enqueues are never delayed — they were never attempted.
  const attempted = new Set<string>();
  let scanned = 0;
  let written = 0;
  let staleKept = 0;
  let firstBatch = true;
  for (;;) {
    deps.signal?.throwIfAborted();
    const taken = await deps.dirty.takeDirty('price', DIRTY_BATCH_ROWS);
    const dirtyRows = taken.filter((row) => !attempted.has(dirtyRefKey(row)));
    // The batch's reads start after this DB-clock stamp; a row invalidated
    // while they are in flight gets a newer stamp and survives the clear.
    const settledAt = dirtyRows.length > 0 ? await readDatabaseNowPrecise(deps.pool) : null;
    const candidates = new Map<string, bigint>();
    if (firstBatch) {
      for (const [key, verseId] of windowCandidates) candidates.set(key, verseId);
      firstBatch = false;
    }
    for (const row of dirtyRows) candidates.set(row.verseId.toString(), row.verseId);

    const verseIds = [...candidates.values()].sort(byBigint);
    if (verseIds.length > 0) {
      const batch = await runPriceBatch(deps, pacer, log, verseIds);
      scanned += verseIds.length;
      written += batch.written;
      staleKept += batch.staleKept;
      // One statement per settlement class instead of one per row: the store
      // batches the VALUES list, and the drain budget pays for every trip.
      const settled: DirtyRow[] = [];
      const failed = new Map<string, DirtyRow[]>();
      for (const row of dirtyRows) {
        const outcome = batch.outcomes.get(row.verseId.toString());
        if (outcome !== undefined && outcome !== null) {
          const group = failed.get(outcome);
          if (group === undefined) failed.set(outcome, [row]);
          else group.push(row);
        } else {
          settled.push(row);
        }
      }
      if (settled.length > 0) await deps.dirty.clearDirty(settled, settledAt ?? undefined);
      for (const [message, group] of failed) {
        for (const row of group) attempted.add(dirtyRefKey(row));
        await deps.dirty.markDirtyFailed(group, message);
      }
    }

    // A short batch means the queue is drained; the budget keeps one round
    // from running into the next tick.
    if (dirtyRows.length < DIRTY_BATCH_ROWS) break;
    if (Date.now() - startedAt >= budgetMs) break;
  }
  return { scanned, written, staleKept };
}
