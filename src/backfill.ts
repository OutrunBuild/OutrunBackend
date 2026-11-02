// Backfill CLI (spec §8.1 backfill row, §8.3, §15): the historical load that
// makes the first build, or a rebuilt database, hold every verse the indexer
// knows. It walks one chain's verses by (lastActivityAt, verseId) from the
// shared sync_state checkpoint, so a killed run resumes instead of restarting;
// rows are upserted with an `updated_at` version guard, so an old backfill
// snapshot can never overwrite a row a live lane wrote later. Identity and
// structural columns are filled exactly once per verse, dirty(price) is queued
// for the price lane, and treasury balances are read here too — without them
// "sort by treasury" cannot work on historical data (spec §15: one-off cost,
// governance chain only, paced by --rate).
import { pathToFileURL } from 'node:url';

import { DatabaseError, Pool, type QueryResult, type QueryResultRow } from 'pg';
import type { Logger } from 'pino';

import type { Config } from './config.ts';
import type { DirtyStore } from './ingest/dirty.ts';
import type { GraphReader, VerseRow } from './ingest/graph.ts';
import type { WatermarkStore } from './ingest/watermark.ts';
import type { StructureLanePorts } from './lanes/structure.ts';
import {
  createTreasuryLane,
  type TreasuryBalanceReader,
  type TreasuryGovernorReader,
} from './lanes/treasury.ts';
import { logger } from './logger.ts';
import { progressOf, sizeOf, type FundraisingLegs } from './metrics/derive.ts';
import {
  buildWhitelist,
  type TreasuryAsset,
  type TreasuryPriceSnapshot,
} from './metrics/treasury-assets.ts';
import { createRuntime } from './runtime.ts';

/** Spec §8.2: the checkpoint is a bookmark; re-reading "bookmark − 10 minutes" is idempotent. */
const LOOKBACK_SECONDS = 600n;
const SUPPLY_CHUNK_ROWS = 500;

export type BackfillDeps = {
  pool: Pool;
  config: Config;
  structure: {
    reader: GraphReader;
    watermark: WatermarkStore;
    dirty: DirtyStore;
    ports: StructureLanePorts;
  };
  treasury: {
    balances: TreasuryBalanceReader;
    governors: TreasuryGovernorReader;
    prices: () => TreasuryPriceSnapshot;
  };
  /** One chain per run; defaults to every configured chain. */
  chain?: number;
  /** Rows this run may process per chain; absent = walk to the end. */
  limit?: number;
  /** Rows per second (spec §13 backfill default --rate); defaults to config.writeRate. */
  rate?: number;
  /** Snapshot timestamp written as updated_at; tests pin it. */
  now?: () => Date;
  logger?: Logger;
};

export type ChainBackfillResult = {
  chainId: number;
  scanned: number;
  /** Rows inserted or refreshed (the version guard allowed this snapshot). */
  written: number;
  /** Rows protected because the stored row was newer than this snapshot. */
  skipped: number;
  treasurySynced: number;
  treasuryFailed: number;
  /** True when the chain's walk reached its end (backfill_done was set). */
  done: boolean;
};

export type BackfillResult = { chains: ChainBackfillResult[] };

export type BackfillArgs = { chain?: number; limit?: number; rate?: number };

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

/** Spreads writes over the run: `rowsPerSecond` rows per second. */
function createPacer(rowsPerSecond: number): { pace(rows: number): Promise<void> } {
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

function byVerseId(a: VerseRow, b: VerseRow): number {
  return a.verseId < b.verseId ? -1 : a.verseId > b.verseId ? 1 : 0;
}

function* chunked<T>(items: readonly T[], size: number): Generator<T[]> {
  for (let offset = 0; offset < items.length; offset += size) {
    yield items.slice(offset, offset + size);
  }
}

/**
 * Guarded upsert: the insert arm carries identity columns on first sight; the
 * update arm refreshes only the columns this loader owns and only when the
 * stored row is older than THIS snapshot. `updated_at` is the snapshot version,
 * not the wall clock, which is what makes the guard meaningful: every live lane
 * write uses now(), which is by construction at or after the read that produced
 * it, so an old backfill replay can never clobber it.
 */
const UPSERT_GUARDED_SQL = `
  INSERT INTO verse_metrics (
    verse_id, chain_id, stage, raise_asset, flash_genesis, landed_chain_ids, created_at,
    genesis_raised, leverage_interest, preorder_raised, local_holders, local_supply,
    size_uasset, progress_sort, ends_at, unlocks_at, updated_at)
  VALUES (
    $1::numeric, $2, $3, $4, $5, $6, to_timestamp($7::double precision),
    $8::numeric, $9::numeric, $10::numeric, $11, $12::numeric,
    $13::numeric, $14::numeric, to_timestamp($15::double precision),
    to_timestamp($16::double precision), $17::timestamptz)
  ON CONFLICT (verse_id, chain_id) DO UPDATE SET
    stage = EXCLUDED.stage,
    genesis_raised = EXCLUDED.genesis_raised,
    leverage_interest = EXCLUDED.leverage_interest,
    preorder_raised = EXCLUDED.preorder_raised,
    local_holders = EXCLUDED.local_holders,
    local_supply = COALESCE(EXCLUDED.local_supply, verse_metrics.local_supply),
    size_uasset = EXCLUDED.size_uasset,
    progress_sort = COALESCE(EXCLUDED.progress_sort, verse_metrics.progress_sort),
    ends_at = EXCLUDED.ends_at,
    unlocks_at = EXCLUDED.unlocks_at,
    updated_at = EXCLUDED.updated_at
  WHERE verse_metrics.updated_at < EXCLUDED.updated_at`;

/** Whitelist per chain for the treasury lane; built once per backfill run. */
function treasuryWhitelist(config: Config): Record<number, readonly TreasuryAsset[]> {
  const out: Record<number, readonly TreasuryAsset[]> = {};
  for (const chainId of config.chains) {
    out[chainId] = buildWhitelist(chainId, config.treasuryWhitelist[chainId] ?? []);
  }
  return out;
}

async function readSupplies(
  deps: BackfillDeps,
  log: Logger,
  chainId: number,
  verses: readonly VerseRow[],
): Promise<Map<string, bigint>> {
  const supplies = new Map<string, bigint>();
  if (verses.length === 0) return supplies;
  try {
    for (const chunk of chunked(verses, SUPPLY_CHUNK_ROWS)) {
      const read = await deps.structure.ports.readTotalSupplies(
        chainId,
        chunk.map((verse) => verse.verseId),
      );
      for (const [id, supply] of read) {
        if (supply !== null) supplies.set(id, supply);
      }
    }
  } catch (error) {
    // A failed supply read is not zero: local_supply stays null this run and
    // the structure lane/reconcile fills it later.
    log.warn(
      { chainId, error: errorMessage(error) },
      'backfill totalSupply read failed; local_supply stays null for these rows',
    );
  }
  return supplies;
}

async function backfillChain(
  deps: BackfillDeps,
  log: Logger,
  chainId: number,
  whitelist: Record<number, readonly TreasuryAsset[]>,
): Promise<ChainBackfillResult> {
  const pacer = createPacer(deps.rate ?? deps.config.writeRate);
  const treasuryLane = createTreasuryLane({
    pool: deps.pool,
    whitelist,
    balances: deps.treasury.balances,
    governors: deps.treasury.governors,
    prices: deps.treasury.prices,
    logger: log,
  });

  let thresholds = new Map<string, bigint | null>();
  try {
    thresholds = await deps.structure.ports.readThresholds(chainId);
  } catch (error) {
    log.warn(
      { chainId, error: errorMessage(error) },
      'backfill threshold read failed; progress_sort stays null this run',
    );
  }

  const watermark = await deps.structure.watermark.readWatermark(chainId);
  const since =
    watermark === null || watermark.lastActivityTs <= LOOKBACK_SECONDS
      ? 0n
      : watermark.lastActivityTs - LOOKBACK_SECONDS;
  const limit = deps.limit;

  let scanned = 0;
  let written = 0;
  let skipped = 0;
  let treasurySynced = 0;
  let treasuryFailed = 0;
  let truncated = false;

  const iterator = deps.structure.reader.fetchChangedVerses(chainId, since, '');
  while (true) {
    const next = await iterator.next();
    if (next.done === true) break;
    const page = next.value;
    if (page.verses.length === 0) continue;

    const sorted = [...page.verses].sort(byVerseId);
    const remaining = limit === undefined ? sorted.length : Math.max(0, limit - scanned);
    if (remaining === 0) {
      truncated = true;
      break;
    }
    const batch = sorted.slice(0, remaining);
    const supplies = await readSupplies(
      deps,
      log,
      chainId,
      batch.filter((verse) => verse.stage === 'locked'),
    );
    // Every row of a page shares one snapshot version: the moment the read
    // that produced it started. Live writes are at or after it by construction.
    const snapshotAt = deps.now?.() ?? new Date();
    const snapshotVersion = snapshotAt.toISOString();

    let lastProcessed: VerseRow | null = null;
    for (const verse of batch) {
      const legs: FundraisingLegs = {
        normal: verse.genesisRaised,
        leverage: verse.leverageInterest,
        preorder: verse.preorderRaised,
      };
      const threshold = thresholds.get(verse.uAsset.toLowerCase());
      const progress = progressOf(legs, threshold === undefined ? null : threshold);
      const supply = supplies.get(verse.verseId.toString());
      const landed = verse.omnichainIds.map((chain) => Number(chain));
      try {
        const result = await query(deps.pool, UPSERT_GUARDED_SQL, [
          verse.verseId.toString(),
          chainId,
          verse.stage,
          verse.uAsset.toLowerCase(),
          verse.flashGenesis,
          landed,
          verse.registeredAtTimestamp.toString(),
          verse.genesisRaised.toString(),
          verse.leverageInterest.toString(),
          verse.preorderRaised.toString(),
          verse.participantCount,
          supply === undefined ? null : supply.toString(),
          sizeOf(legs).toString(),
          progress === null ? null : progress.toFixed(6),
          verse.endTime.toString(),
          verse.unlockTime.toString(),
          snapshotVersion,
        ]);
        if ((result.rowCount ?? 0) > 0) written += 1;
        else skipped += 1;
      } catch (error) {
        log.error(
          { chainId, verseId: verse.verseId.toString(), error: errorMessage(error) },
          'backfill row write failed; aborting at the last committed checkpoint',
        );
        throw error;
      }

      // The price lane only looks at the last hour of buckets plus dirty
      // entries; without this nudge historical rows would never get a market cap.
      await deps.structure.dirty.enqueueDirty(chainId, verse.verseId, 'price');

      try {
        const treasury = await treasuryLane.syncBalances(verse.verseId);
        if (treasury.written) treasurySynced += 1;
        else treasuryFailed += 1;
      } catch (error) {
        treasuryFailed += 1;
        log.warn(
          { chainId, verseId: verse.verseId.toString(), error: errorMessage(error) },
          'backfill treasury sync failed for verse; balances will be retried by the lane',
        );
      }

      scanned += 1;
      lastProcessed = verse;
      await pacer.pace(1);
      if (limit !== undefined && scanned >= limit) break;
    }

    if (lastProcessed !== null) {
      // The checkpoint advances only past rows this run committed, so a crash
      // mid-page replays that page (idempotent) instead of skipping it.
      await deps.structure.watermark.advanceWatermark(
        chainId,
        lastProcessed.lastActivityAt,
        lastProcessed.verseId,
      );
      await deps.structure.watermark.advanceScanned(
        chainId,
        lastProcessed.lastActivityAt,
        page.headBlock,
      );
    }
    if (limit !== undefined && scanned >= limit) {
      truncated = true;
      break;
    }
  }

  const done = !truncated;
  if (done) {
    // The auto gate on the site (spec §11) reads this flag: only a finished
    // chain may claim its history is complete.
    await query(
      deps.pool,
      `INSERT INTO sync_state
         (chain_id, backfill_done, last_activity_ts, last_activity_verse,
          scanned_through_ts, scanned_through_block, updated_at)
       VALUES ($1, true, 0, NULL, 0, 0, now())
       ON CONFLICT (chain_id) DO UPDATE SET backfill_done = true, updated_at = now()`,
      [chainId],
    );
  }

  return {
    chainId,
    scanned,
    written,
    skipped,
    treasurySynced,
    treasuryFailed,
    done,
  };
}

export async function backfill(deps: BackfillDeps): Promise<BackfillResult> {
  const log = deps.logger ?? logger;
  const chains = deps.chain === undefined ? deps.config.chains : [deps.chain];
  const unknown = chains.filter((chainId) => !deps.config.chains.includes(chainId));
  if (unknown.length > 0) {
    throw new Error(`unknown chain ${unknown.join(', ')}: not in config/chains.json`);
  }
  const whitelist = treasuryWhitelist(deps.config);
  const results: ChainBackfillResult[] = [];
  for (const chainId of chains) {
    results.push(await backfillChain(deps, log, chainId, whitelist));
  }
  return { chains: results };
}

export function parseBackfillArgs(argv: readonly string[]): BackfillArgs {
  const out: BackfillArgs = {};
  for (const arg of argv) {
    const match = /^--(chain|limit|rate)=(.+)$/.exec(arg);
    if (match === null) throw new Error(`unknown argument ${arg}`);
    const name = match[1] as 'chain' | 'limit' | 'rate';
    const raw = match[2] ?? '';
    if (!/^[1-9][0-9]*$/.test(raw)) {
      throw new Error(`--${name} must be a positive integer, got ${raw}`);
    }
    const value = Number(raw);
    if (!Number.isSafeInteger(value)) throw new Error(`--${name} is too large: ${raw}`);
    out[name] = value;
  }
  return out;
}

async function main(): Promise<void> {
  const args = parseBackfillArgs(process.argv.slice(2));
  const runtime = createRuntime();
  try {
    const result = await backfill({
      pool: runtime.pool,
      config: runtime.config,
      structure: runtime.structure,
      treasury: runtime.treasury,
      ...args,
      logger,
    });
    logger.info(result, 'backfill run finished');
  } finally {
    await runtime.pool.end();
  }
}

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((error: unknown) => {
    logger.error({ error: errorMessage(error) }, 'backfill failed');
    process.exitCode = 1;
  });
}
