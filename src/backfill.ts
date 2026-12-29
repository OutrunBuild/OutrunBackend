// Backfill CLI: the load that makes the first build, or a rebuilt database, hold
// every verse the indexer knows. It walks one chain's verses by (lastActivityAt, verseId) from its OWN
// resumable cursor in sync_state (`backfill_cursor`), deliberately decoupled
// from the structure lane's live bookmark: the worker starts before the
// backfill, so the live bookmark is already at head and reusing it would
// make this load scan ten minutes and still declare the chain complete.
// Rows are upserted with a `updated_at` version guard where the version is the
// DATABASE clock read BEFORE the page arrived (the same clock live lanes write
// with), so a page fetched before a live write can never overwrite it.
// Identity and structural columns are filled once per verse, dirty(price) is
// queued for the price lane, and treasury balances are read here too — without
// them "sort by treasury" cannot work on rows outside the live window (one-off cost,
// governance chain only, paced by --rate). A treasury failure queues a
// dirty(treasury) retry and keeps `backfill_done` closed; the worker's drain
// re-derives the flag (ingest/gate.ts) once the last retry clears.
import { pathToFileURL } from 'node:url';

import { Pool } from 'pg';
import type { Logger } from 'pino';
import type { Address } from 'viem';

import type { Config } from './config.ts';
import { chunked } from './chunk.ts';
import { queryWithRetry as query, readDatabaseNowPrecise } from './db.ts';
import { requeueDirtyBatch, type DirtyRef, type DirtyStore } from './ingest/dirty.ts';
import { countPendingTreasuryRetries, openBackfillGateIfReady } from './ingest/gate.ts';
import { GRAPH_PAGE_MAX, type GraphReader, type VerseRow } from './ingest/graph.ts';
import type { StructureLanePorts } from './lanes/structure.ts';
import {
  createTreasuryLane,
  type TreasuryBalanceReader,
  type TreasuryGovernorReader,
} from './lanes/treasury.ts';
import { logger } from './logger.ts';
import { errorMessageOf } from './redact.ts';
import { createSharedWritePacer } from './pacing.ts';
import { progressOf, type FundraisingLegs } from './metrics/derive.ts';
import {
  buildWhitelistByChain as treasuryWhitelist,
  createRaiseAssetResolver,
  type RaiseAssetResolver,
  type TreasuryAsset,
  type TreasuryPriceSnapshot,
} from './metrics/treasury-assets.ts';
import { createRuntime } from './runtime.ts';

const SUPPLY_CHUNK_ROWS = 500;

export type BackfillDeps = {
  pool: Pool;
  config: Config;
  structure: {
    reader: GraphReader;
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
  /**
   * Rows this run may process per chain; absent = walk to the end. The CLI
   * rejects values below one Graph page: a partially consumed page cannot move
   * the cursor, so a smaller limit would re-read the same rows forever.
   */
  limit?: number;
  /** Rows per second (backfill default --rate); defaults to config.writeRate. */
  rate?: number;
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
  /**
   * True when this chain's auto gate is open after the run: the walk reached its
   * end and no retryable dirty(treasury) row remains (exhausted rows are
   * terminal and do not pin it). The worker re-derives the same flag.
   */
  done: boolean;
};

export type BackfillResult = { chains: ChainBackfillResult[] };

export type BackfillArgs = { chain?: number; limit?: number; rate?: number };

function errorMessage(error: unknown): string {
  return errorMessageOf(error);
}

function byVerseId(a: VerseRow, b: VerseRow): number {
  return a.verseId < b.verseId ? -1 : a.verseId > b.verseId ? 1 : 0;
}

/**
 * The backfill cursor lives in sync_state but is a separate jsonb value; the
 * structure lane's last_activity_ts / scanned_through_* are never read or
 * written here. NULL/garbage means "never run" and the walk starts at 0.
 *
 * `lastId` is the Graph entity id of the last fully consumed page row. It is
 * the resumable position *inside* a timestamp group, but only for cursors
 * written by the id-ordered tie walk (`idOrdered`). A cursor without that flag
 * cannot prove every row before `lastId` in its group was visited, so it
 * re-reads the group from its beginning; an id cursor from a page not ordered
 * by id could otherwise skip a smaller id.
 */
async function readBackfillCursor(
  pool: Pool,
  chainId: number,
): Promise<{ lastActivityTs: bigint; afterId: string }> {
  const { rows } = await pool.query<{ backfill_cursor: unknown }>(
    'SELECT backfill_cursor FROM sync_state WHERE chain_id = $1',
    [chainId],
  );
  const raw = rows[0]?.backfill_cursor;
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) {
    return { lastActivityTs: 0n, afterId: '' };
  }
  const record = raw as Record<string, unknown>;
  const ts = record.lastActivityTs;
  const lastActivityTs = typeof ts === 'string' && /^\d+$/.test(ts) ? BigInt(ts) : 0n;
  // The Graph id is `{chainId}-{verseId}`. Anything else is treated as absent:
  // an unrelated id filter could hide rows in the cursor's timestamp group.
  const lastId = record.lastId;
  const afterId =
    record.idOrdered === true && typeof lastId === 'string' && lastId.startsWith(`${chainId}-`)
      ? lastId
      : '';
  return { lastActivityTs, afterId };
}

async function writeBackfillCursor(
  pool: Pool,
  chainId: number,
  lastActivityTs: bigint,
  verseId: bigint,
  afterId: string,
): Promise<void> {
  // The insert arm seeds a row only where none exists (live bookmark zero, as
  // the structure lane would seed it); the update arm replaces the whole cursor,
  // which also drops a previous run's `finished` marker: a resumed walk is not
  // finished until its iterator says so.
  await query(
    pool,
    `INSERT INTO sync_state
       (chain_id, backfill_done, last_activity_ts, last_activity_verse,
        scanned_through_ts, scanned_through_block, updated_at, backfill_cursor)
     VALUES ($1, false, 0, NULL, 0, 0, now(), $2::jsonb)
     ON CONFLICT (chain_id) DO UPDATE SET backfill_cursor = EXCLUDED.backfill_cursor`,
    [
      chainId,
      JSON.stringify({
        lastActivityTs: lastActivityTs.toString(),
        verseId: verseId.toString(),
        lastId: afterId,
        idOrdered: true,
        finished: false,
      }),
    ],
  );
}

/**
 * Records the walk's end inside the cursor. "The iterator returned done" is a
 * fact only this process observes, and the worker must be able to re-derive the
 * gate after this process exits — a cursor position alone cannot express it
 * (a `--limit` run leaves one mid-walk). The merge keeps the position the last
 * page wrote; `finished: false` at run start clears a stale marker.
 */
async function setBackfillWalkFinished(
  pool: Pool,
  chainId: number,
  finished: boolean,
): Promise<void> {
  if (finished) {
    await query(
      pool,
      `INSERT INTO sync_state
         (chain_id, backfill_done, last_activity_ts, last_activity_verse,
          scanned_through_ts, scanned_through_block, updated_at, backfill_cursor)
       VALUES ($1, false, 0, NULL, 0, 0, now(), '{"finished": true}'::jsonb)
       ON CONFLICT (chain_id) DO UPDATE
         SET backfill_cursor = COALESCE(sync_state.backfill_cursor, '{}'::jsonb)
                              || '{"finished": true}'::jsonb`,
      [chainId],
    );
    return;
  }
  // The reset stays an UPDATE: a run that wrote no page must not create a
  // cursor row — "never run" is a missing row, not an empty cursor.
  await query(
    pool,
    `UPDATE sync_state
       SET backfill_cursor = COALESCE(backfill_cursor, '{}'::jsonb) || '{"finished": false}'::jsonb
     WHERE chain_id = $1`,
    [chainId],
  );
}

/**
 * Guarded upsert: the insert arm carries identity columns on first sight; the
 * update arm refreshes only the columns this loader owns and only when the
 * stored row is older than THIS snapshot's database timestamp. `updated_at`
 * carries the version, not the wall clock — that is what makes the guard mean
 * "a snapshot never overwrites a newer row".
 */
const UPSERT_GUARDED_SQL = `
  INSERT INTO verse_metrics (
    verse_id, chain_id, stage, created_at,
    genesis_raised, leverage_interest, credit_interest, leverage_debt, preorder_raised, local_holders, local_supply,
    progress_sort, ends_at, unlocks_at, updated_at)
  VALUES (
    $1::numeric, $2, $3, to_timestamp($4::double precision),
    $5::numeric, $6::numeric, $15::numeric, $14::numeric, $7::numeric, $8, $9::numeric,
    $10::numeric, to_timestamp($11::double precision),
    to_timestamp($12::double precision), $13::timestamptz)
  ON CONFLICT (verse_id, chain_id) DO UPDATE SET
    stage = EXCLUDED.stage,
    genesis_raised = EXCLUDED.genesis_raised,
    leverage_interest = EXCLUDED.leverage_interest,
    credit_interest = EXCLUDED.credit_interest,
    leverage_debt = EXCLUDED.leverage_debt,
    preorder_raised = EXCLUDED.preorder_raised,
    local_holders = EXCLUDED.local_holders,
    local_supply = COALESCE(EXCLUDED.local_supply, verse_metrics.local_supply),
    progress_sort = COALESCE(EXCLUDED.progress_sort, verse_metrics.progress_sort),
    ends_at = EXCLUDED.ends_at,
    unlocks_at = EXCLUDED.unlocks_at,
    updated_at = EXCLUDED.updated_at
  WHERE verse_metrics.updated_at < EXCLUDED.updated_at`;

/**
 * Verse-level identity + size for the row written above. size_uasset is the
 * sum over every stored chain row (the per-chain value is not stored anymore),
 * and landed_chain_ids is likewise derived from stored rows — the Graph's
 * omnichainIds is the registration request set, not landing evidence.
 * `$5` is the same decimals() == 18 assumption check as the metrics upsert:
 * a mismatch must not let the verse claim omni completeness.
 */
const UPSERT_TOTALS_SQL = `
  INSERT INTO verse_totals (
    verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset,
    omni_complete, updated_at)
  VALUES (
    $1::numeric, $2, $3,
    (SELECT COALESCE(ARRAY(SELECT chain_id FROM verse_metrics
                           WHERE verse_id = $1::numeric ORDER BY chain_id), '{}'::int[])),
    (SELECT COALESCE(SUM(genesis_raised + leverage_interest), 0)
     FROM verse_metrics WHERE verse_id = $1::numeric),
    false, $4::timestamptz)
  ON CONFLICT (verse_id) DO UPDATE SET
    raise_asset = EXCLUDED.raise_asset,
    flash_genesis = EXCLUDED.flash_genesis,
    landed_chain_ids = ARRAY(
      SELECT DISTINCT u FROM unnest(verse_totals.landed_chain_ids || EXCLUDED.landed_chain_ids) AS u
      ORDER BY u
    ),
    size_uasset = EXCLUDED.size_uasset,
    omni_complete = CASE WHEN $5::boolean THEN verse_totals.omni_complete ELSE false END,
    updated_at = EXCLUDED.updated_at
  WHERE verse_totals.updated_at < EXCLUDED.updated_at`;

const BACKFILL_WRITE_BATCH_ROWS = 100;
const BACKFILL_TREASURY_BATCH_ROWS = 100;

const UPSERT_GUARDED_BATCH_SQL = `
  INSERT INTO verse_metrics (
    verse_id, chain_id, stage, created_at,
    genesis_raised, leverage_interest, credit_interest, leverage_debt, preorder_raised, local_holders, local_supply,
    progress_sort, ends_at, unlocks_at, updated_at)
  SELECT
    v.verse_id, $2::int, v.stage, to_timestamp(v.created_at),
    v.genesis_raised, v.leverage_interest, v.credit_interest, v.leverage_debt, v.preorder_raised,
    v.local_holders, v.local_supply, v.progress_sort,
    to_timestamp(v.ends_at), to_timestamp(v.unlocks_at), $13::timestamptz
  FROM unnest(
    $1::numeric[], $3::text[], $4::double precision[],
    $5::numeric[], $6::numeric[], $7::numeric[], $8::numeric[], $9::numeric[],
    $10::int[], $11::numeric[], $12::numeric[],
    $14::double precision[], $15::double precision[]
  ) AS v(
    verse_id, stage, created_at,
    genesis_raised, leverage_interest, credit_interest, leverage_debt, preorder_raised,
    local_holders, local_supply, progress_sort, ends_at, unlocks_at
  )
  ORDER BY v.verse_id ASC
  ON CONFLICT (verse_id, chain_id) DO UPDATE SET
    stage = EXCLUDED.stage,
    genesis_raised = EXCLUDED.genesis_raised,
    leverage_interest = EXCLUDED.leverage_interest,
    credit_interest = EXCLUDED.credit_interest,
    leverage_debt = EXCLUDED.leverage_debt,
    preorder_raised = EXCLUDED.preorder_raised,
    local_holders = EXCLUDED.local_holders,
    local_supply = COALESCE(EXCLUDED.local_supply, verse_metrics.local_supply),
    progress_sort = COALESCE(EXCLUDED.progress_sort, verse_metrics.progress_sort),
    ends_at = EXCLUDED.ends_at,
    unlocks_at = EXCLUDED.unlocks_at,
    updated_at = EXCLUDED.updated_at
  WHERE verse_metrics.updated_at < EXCLUDED.updated_at`;

const UPSERT_TOTALS_BATCH_SQL = `
  WITH input AS (
    SELECT verse_id, raise_asset, flash_genesis
    FROM unnest($1::numeric[], $2::text[], $3::boolean[])
      AS v(verse_id, raise_asset, flash_genesis)
  ),
  agg AS (
    SELECT
      m.verse_id,
      ARRAY_AGG(m.chain_id ORDER BY m.chain_id) AS landed_chain_ids,
      COALESCE(SUM(m.genesis_raised + m.leverage_interest), 0) AS size_uasset
    FROM verse_metrics m
    WHERE m.verse_id = ANY($1::numeric[])
    GROUP BY m.verse_id
  )
  INSERT INTO verse_totals (
    verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset,
    omni_complete, updated_at)
  SELECT
    i.verse_id,
    i.raise_asset,
    i.flash_genesis,
    COALESCE(a.landed_chain_ids, '{}'::int[]),
    COALESCE(a.size_uasset, 0),
    false,
    $4::timestamptz
  FROM input i
  LEFT JOIN agg a ON a.verse_id = i.verse_id
  ORDER BY i.verse_id ASC
  ON CONFLICT (verse_id) DO UPDATE SET
    raise_asset = EXCLUDED.raise_asset,
    flash_genesis = EXCLUDED.flash_genesis,
    landed_chain_ids = ARRAY(
      SELECT DISTINCT u FROM unnest(verse_totals.landed_chain_ids || EXCLUDED.landed_chain_ids) AS u
      ORDER BY u
    ),
    size_uasset = EXCLUDED.size_uasset,
    omni_complete = CASE WHEN $5::boolean THEN verse_totals.omni_complete ELSE false END,
    updated_at = EXCLUDED.updated_at
  WHERE verse_totals.updated_at < EXCLUDED.updated_at`;

/**
 * The one-off `decimals() == 18` sample: the fundraising legs of every
 * chain are summed as if all uAssets share one scale. A mismatch marks the
 * chain's verses omni-incomplete instead of publishing a cross-scale sum; a
 * failed read is unknown (not a mismatch) and only logged.
 */
async function sampleUAssetDecimals(
  deps: BackfillDeps,
  log: Logger,
  chainId: number,
): Promise<boolean> {
  const assets = (deps.config.treasuryWhitelist[chainId] ?? []).map(
    (asset) => asset.address as Address,
  );
  if (assets.length === 0) return true;
  try {
    const read = await deps.structure.ports.readUAssetDecimals(chainId, assets);
    const mismatched = [...read.entries()].filter(
      (entry): entry is [string, number] => entry[1] !== null && entry[1] !== 18,
    );
    if (mismatched.length > 0) {
      log.warn(
        { chainId, mismatched },
        'uAsset decimals() != 18: omni_complete stays false for this chain',
      );
      return false;
    }
    return true;
  } catch (error) {
    log.warn(
      { chainId, error: errorMessage(error) },
      'uAsset decimals() sample failed; the 18-decimal assumption is not verified this run',
    );
    return true;
  }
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
    // the structure lane/reconcile fills it later (the rotation queues a row
    // without a supply whatever its stage).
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
  raiseAssetOf: RaiseAssetResolver,
): Promise<ChainBackfillResult> {
  const pacer = createSharedWritePacer(deps.rate ?? deps.config.writeRate);
  const treasuryLane = createTreasuryLane({
    pool: deps.pool,
    whitelist,
    balances: deps.treasury.balances,
    governors: deps.treasury.governors,
    prices: deps.treasury.prices,
    logger: log,
  });

  // The RPC port keys thresholds by uAsset address; the stored column is the
  // symbol domain, so translate once up front.
  const thresholds = new Map<string, bigint | null>();
  try {
    const byAddress = await deps.structure.ports.readThresholds(chainId);
    for (const [address, value] of byAddress) {
      const symbol = raiseAssetOf(chainId, address);
      if (symbol !== null) thresholds.set(symbol, value);
    }
  } catch (error) {
    log.warn(
      { chainId, error: errorMessage(error) },
      'backfill threshold read failed; progress_sort stays null this run',
    );
  }

  // The cross-chain leg sum assumes every uAsset is 18 decimals;
  // sample it once per chain and refuse to mark omni complete on a mismatch.
  const decimalsAssumptionOk = await sampleUAssetDecimals(deps, log, chainId);

  const start = await readBackfillCursor(deps.pool, chainId);
  // A resumed walk is not finished until its iterator says so: clear any marker
  // a previous run left, then let the walk set it again at its end.
  await setBackfillWalkFinished(deps.pool, chainId, false);
  const limit = deps.limit;

  let scanned = 0;
  let written = 0;
  let skipped = 0;
  let treasurySynced = 0;
  let treasuryFailed = 0;
  let walkFinished = false;

  const iterator = deps.structure.reader.fetchChangedVerses(
    chainId,
    start.lastActivityTs,
    start.afterId,
  );
  while (true) {
    // Capture the snapshot version BEFORE the page read: a live lane writing
    // while the page is in flight stamps a strictly newer updated_at.
    const version = await readDatabaseNowPrecise(deps.pool);
    const versionString = version;
    const next = await iterator.next();
    if (next.done === true) {
      walkFinished = true;
      // Persist the completion fact before the treasury check: the worker
      // re-derives the gate from it after it drains the last retry.
      await setBackfillWalkFinished(deps.pool, chainId, true);
      break;
    }
    const page = next.value;
    if (page.verses.length === 0) continue;

    // Process whole pages. The reader yields activity-ordered pages whose
    // trailing timestamp group is complete, and id-ordered tie pages, so the
    // page's last row is a safe (lastActivityAt, id) cursor even when --limit
    // stops after it. A soft cap at page granularity is deliberate: stopping
    // inside a page would need a row cursor the reader cannot reconstruct
    // without risking a skipped row.
    const batch = [...page.verses].sort(byVerseId);
    const last = page.verses[page.verses.length - 1]!;

    // Every row: the memecoin exists from registration, so totalSupply is
    // readable at any stage (0 until the chain locks). A row first seen at
    // `unlocked` needs it for the market cap, a genesis row for the verse-level
    // supply sum.
    const supplies = await readSupplies(deps, log, chainId, batch);

    const latestByVerse = new Map<string, VerseRow>();
    for (const verse of batch) {
      latestByVerse.set(verse.verseId.toString(), verse);
    }
    const uniqueBatch = [...latestByVerse.values()];

    const prepared = uniqueBatch.map((verse) => {
      const legs: FundraisingLegs = {
        normal: verse.genesisRaised,
        leverage: verse.leverageInterest,
        leverageDebt: verse.leveragedDebt,
        preorder: verse.preorderRaised,
      };
      const resolved = raiseAssetOf(chainId, verse.uAsset);
      if (resolved === null) {
        log.warn(
          { chainId, uAsset: verse.uAsset },
          'uAsset is not in the treasury whitelist; storing the address as raise_asset',
        );
      }
      const raiseAsset = resolved ?? verse.uAsset.toLowerCase();
      const threshold = thresholds.get(raiseAsset);
      const progress = progressOf(
        legs,
        threshold === undefined ? null : threshold,
        verse.creditInterest,
      );
      const supply = supplies.get(verse.verseId.toString());
      return {
        verse,
        verseIdStr: verse.verseId.toString(),
        raiseAsset,
        progress,
        supply: supply === undefined ? null : supply.toString(),
      };
    });

    for (const rawChunk of chunked(prepared, BACKFILL_WRITE_BATCH_ROWS)) {
      const chunk = [...rawChunk].sort((a, b) =>
        a.verse.verseId < b.verse.verseId ? -1 : a.verse.verseId > b.verse.verseId ? 1 : 0,
      );
      try {
        if (chunk.length === 1) {
          const item = chunk[0]!;
          const result = await query(deps.pool, UPSERT_GUARDED_SQL, [
            item.verseIdStr,
            chainId,
            item.verse.stage,
            item.verse.registeredAtTimestamp.toString(),
            item.verse.genesisRaised.toString(),
            item.verse.leverageInterest.toString(),
            item.verse.preorderRaised.toString(),
            item.verse.participantCount,
            item.supply,
            item.progress,
            item.verse.endTime.toString(),
            item.verse.unlockTime.toString(),
            versionString,
            item.verse.leveragedDebt.toString(),
            item.verse.creditInterest.toString(),
          ]);
          const wrote = result.rowCount ?? 0;
          if (wrote > 0) written += 1;
          else skipped += 1;
          await pacer.pace(wrote);
          const totals = await query(deps.pool, UPSERT_TOTALS_SQL, [
            item.verseIdStr,
            item.raiseAsset,
            item.verse.flashGenesis,
            versionString,
            decimalsAssumptionOk,
          ]);
          await pacer.pace(totals.rowCount ?? 0);
        } else {
          const result = await query(deps.pool, UPSERT_GUARDED_BATCH_SQL, [
            chunk.map((item) => item.verseIdStr),
            chainId,
            chunk.map((item) => item.verse.stage),
            chunk.map((item) => item.verse.registeredAtTimestamp.toString()),
            chunk.map((item) => item.verse.genesisRaised.toString()),
            chunk.map((item) => item.verse.leverageInterest.toString()),
            chunk.map((item) => item.verse.creditInterest.toString()),
            chunk.map((item) => item.verse.leveragedDebt.toString()),
            chunk.map((item) => item.verse.preorderRaised.toString()),
            chunk.map((item) => item.verse.participantCount),
            chunk.map((item) => item.supply),
            chunk.map((item) => item.progress),
            versionString,
            chunk.map((item) => item.verse.endTime.toString()),
            chunk.map((item) => item.verse.unlockTime.toString()),
          ]);
          const wrote = result.rowCount ?? 0;
          written += wrote;
          skipped += chunk.length - wrote;
          await pacer.pace(wrote);
          const totals = await query(deps.pool, UPSERT_TOTALS_BATCH_SQL, [
            chunk.map((item) => item.verseIdStr),
            chunk.map((item) => item.raiseAsset),
            chunk.map((item) => item.verse.flashGenesis),
            versionString,
            decimalsAssumptionOk,
          ]);
          await pacer.pace(totals.rowCount ?? 0);
        }
      } catch (error) {
        log.error(
          { chainId, verses: chunk.length, error: errorMessage(error) },
          'backfill row write failed; aborting at the last committed checkpoint',
        );
        throw error;
      }
    }

    await requeueDirtyBatch(
      deps.structure.dirty,
      uniqueBatch.map((verse) => ({ chainId, verseId: verse.verseId, lane: 'price' })),
    );

    for (const treasuryChunk of chunked(uniqueBatch, BACKFILL_TREASURY_BATCH_ROWS)) {
      try {
        const treasuryResults = await treasuryLane.syncBalancesBatch(
          treasuryChunk.map((verse) => verse.verseId),
        );
        const clearedRefs: DirtyRef[] = [];
        const failedRefs: DirtyRef[] = [];
        let treasuryBilled = 0;
        for (const verse of treasuryChunk) {
          const treasury = treasuryResults.get(verse.verseId.toString());
          if (treasury?.written === true) {
            if (!treasury.superseded) treasuryBilled += 1;
            treasurySynced += 1;
            clearedRefs.push({ chainId, verseId: verse.verseId, lane: 'treasury' });
          } else {
            treasuryFailed += 1;
            failedRefs.push({ chainId, verseId: verse.verseId, lane: 'treasury' });
            log.warn(
              {
                chainId,
                verseId: verse.verseId.toString(),
                failedTokens: treasury?.failedTokens ?? [],
              },
              'backfill treasury read incomplete; queued dirty(treasury) for the worker drain',
            );
          }
        }
        if (clearedRefs.length > 0) {
          await deps.structure.dirty.clearDirty(clearedRefs, version);
        }
        if (failedRefs.length > 0) {
          await requeueDirtyBatch(deps.structure.dirty, failedRefs);
        }
        await pacer.pace(treasuryBilled);
      } catch (error) {
        treasuryFailed += treasuryChunk.length;
        await requeueDirtyBatch(
          deps.structure.dirty,
          treasuryChunk.map((verse) => ({ chainId, verseId: verse.verseId, lane: 'treasury' })),
        );
        log.warn(
          { chainId, verses: treasuryChunk.length, error: errorMessage(error) },
          'backfill treasury batch sync failed; queued dirty(treasury) for the worker drain',
        );
      }
    }

    scanned += uniqueBatch.length;

    // The whole page is committed; the last row in reader order is the safe
    // resumable position. A limit hit stops here, never mid-page.
    await writeBackfillCursor(deps.pool, chainId, last.lastActivityAt, last.verseId, last.id);
    if (limit !== undefined && scanned >= limit) break;
  }

  const pendingTreasury = await countPendingTreasuryRetries(deps.pool, chainId);
  // The gate is derived state, not this run's private result: the walk may end
  // while a treasury retry keeps it closed, and another process can clear that
  // retry minutes later. The evaluator re-checks the persisted facts; `done`
  // reports whether the gate is open after them.
  const done = walkFinished && (await openBackfillGateIfReady(deps.pool, chainId)) !== 'blocked';
  if (walkFinished && !done) {
    // The walk is over but treasury retries are outstanding: opening the auto
    // gate now would freeze every treasury for a row outside the live window at
    // its empty snapshot.
    log.warn(
      {
        chainId,
        treasuryFailed,
        retryableTreasury: pendingTreasury.retryable,
        exhaustedTreasury: pendingTreasury.exhausted,
      },
      'backfill walk finished but treasury retries are pending; backfill_done stays false',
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
  const raiseAssetOf = createRaiseAssetResolver(deps.config.treasuryWhitelist);
  const results: ChainBackfillResult[] = [];
  for (const chainId of chains) {
    results.push(await backfillChain(deps, log, chainId, whitelist, raiseAssetOf));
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
    // --limit is a soft cap at page granularity: a run always commits the page
    // it starts, so a cap below one Graph page would be meaningless. Page size
    // is GRAPH_PAGE_MAX.
    if (name === 'limit' && value < GRAPH_PAGE_MAX) {
      throw new Error(`--limit must be at least ${String(GRAPH_PAGE_MAX)} (one Graph page)`);
    }
    out[name] = value;
  }
  return out;
}

async function main(): Promise<void> {
  const args = parseBackfillArgs(process.argv.slice(2));
  const runtime = createRuntime();
  try {
    // Backfill's balance sync writes treasury_usd; refresh the cached feed once
    // so rows outside the live window are valued at a real price instead of "unpriced".
    await runtime.usdSnapshot.read();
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
