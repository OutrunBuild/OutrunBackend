import type { Logger } from 'pino';
import type { Address } from 'viem';

import { chunked as chunkBy } from '../../chunk.ts';
import { canRetryPerRow, queryLong, queryWithRetry as query } from '../../db.ts';
import { requeueDirty, requeueDirtyBatch, type DirtyRef } from '../../ingest/dirty.ts';
import { GRAPH_PAGE_MAX, type VerseRow } from '../../ingest/graph.ts';
import { progressOf, type FundraisingLegs } from '../../metrics/derive.ts';
import type { RaiseAssetResolver } from '../../metrics/treasury-assets.ts';
import type { Pacer } from '../../pacing.ts';

import {
  INSERT_MISSING_BATCH_SQL,
  INSERT_MISSING_SQL,
  INSERT_MISSING_TOTALS_BATCH_SQL,
  INSERT_MISSING_TOTALS_SQL,
  OMNI_PENDING_SQL,
} from './sql.ts';
import { errorMessage, fail } from './state.ts';
import { treasuryMissing } from './structure.ts';
import type { CandidateRow, ChainReportState, InsertOutcome, ReconcileDeps } from './types.ts';

// ---------------------------------------------------------------------------
// Missing rows
// ---------------------------------------------------------------------------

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
  pacer: Pacer,
): Promise<InsertOutcome> {
  try {
    await requeueDirty(deps.dirty, graphRow.chainId, graphRow.verseId, 'structure');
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

  // First build is a treasury read trigger too. A row reconcile
  // inserts directly at locked never passes the structure lane's first-sight
  // (`prior` already exists when structure drains) or its stage diff, so queue
  // the treasury read here. A failure only loses the fast path — the reconcile
  // rotation's missing-treasury repair remains the backstop.
  if (
    (graphRow.stage === 'locked' || graphRow.stage === 'unlocked') &&
    (deps.config.treasuryWhitelist[graphRow.chainId]?.length ?? 0) > 0
  ) {
    try {
      await requeueDirty(deps.dirty, graphRow.chainId, graphRow.verseId, 'treasury');
    } catch (error) {
      log.warn(
        {
          chainId: graphRow.chainId,
          verseId: graphRow.verseId.toString(),
          error: errorMessage(error),
        },
        'reconcile treasury enqueue failed; rotation repair remains the backstop',
      );
    }
  }

  const legs: FundraisingLegs = {
    normal: graphRow.genesisRaised,
    leverage: graphRow.leverageInterest,
    leverageDebt: graphRow.leveragedDebt,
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
  const progress = progressOf(
    legs,
    threshold === undefined ? null : threshold,
    graphRow.creditInterest,
  );
  try {
    const result = await query(deps.pool, INSERT_MISSING_SQL, [
      graphRow.verseId.toString(),
      graphRow.chainId,
      graphRow.stage,
      graphRow.registeredAtTimestamp.toString(),
      graphRow.genesisRaised.toString(),
      graphRow.leverageInterest.toString(),
      graphRow.preorderRaised.toString(),
      graphRow.participantCount,
      progress,
      graphRow.endTime.toString(),
      graphRow.unlockTime.toString(),
      graphRow.leveragedDebt.toString(),
      graphRow.creditInterest.toString(),
    ]);
    // Each payload insert bills the shared pacer its affected-row count (the
    // budget counts row versions); the dirty enqueues above are bookkeeping and
    // stay unbilled, as in the worker lanes. DO NOTHING reports 0 when a
    // concurrent write got there first.
    await pacer.pace(result.rowCount ?? 0, deps.signal);
    if ((result.rowCount ?? 0) > 0) {
      // Verse-level identity is written only when this round actually inserted
      // the chain row; DO NOTHING keeps a concurrent structure write's values.
      const totals = await query(deps.pool, INSERT_MISSING_TOTALS_SQL, [
        graphRow.verseId.toString(),
        raiseAsset,
        graphRow.flashGenesis,
      ]);
      await pacer.pace(totals.rowCount ?? 0, deps.signal);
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
 * flat regardless of verse count. When the reader provides `fetchVerseIds`,
 * the walk fetches only cursor/identity fields and calls `fetchVersesByIds`
 * solely for ids absent from the DB. Returns the verse ids inserted this round.
 */
export async function repairMissingRows(
  deps: ReconcileDeps,
  log: Logger,
  chainId: number,
  thresholds: ReadonlyMap<string, bigint | null>,
  raiseAssetOf: RaiseAssetResolver,
  pacer: Pacer,
  state: ChainReportState,
): Promise<Set<string>> {
  const inserted = new Set<string>();
  try {
    const insertMissingOne = async (graphRow: VerseRow): Promise<void> => {
      // The inserts bill the shared pacer themselves, one row version per statement.
      const outcome = await insertMissingRow(deps, log, graphRow, thresholds, raiseAssetOf, pacer);
      if (outcome === 'inserted') {
        state.missing += 1;
        inserted.add(graphRow.verseId.toString());
      } else if (outcome === 'failed') {
        fail(state, log, 'reconcile missing-row repair failed');
      }
    };

    const insertMissingPage = async (pageRows: readonly VerseRow[]): Promise<void> => {
      if (pageRows.length === 0) return;
      const unique = new Map<string, VerseRow>();
      for (const graphRow of pageRows) {
        const key = `${graphRow.chainId}:${graphRow.verseId.toString()}`;
        if (!unique.has(key)) unique.set(key, graphRow);
      }
      const rows = [...unique.values()].sort((left, right) =>
        left.verseId < right.verseId
          ? -1
          : left.verseId > right.verseId
            ? 1
            : left.chainId - right.chainId,
      );

      const structureRefs: DirtyRef[] = rows.map((graphRow) => ({
        chainId: graphRow.chainId,
        verseId: graphRow.verseId,
        lane: 'structure',
      }));
      try {
        await requeueDirtyBatch(deps.dirty, structureRefs);
      } catch (error) {
        log.error(
          { chainId, rows: rows.length, error: errorMessage(error) },
          'reconcile missing-row enqueue failed; insert skipped this round',
        );
        for (let remaining = rows.length; remaining > 0; remaining -= 1) {
          fail(state, log, 'reconcile missing-row repair failed');
        }
        return;
      }

      const treasuryRefs: DirtyRef[] = [];
      for (const graphRow of rows) {
        if (
          (graphRow.stage === 'locked' || graphRow.stage === 'unlocked') &&
          (deps.config.treasuryWhitelist[graphRow.chainId]?.length ?? 0) > 0
        ) {
          treasuryRefs.push({
            chainId: graphRow.chainId,
            verseId: graphRow.verseId,
            lane: 'treasury',
          });
        }
      }
      if (treasuryRefs.length > 0) {
        try {
          await requeueDirtyBatch(deps.dirty, treasuryRefs);
        } catch (error) {
          log.warn(
            { chainId, rows: treasuryRefs.length, error: errorMessage(error) },
            'reconcile treasury enqueue failed; rotation repair remains the backstop',
          );
        }
      }

      const prepared: {
        graphRow: VerseRow;
        raiseAsset: string;
        progress: string | null;
      }[] = [];
      for (const graphRow of rows) {
        const legs: FundraisingLegs = {
          normal: graphRow.genesisRaised,
          leverage: graphRow.leverageInterest,
          leverageDebt: graphRow.leveragedDebt,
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
        const progress = progressOf(
          legs,
          threshold === undefined ? null : threshold,
          graphRow.creditInterest,
        );
        prepared.push({ graphRow, raiseAsset, progress });
      }

      const reportInsertFailure = (graphRow: VerseRow, error: unknown): void => {
        log.error(
          {
            chainId: graphRow.chainId,
            verseId: graphRow.verseId.toString(),
            error: errorMessage(error),
          },
          'reconcile missing-row insert failed; dirty(structure) will repair it',
        );
      };
      const fallBackPerRow = async (): Promise<void> => {
        for (const graphRow of rows) await insertMissingOne(graphRow);
      };

      let metricsInserted: { verse_id: string; chain_id: number }[];
      try {
        const result = await query<{ verse_id: string; chain_id: number }>(
          deps.pool,
          INSERT_MISSING_BATCH_SQL,
          [
            prepared.map((item) => item.graphRow.verseId.toString()),
            prepared.map((item) => item.graphRow.chainId),
            prepared.map((item) => item.graphRow.stage),
            prepared.map((item) => item.graphRow.registeredAtTimestamp.toString()),
            prepared.map((item) => item.graphRow.genesisRaised.toString()),
            prepared.map((item) => item.graphRow.leverageInterest.toString()),
            prepared.map((item) => item.graphRow.creditInterest.toString()),
            prepared.map((item) => item.graphRow.leveragedDebt.toString()),
            prepared.map((item) => item.graphRow.preorderRaised.toString()),
            prepared.map((item) => item.graphRow.participantCount),
            prepared.map((item) => item.progress),
            prepared.map((item) => item.graphRow.endTime.toString()),
            prepared.map((item) => item.graphRow.unlockTime.toString()),
          ],
        );
        metricsInserted = result.rows;
        await pacer.pace(result.rowCount ?? 0, deps.signal);
      } catch (error) {
        if (deps.signal?.aborted) throw error;
        if (canRetryPerRow(error)) {
          await fallBackPerRow();
          return;
        }
        for (const graphRow of rows) {
          reportInsertFailure(graphRow, error);
          fail(state, log, 'reconcile missing-row repair failed');
        }
        return;
      }
      if (metricsInserted.length === 0) return;

      const preparedByKey = new Map(
        prepared.map((item) => [
          `${item.graphRow.chainId}:${item.graphRow.verseId.toString()}`,
          item,
        ]),
      );
      const insertedRows = metricsInserted
        .map((row) => preparedByKey.get(`${row.chain_id}:${row.verse_id}`))
        .filter((item): item is (typeof prepared)[number] => item !== undefined);
      if (insertedRows.length === 0) return;

      const markInserted = (item: (typeof prepared)[number]): void => {
        state.missing += 1;
        inserted.add(item.graphRow.verseId.toString());
      };
      try {
        const totals = await query(deps.pool, INSERT_MISSING_TOTALS_BATCH_SQL, [
          insertedRows.map((item) => item.graphRow.verseId.toString()),
          insertedRows.map((item) => item.raiseAsset),
          insertedRows.map((item) => item.graphRow.flashGenesis),
        ]);
        await pacer.pace(totals.rowCount ?? 0, deps.signal);
        for (const item of insertedRows) markInserted(item);
      } catch (error) {
        if (deps.signal?.aborted) throw error;
        if (canRetryPerRow(error)) {
          for (const item of insertedRows) {
            try {
              const totals = await query(deps.pool, INSERT_MISSING_TOTALS_SQL, [
                item.graphRow.verseId.toString(),
                item.raiseAsset,
                item.graphRow.flashGenesis,
              ]);
              await pacer.pace(totals.rowCount ?? 0, deps.signal);
              markInserted(item);
            } catch (inner) {
              if (deps.signal?.aborted) throw inner;
              reportInsertFailure(item.graphRow, inner);
              fail(state, log, 'reconcile missing-row repair failed');
            }
          }
          return;
        }
        for (const item of insertedRows) {
          reportInsertFailure(item.graphRow, error);
          fail(state, log, 'reconcile missing-row repair failed');
        }
      }
    };

    const findPresent = async (ids: string[]): Promise<Set<string>> => {
      const { rows } = await query<{ verse_id: string }>(
        deps.pool,
        `SELECT verse_id::text AS verse_id FROM verse_metrics
         WHERE chain_id = $1 AND verse_id = ANY($2::numeric[])`,
        [chainId, ids],
      );
      return new Set(rows.map((row) => row.verse_id));
    };

    if (deps.reader.fetchVerseIds !== undefined) {
      const walk = deps.reader.fetchVerseIds(chainId, 0n, '', GRAPH_PAGE_MAX, deps.signal);
      for await (const page of walk) {
        deps.signal?.throwIfAborted();
        if (page.verses.length === 0) continue;
        state.graphRows += page.verses.length;
        const present = await findPresent(page.verses.map((row) => row.verseId.toString()));
        const missingIds: bigint[] = [];
        const seenMissing = new Set<string>();
        for (const row of page.verses) {
          const id = row.verseId.toString();
          if (present.has(id) || seenMissing.has(id)) continue;
          seenMissing.add(id);
          missingIds.push(row.verseId);
        }
        if (missingIds.length === 0) continue;
        const fetchedById = new Map<string, VerseRow>();
        for (const chunk of chunkBy(missingIds, GRAPH_PAGE_MAX)) {
          deps.signal?.throwIfAborted();
          const full = await deps.reader.fetchVersesByIds(chainId, chunk, deps.signal);
          for (const row of full.verses) {
            fetchedById.set(row.verseId.toString(), row);
          }
        }
        const pageRows: VerseRow[] = [];
        for (const verseId of missingIds) {
          const id = verseId.toString();
          const graphRow = fetchedById.get(id);
          if (graphRow === undefined) {
            log.warn(
              { chainId, verseId: id },
              'reconcile missing-row fetch did not return verse; skipped until next round',
            );
            continue;
          }
          pageRows.push(graphRow);
        }
        await insertMissingPage(pageRows);
      }
      return inserted;
    }

    const walk = deps.reader.fetchChangedVerses(chainId, 0n, '', GRAPH_PAGE_MAX, deps.signal);
    for await (const page of walk) {
      deps.signal?.throwIfAborted();
      if (page.verses.length === 0) continue;
      state.graphRows += page.verses.length;
      const present = await findPresent(page.verses.map((row) => row.verseId.toString()));
      const missingRows: VerseRow[] = [];
      for (const graphRow of page.verses) {
        if (present.has(graphRow.verseId.toString())) continue;
        missingRows.push(graphRow);
      }
      await insertMissingPage(missingRows);
    }
  } catch (error) {
    if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
    // A failed walk leaves the chain's missing check partial; the next daily
    // round retries it. Never let one chain abort the others.
    fail(state, log, 'reconcile missing-row walk failed; chain report is partial', error);
  }
  return inserted;
}

// ---------------------------------------------------------------------------
// Treasury + omni repair requests
// ---------------------------------------------------------------------------

/**
 * Treasury repair requests: a verse whose treasury snapshot was never written
 * (treasury_usd is null with empty balances) and whose governor exists on a
 * whitelisted landed chain gets a dirty(treasury) row. The treasury lane does
 * the actual balance read; this lane only detects the gap.
 *
 * Governor probes are grouped per chain and resolved in pages: an unsettled
 * verse has no governor on any landed chain, so a per-verse loop would spend
 * one subgraph POST per verse per chain just to confirm null.
 * A failed page is counted once and leaves only that page's ids unresolved;
 * the pages that already resolved still feed the enqueue pass, so a transient
 * page failure cannot drop the whole chain's repairs for a rotation cycle.
 * The boolean result is whether every governor conclusion and enqueue
 * completed; false holds the sample cursor so the same window is retried next
 * round.
 */
export async function queueMissingTreasury(
  deps: ReconcileDeps,
  log: Logger,
  candidates: readonly CandidateRow[],
  state: ChainReportState,
): Promise<boolean> {
  const missing: { verseId: bigint; chains: number[] }[] = [];
  const idsByChain = new Map<number, Set<string>>();
  for (const candidate of candidates) {
    if (!treasuryMissing(candidate)) continue;
    const verseId = BigInt(candidate.verse_id);
    const chains = [...new Set([candidate.chain_id, ...(candidate.landed_chain_ids ?? [])])]
      .sort((a, b) => a - b)
      .filter((chainId) => (deps.config.treasuryWhitelist[chainId]?.length ?? 0) > 0);
    if (chains.length === 0) continue;
    missing.push({ verseId, chains });
    const verseKey = verseId.toString();
    for (const chainId of chains) {
      const ids = idsByChain.get(chainId) ?? new Set<string>();
      ids.add(verseKey);
      idsByChain.set(chainId, ids);
    }
  }

  const resolvedByChain = new Map<number, Map<string, Address | null>>();
  let concluded = true;
  for (const [chainId, ids] of idsByChain) {
    try {
      const result = await deps.governors.resolveGovernors(
        chainId,
        [...ids].map((id) => BigInt(id)),
        deps.signal,
      );
      resolvedByChain.set(chainId, result.resolved);
      if (result.failed > 0) {
        concluded = false;
        fail(
          state,
          log,
          `reconcile governor read failed on chain ${chainId} (${result.failed} failure(s)); treasury gap partially concluded`,
          result.failure,
        );
      }
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      concluded = false;
      fail(state, log, 'reconcile governor read failed; treasury gap not concluded', error);
    }
  }

  const refs: DirtyRef[] = [];
  for (const { verseId, chains } of missing) {
    for (const chainId of chains) {
      const resolved = resolvedByChain.get(chainId);
      if (resolved === undefined) continue;
      const governor = resolved.get(verseId.toString()) ?? null;
      if (governor === null) continue;
      refs.push({ chainId, verseId, lane: 'treasury' });
      break;
    }
  }
  if (refs.length > 0) {
    try {
      await requeueDirtyBatch(deps.dirty, refs);
      state.treasuryQueued += refs.length;
    } catch (error) {
      concluded = false;
      fail(state, log, 'reconcile treasury enqueue failed; window not advanced', error);
    }
  }
  return concluded;
}

/**
 * Omni-backfill channel: queue structure repairs for rows whose
 * verse-level omni sum was never written while all landed sibling rows exist.
 * The scan is a keyset window like the comparison rotation; a failed enqueue
 * keeps the cursor so the same rows are retried next round.
 */
export async function queueOmniPending(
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
    // Multi-chain rows still probe sibling rows on the wrap-to-end scan over
    // healthy verses, so this remains one of the known long scans.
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
  // The window can hold tens of thousands of rows; the store's batch upsert
  // chunks at 1000, so one call replaces one round trip per row. A store that
  // only exposes the primitive calls falls back to a batch invalidation plus
  // per-row enqueue.
  if (rows.length > 0) {
    try {
      const refs: DirtyRef[] = rows.map((row) => ({
        chainId,
        verseId: BigInt(row.verse_id),
        lane: 'structure',
      }));
      await requeueDirtyBatch(deps.dirty, refs);
      state.omniQueued += refs.length;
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
