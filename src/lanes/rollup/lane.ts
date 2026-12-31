// Rollup lane: the hourly writer of the two time-window metrics
// (volume_uasset_24h, staking_apr).
//
// Volume: the price lane ingests the current + previous hour's VerseHourData
// into verse_volume_hour and fills older history in bounded chunks; this lane
// sums the local table over the 24h window (the current partial bucket included
// via the 25-bucket retention). A normal round reads no buckets from the Graph,
// except a tick that lands before the price lane's post-boundary fill: it reads
// that one-hour gap itself. Only when a chain's ingestion cursor is behind the
// last complete hour (a fresh database or an outage longer than the incremental
// window) does it fetch the missing hours and fill them; a quiet hour with no
// trades is ingested and does not trigger a read. The daily reconcile repairs
// late value corrections; a bucket the subgraph no longer returns is left to
// the 25h prune. The verse-wide sum (all landed chains share one uAsset symbol
// by contract design) is written to the single verse_totals row (one verse,
// one row), never fanned out to verse_metrics.
//
// APR ((lastRate / startRate7d − 1) × 365 / 7): read from the subgraph's
// mapping-maintained `Vault` row, the same hot row the site reads. The lane is
// change-driven: a per-chain watermark selects the vaults whose lastRateAt
// moved since the previous round, and a bounded
// id-keyset sweep covers vaults older than the watermark. The stored
// `last_rate_at` is what lets a window with no accrual decay to 0 with a local
// UPDATE instead of re-reading every vault from the Graph. The ratio is
// computed with BigInt only — one exact division, truncated at 6 decimal
// places, no float.
//
// Order is load-bearing: recompute and COMMIT first, THEN delete
// hour_start < now() - 25h. Pruning first would drop buckets that the
// recompute (and the decay-to-zero candidate set) still needs; the commit is
// what makes a bucket safe to forget. Both boundaries derive from the injected
// clock, so tests can advance 25 hours without touching the wall clock.

import { DatabaseError } from 'pg';

import { isConnectionFailure, queryWithRetry as query } from '../../db.ts';
import { GRAPH_PAGE_MAX, GraphError } from '../../ingest/graph.ts';
import { logger as defaultLogger } from '../../logger.ts';
import { createSharedWritePacer } from '../../pacing.ts';

import {
  applyAprDecay,
  createAprWriter,
  errorMessage,
  readAprState,
  readAprStateBatch,
} from './apr.ts';
import {
  APR_FAILURE_THRESHOLD,
  APR_WATERMARK_OVERLAP_SECONDS,
  BOOTSTRAP_SWEEP_PAGES_PER_ROUND,
  CHANGED_PAGES_PER_ROUND,
  DECAY_BATCH_ROWS,
  DECAY_FRESHNESS_SECONDS,
  DECAY_HEAD_FRESHNESS_SECONDS,
  HOUR_SECONDS,
  SWEEP_INTERVAL_SECONDS,
  SWEEP_PAGES_PER_ROUND,
  VOLUME_RETENTION_SECONDS,
  VOLUME_WINDOW_HOURS,
} from './constants.ts';
import { fillHourGap } from './fill.ts';
import type {
  AprState,
  CandidateRow,
  RollupLaneDeps,
  RollupLaneResult,
  RollupRoundContext,
  VolumeSumRow,
} from './types.ts';
import { writeVolume } from './volume.ts';

// ---------------------------------------------------------------------------
// Lane
// ---------------------------------------------------------------------------

/**
 * One rollup round:
 *  1. fill the bucket hours a chain's ingestion cursor has not covered;
 *  2. recompute the verse-wide 24h volume from the local table (candidates
 *     include verses whose only remaining rows are stale — they decay to 0);
 *  3. recompute APR per verse from the changed `Vault` rows, plus a bounded
 *     backlog sweep, writing null / 0 / ratio;
 *  4. commit those writes, then prune buckets older than 25h.
 */
export async function runRollupLane(deps: RollupLaneDeps): Promise<RollupLaneResult> {
  const log = deps.logger ?? defaultLogger;
  deps.signal?.throwIfAborted();
  const clock = deps.clock ?? (() => BigInt(Date.now()) / 1000n);
  const now = clock();
  const pacer = deps.pacer ?? createSharedWritePacer(deps.writeRate ?? deps.config.writeRate);
  const sweepPagesPerRound = deps.sweepPagesPerRound ?? SWEEP_PAGES_PER_ROUND;
  const bootstrapPagesPerRound = deps.bootstrapPagesPerRound ?? BOOTSTRAP_SWEEP_PAGES_PER_ROUND;
  const sweepIntervalSeconds = deps.sweepIntervalSeconds ?? SWEEP_INTERVAL_SECONDS;
  const decayBatchRows = deps.decayBatchRows ?? DECAY_BATCH_ROWS;

  const ctx: RollupRoundContext = {
    deps,
    log,
    now,
    pacer,
    resolvedApr: new Set<string>(),
    aprTouched: new Set<string>(),
    writtenVerses: new Set<string>(),
    decayExcludedChains: [],
  };

  // --- 1. Fill the hour-bucket gap only when ingestion is behind. ----------
  const hourStart = (now / HOUR_SECONDS) * HOUR_SECONDS;
  const windowStart = hourStart - VOLUME_WINDOW_HOURS * HOUR_SECONDS;
  const sinceHour = now - VOLUME_RETENTION_SECONDS;
  const upsertedBuckets = await fillHourGap(ctx, hourStart, sinceHour);

  // --- 2. Volume: candidates and the aligned 25-bucket sum. -----------------
  // Candidates the windowed sum cannot produce: verses holding a stored
  // nonzero volume that must decay even after their buckets leave the window.
  // A verse with no trades is a real zero from row creation
  // (volume_uasset_24h defaults to 0), so no bucket-table scan is needed to
  // publish it; in-window candidates come from the sums keys below.
  const candidates = await deps.pool.query<CandidateRow>(
    `SELECT verse_id::text AS verse_id, volume_uasset_24h::text AS volume_uasset_24h
     FROM verse_totals
     WHERE volume_uasset_24h IS NOT NULL AND volume_uasset_24h <> 0`,
  );
  const storedVolumeByVerse = new Map<string, bigint>();
  for (const row of candidates.rows) {
    storedVolumeByVerse.set(row.verse_id, BigInt(row.volume_uasset_24h));
  }

  const sums = await deps.pool.query<VolumeSumRow>(
    `SELECT verse_id::text AS verse_id, SUM(volume_uasset)::text AS volume
     FROM verse_volume_hour
     WHERE hour_start >= TIMESTAMPTZ 'epoch' + $1::bigint * INTERVAL '1 second'
     GROUP BY verse_id`,
    [windowStart.toString()],
  );
  const volumeByVerse = new Map<string, string>();
  for (const row of sums.rows) {
    volumeByVerse.set(row.verse_id, row.volume ?? '0');
  }
  const candidateIds = new Set<string>([
    ...volumeByVerse.keys(),
    ...candidates.rows.map((row) => row.verse_id),
  ]);

  // --- 3. APR: change-driven Vault rows + a bounded backlog sweep. ----------
  // A chain read failure leaves last_rate_at older than reality, so its APR rows
  // must not enter the quiet-window decay. Freshness is tracked per chain in
  // rollup_apr_state (failures + last completed sweep), not by one global flag.
  let aprFailuresSeen = 0;
  let aprChainsOk = 0;
  let decayGateOpen = false;
  let decayGateUnknown = false;
  const writeAprPage = createAprWriter(ctx);
  let aprStates: Map<number, AprState> | null = null;
  if (deps.config.chains.length > 0) {
    deps.signal?.throwIfAborted();
    try {
      aprStates = await readAprStateBatch(deps.pool, deps.config.chains);
    } catch (error) {
      if (deps.signal?.aborted) throw error;
      log.debug(
        { chains: deps.config.chains, error: errorMessage(error) },
        'rollup lane APR state batch read failed; falling back to per-chain reads',
      );
    }
  }

  for (const chainId of deps.config.chains) {
    deps.signal?.throwIfAborted();
    let state: AprState | null;
    try {
      state =
        aprStates === null
          ? await readAprState(deps.pool, chainId)
          : (aprStates.get(chainId) ?? null);
      if (state === null) {
        const inserted = await query<{ chain_id: number }>(
          deps.pool,
          `INSERT INTO rollup_apr_state (chain_id, changed_through)
           VALUES ($1, $2::bigint) ON CONFLICT (chain_id) DO NOTHING
           RETURNING chain_id`,
          [chainId, (now - APR_WATERMARK_OVERLAP_SECONDS).toString()],
        );
        if ((inserted.rowCount ?? 0) > 0) {
          state = {
            changedThrough: now - APR_WATERMARK_OVERLAP_SECONDS,
            sweepCursor: null,
            sweptAt: null,
            sweptHead: null,
            failures: 0,
            bootstrapped: false,
          };
        } else {
          state = await readAprState(deps.pool, chainId);
        }
      }
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      log.error({ chainId, error: errorMessage(error) }, 'rollup lane APR state read failed');
      // A chain whose state row could not be read this round has no proof that
      // the current source is fresh. Excluding it from the decay is fail-closed
      // and does not depend on a second write succeeding; the other chains still
      // decay.
      ctx.decayExcludedChains.push(chainId);
      continue;
    }
    if (state === null) {
      decayGateUnknown = true;
      continue;
    }

    let chainFailed = false;
    const since =
      (state.changedThrough ?? now - APR_WATERMARK_OVERLAP_SECONDS) - APR_WATERMARK_OVERLAP_SECONDS;
    let afterId = '';
    let incrementalOk = true;
    let pendingChangedThrough: bigint | null = null;
    let pageSettled = true;
    let rewindWatermark: bigint | null = null;
    let headTimestamp: bigint | null = null;
    let changedPages = 0;
    let lastProcessedRateAt: bigint | null = null;
    try {
      while (true) {
        deps.signal?.throwIfAborted();
        const page = await deps.reader.fetchVaultsChangedPage(chainId, since, afterId, deps.signal);
        if (page.hasIndexingErrors) {
          incrementalOk = false;
          log.error(
            { chainId },
            'rollup lane subgraph reports indexing errors; watermark is not advanced',
          );
          break;
        }
        // The first page's head is the conservative watermark: later pages may
        // already see a newer block, but re-reading is idempotent.
        if (headTimestamp === null) headTimestamp = page.headTimestamp;
        const pageFresh =
          page.headTimestamp !== null && page.headTimestamp >= now - DECAY_HEAD_FRESHNESS_SECONDS;
        const outcome = await writeAprPage(chainId, page.rows, pageFresh);
        if (outcome.readFailed) {
          incrementalOk = false;
          break;
        }
        const settled = outcome.ok && outcome.missingQueued === 0;
        if (!settled) {
          pageSettled = false;
          if (outcome.minUnsettleAnchor !== null) {
            const candidate = outcome.minUnsettleAnchor - 1n;
            if (candidate >= 0n && (rewindWatermark === null || candidate < rewindWatermark)) {
              rewindWatermark = candidate;
            }
          }
        }
        changedPages += 1;
        for (const row of page.rows) {
          if (lastProcessedRateAt === null || row.lastRateAt > lastProcessedRateAt) {
            lastProcessedRateAt = row.lastRateAt;
          }
        }
        if (page.rows.length < GRAPH_PAGE_MAX) break;
        if (changedPages >= CHANGED_PAGES_PER_ROUND) {
          // No page cursor is persisted for the changed feed. Move the
          // watermark to the last processed vault; the next round's overlap
          // re-reads from there, so the work advances without a long round.
          if (lastProcessedRateAt !== null) headTimestamp = lastProcessedRateAt;
          log.warn(
            {
              chainId,
              pages: changedPages,
              throughRateAt: lastProcessedRateAt?.toString() ?? null,
            },
            'rollup changed-vault page budget reached; continuing next round',
          );
          break;
        }
        const cursor = page.rows[page.rows.length - 1]!.id;
        if (cursor <= afterId) {
          throw new GraphError(
            `subgraph for chain ${chainId} returned a page that does not advance the keyset cursor`,
            chainId,
          );
        }
        afterId = cursor;
      }
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      // A database failure aborts the round; a Graph read failure only closes
      // this chain's watermark for the next round.
      if (error instanceof DatabaseError || isConnectionFailure(error)) throw error;
      incrementalOk = false;
      log.error(
        { chainId, error: errorMessage(error) },
        'rollup lane changed-vault read failed; watermark is not advanced',
      );
    }
    if (incrementalOk) {
      // Never step past the indexed head: an accrual that becomes visible while
      // the subgraph lags stays ahead of the next round's `since`. A null head
      // cannot prove coverage either, so it must not advance the watermark at
      // all — the next round re-reads the same window instead of skipping a
      // later-visible accrual.
      let nextWatermark =
        headTimestamp === null
          ? (state.changedThrough ?? now - APR_WATERMARK_OVERLAP_SECONDS)
          : headTimestamp > now
            ? now
            : headTimestamp;
      // A row this round could not settle rewinds the watermark onto it: the next
      // round re-reads and retries it instead of skipping it forever.
      if (rewindWatermark !== null && rewindWatermark < nextWatermark) {
        nextWatermark = rewindWatermark;
      }
      pendingChangedThrough = nextWatermark;
      aprChainsOk += 1;
      if (headTimestamp === null) {
        log.warn(
          { chainId },
          'rollup lane subgraph exposed no indexed head; watermark is not advanced',
        );
      }
    }
    if (
      incrementalOk &&
      (headTimestamp === null || headTimestamp < now - DECAY_HEAD_FRESHNESS_SECONDS)
    ) {
      // The current round could not prove the source was fresh: `failures` is
      // the decay gate's current-freshness signal, so a stale head must count
      // as a failed round even though the read itself succeeded.
      chainFailed = true;
      if (headTimestamp !== null) {
        log.warn(
          { chainId, headTimestamp: headTimestamp.toString() },
          'rollup lane changed-vault read has a stale indexed head; decay gate stays closed',
        );
      }
    }
    if (!incrementalOk || !pageSettled) chainFailed = true;

    // Backlog: vaults older than the watermark, in bounded pages. The first
    // sweep runs with a larger budget so a cold start is not a 20-round ramp; a
    // completed sweep keeps its completion time while the weekly re-sweep runs,
    // so the decay gate never goes dark just because a re-sweep is in flight.
    let effectiveSweptAt = state.sweptAt;
    let effectiveSweptHead = state.sweptHead;
    try {
      let sweepCursor = state.sweepCursor;
      const sweptAt = state.sweptAt;
      const sweptHead = state.sweptHead;
      // A NULL swept_head (no recorded head) forces a fresh sweep: the decay
      // gate has no source-freshness proof yet.
      if (
        sweepCursor === null &&
        (sweptAt === null || sweptHead === null || now - sweptAt >= sweepIntervalSeconds)
      ) {
        sweepCursor = '';
        await query(
          deps.pool,
          `UPDATE rollup_apr_state SET sweep_cursor = '' WHERE chain_id = $1`,
          [chainId],
        );
      }
      if (sweepCursor !== null) {
        let cursor = sweepCursor;
        let sweepHead: bigint | null = null;
        const pages = state.bootstrapped ? sweepPagesPerRound : bootstrapPagesPerRound;
        for (let page = 0; page < pages; page += 1) {
          deps.signal?.throwIfAborted();
          const vaultPage = await deps.reader.fetchVaultsPage(chainId, cursor, deps.signal);
          if (vaultPage.hasIndexingErrors) {
            chainFailed = true;
            log.error(
              { chainId },
              'rollup lane sweep saw subgraph indexing errors; sweep is not completed',
            );
            break;
          }
          if (vaultPage.headTimestamp !== null) sweepHead = vaultPage.headTimestamp;
          const pageFresh =
            vaultPage.headTimestamp !== null &&
            vaultPage.headTimestamp >= now - DECAY_HEAD_FRESHNESS_SECONDS;
          const rows = vaultPage.rows;
          const outcome = await writeAprPage(chainId, rows, pageFresh);
          if (outcome.readFailed) {
            chainFailed = true;
            break;
          }
          const settled = outcome.ok && outcome.missingQueued === 0;
          if (!settled) {
            // Retry this page from its start next round: rows already written are
            // idempotent, and the degraded row is excluded from the decay.
            chainFailed = true;
            await query(
              deps.pool,
              `UPDATE rollup_apr_state SET sweep_cursor = $2 WHERE chain_id = $1`,
              [chainId, cursor],
            );
            break;
          }
          if (rows.length < GRAPH_PAGE_MAX) {
            if (sweepHead !== null && sweepHead >= now - DECAY_HEAD_FRESHNESS_SECONDS) {
              await query(
                deps.pool,
                `UPDATE rollup_apr_state
                 SET sweep_cursor = NULL, swept_at = $2::bigint, swept_head = $3::bigint,
                     bootstrapped = true
                 WHERE chain_id = $1`,
                [chainId, now.toString(), sweepHead.toString()],
              );
              effectiveSweptAt = now;
              effectiveSweptHead = sweepHead;
            } else {
              // A short page against a stale/absent head is not proof the
              // backlog is complete. Keep the decay gate closed and let the
              // next round re-sweep.
              chainFailed = true;
              await query(
                deps.pool,
                `UPDATE rollup_apr_state SET sweep_cursor = NULL WHERE chain_id = $1`,
                [chainId],
              );
              log.warn(
                { chainId, headTimestamp: sweepHead?.toString() ?? null },
                'rollup lane sweep finished without a fresh indexed head; decay stays closed',
              );
            }
            break;
          }
          const next = rows[rows.length - 1]!.id;
          if (next <= cursor) {
            throw new GraphError(
              `subgraph for chain ${chainId} returned a page that does not advance the keyset cursor`,
              chainId,
            );
          }
          cursor = next;
          await query(
            deps.pool,
            `UPDATE rollup_apr_state SET sweep_cursor = $2 WHERE chain_id = $1`,
            [chainId, cursor],
          );
        }
      }
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      // Same split as the changed feed: database failures abort, Graph ones
      // resume from the stored sweep cursor next round.
      if (error instanceof DatabaseError || isConnectionFailure(error)) throw error;
      chainFailed = true;
      log.error(
        { chainId, error: errorMessage(error) },
        'rollup lane APR sweep failed; the cursor resumes next round',
      );
    }

    const nextFailures = chainFailed ? state.failures + 1 : 0;
    const nextChangedThrough = incrementalOk ? pendingChangedThrough : null;
    try {
      await query(
        deps.pool,
        `UPDATE rollup_apr_state
         SET changed_through = COALESCE($2::bigint, changed_through),
             failures = $3::int
         WHERE chain_id = $1
           AND (($2::bigint IS NOT NULL AND changed_through IS DISTINCT FROM $2::bigint)
                OR failures IS DISTINCT FROM $3::int)`,
        [chainId, nextChangedThrough === null ? null : nextChangedThrough.toString(), nextFailures],
      );
    } catch (error) {
      log.error(
        { chainId, error: errorMessage(error) },
        incrementalOk
          ? 'rollup lane APR watermark write failed; the next round re-reads the window'
          : 'rollup lane APR failure counter write failed',
      );
      decayGateUnknown = true;
    }
    if (nextFailures > aprFailuresSeen) aprFailuresSeen = nextFailures;
    if (
      !chainFailed &&
      nextFailures === 0 &&
      effectiveSweptAt !== null &&
      effectiveSweptHead !== null &&
      now - effectiveSweptAt <= DECAY_FRESHNESS_SECONDS
    ) {
      decayGateOpen = true;
    }
  }

  if (!decayGateOpen && !decayGateUnknown) {
    try {
      const other = await query(
        deps.pool,
        `SELECT 1 FROM rollup_apr_state
         WHERE NOT (chain_id = ANY($1::int[]))
           AND failures = 0
           AND swept_at IS NOT NULL
           AND swept_at >= $2::bigint
           AND swept_head IS NOT NULL
         LIMIT 1`,
        [deps.config.chains, (now - DECAY_FRESHNESS_SECONDS).toString()],
      );
      decayGateOpen = (other.rowCount ?? 0) > 0;
    } catch (error) {
      if (deps.signal?.aborted) throw error;
      log.error(
        { error: errorMessage(error) },
        'rollup lane decay gate probe failed; running decay instead',
      );
      decayGateOpen = true;
    }
  }
  if (decayGateOpen) await applyAprDecay(ctx, decayBatchRows);

  // --- 4. Recompute + commit, THEN prune (the order is load-bearing). -------
  await writeVolume(ctx, volumeByVerse, candidateIds, ctx.writtenVerses, storedVolumeByVerse);

  await deps.hooks?.beforePrune?.();
  deps.signal?.throwIfAborted();

  const pruned = await deps.pool.query(
    `DELETE FROM verse_volume_hour
     WHERE hour_start < TIMESTAMPTZ 'epoch' + $1::bigint * INTERVAL '1 second'`,
    [(now - VOLUME_RETENTION_SECONDS).toString()],
  );

  // Every-chain APR failure must surface as a lane error (health's lastError),
  // not as a successful no-op; the volume write above is independent and has
  // already committed.
  if (deps.config.chains.length > 0 && aprChainsOk === 0) {
    throw new Error('rollup lane APR read failed on every chain');
  }
  // A single chain that stays degraded must surface too: its decay gate is
  // closed, so a green lane would silently freeze that chain's APR column.
  if (aprFailuresSeen >= APR_FAILURE_THRESHOLD) {
    throw new Error(`rollup lane APR read degraded for ${aprFailuresSeen} consecutive rounds`);
  }

  return {
    scanned: new Set([...candidateIds, ...ctx.aprTouched]).size,
    written: ctx.writtenVerses.size,
    upsertedBuckets,
    deletedBuckets: pruned.rowCount ?? 0,
  };
}
