// Reconcile lane: the daily sampling and missing-row check.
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
//     changing the verse total (the locked-time read alone goes stale). A row
//     without any supply is not re-read here: the comparison rotation queues
//     it for the structure lane, which reads it at any stage.
//   - the 25h VerseHourData window, re-read once a day with a value-guarded
//     upsert (diff-only). The price lane ingests the current/previous hour and
//     the rollup sums the local table, so a bucket that arrives late beyond
//     that window would stay missing/wrong; each repaired bucket queues its
//     verse for price because a late bucket means a late trade.
//
// Candidate selection is a rotating PK window, not `updated_at`: updated_at is
// a fleet-wide write marker (treasury/price refresh it), so an `updated_at <
// now() - 7d` filter re-selects the same rows forever and starves the tail.
// Each round reads the next `sampleSize` verse_ids after a persisted cursor
// and wraps at the end of the chain. A window the Graph did not return in full
// is retried for up to RECONCILE_SAMPLE_HOLD_ROUNDS rounds before the cursor
// moves past it, so a permanently absent row costs a bounded delay instead of
// stalling the rotation. With a complete Graph, R stored rows per chain are
// verified once every ceil(R / sampleSize) rounds; the cursor lives in the
// reconcile heartbeat note, so a restart resumes instead of restarting.
// `dormantCandidates` in the report is informational: how many of the window's
// rows had not been touched by any lane for 7 days.
//
// Failure paths never masquerade as a clean round: every swallowed error
// increments `errors` and sets `partial`, the report is persisted for health,
// and the worker records lane.lastError when the result is partial.
import type { Logger } from 'pino';

import { queryLong } from '../../db.ts';
import { RECONCILE_LANE_ID } from '../../health/records.ts';
import { beatHeartbeat } from '../../ingest/watermark.ts';
import { logger as defaultLogger } from '../../logger.ts';
import {
  createRaiseAssetResolver,
  type RaiseAssetResolver,
} from '../../metrics/treasury-assets.ts';
import { createPacer, createSharedWritePacer } from '../../pacing.ts';

import { loadCandidates, compareCandidates } from './candidates.ts';
import {
  DEFAULT_RECONCILE_COVERAGE_DAYS,
  DEFAULT_RECONCILE_OMNI_LIMIT,
  DEFAULT_RECONCILE_SAMPLE_SIZE,
  RECONCILE_LANE_MS,
  RECONCILE_SAMPLE_HOLD_ROUNDS,
  RECONCILE_STALE_MS,
  RECONCILE_START_ID,
} from './constants.ts';
import { reconcileHourBuckets } from './buckets.ts';
import { repairMissingRows, queueMissingTreasury, queueOmniPending } from './missing.ts';
import { countChainRows, reconcileSampleSize } from './report.ts';
import { LANDED_DIVERGENT_SQL } from './sql.ts';
import { errorMessage, fail, loadPreviousState, releaseStartStamp } from './state.ts';
import { readThresholds } from './structure.ts';
import { refreshSupplies } from './supply.ts';
import type {
  CandidateRow,
  ChainReportState,
  ReconcileChainReport,
  ReconcileDeps,
  ReconcileDiffReport,
  ReconcileMismatch,
  ReconcileResult,
  ReconcileRound,
} from './types.ts';

async function reconcileChain(
  deps: ReconcileDeps,
  log: Logger,
  chainId: number,
  sampleSize: number,
  coverageDays: number,
  staleAfterMs: number,
  omniLimit: number,
  cursor: { sample: bigint; omni: bigint; sampleHoldRounds: number },
  raiseAssetOf: RaiseAssetResolver,
): Promise<ChainReportState> {
  const state: ChainReportState = {
    chainId,
    graphRows: 0,
    rows: null,
    coverageDays: null,
    missing: 0,
    sampled: 0,
    graphMissing: 0,
    dormantCandidates: 0,
    mismatched: 0,
    supplyUpdated: 0,
    treasuryQueued: 0,
    omniQueued: 0,
    bucketsRepaired: 0,
    errors: 0,
    partial: false,
    nextSampleVerseId: cursor.sample.toString(),
    nextSampleHoldRounds: cursor.sampleHoldRounds,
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
  // The omni queue heals the backlog the structure scan never revisits (rows
  // written by backfill behind a live bookmark). A fixed per-round cap would
  // let a large backlog drain for years, so size the batch to the same
  // coverage window as the sample rotation; `omniLimit` stays the floor and
  // the 0 = disabled switch.
  const effectiveOmniLimit = reconcileSampleSize(rows ?? 0, omniLimit, coverageDays);
  const thresholdRead = await readThresholds(deps, log, chainId, raiseAssetOf, state);
  // Writes share the process-wide budget; reads are a separate row count and
  // must not consume the write allowance.
  const writePacer = createSharedWritePacer(deps.config.writeRate);
  const readPacer = createPacer(deps.readRate ?? deps.config.writeRate);

  const insertedThisRound = await repairMissingRows(
    deps,
    log,
    chainId,
    thresholdRead.thresholds,
    raiseAssetOf,
    writePacer,
    state,
  );

  // Without thresholds every progress comparison would be skipped; advancing
  // the window would silently drop those rows for a whole coverage cycle, so
  // the window stays put and the next round retries it.
  let sampleCursor = cursor.sample;
  let nextSampleCursor = sampleCursor;
  let sampleHoldRounds = cursor.sampleHoldRounds;
  let compared = false;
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
    nextSampleCursor = loaded.nextCursor;
    compared = await compareCandidates(
      deps,
      log,
      chainId,
      candidates,
      thresholdRead.thresholds,
      raiseAssetOf,
      insertedThisRound,
      state,
    );
  }

  try {
    await refreshSupplies(deps, log, chainId, writePacer, readPacer, state);
  } catch (error) {
    if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
    fail(state, log, 'reconcile supply refresh failed; chain report is partial', error);
  }
  try {
    await reconcileHourBuckets(deps, log, chainId, readPacer, writePacer, state);
  } catch (error) {
    if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
    fail(state, log, 'reconcile hour-bucket repair failed; chain report is partial', error);
  }
  let treasuryConcluded = true;
  try {
    treasuryConcluded = await queueMissingTreasury(deps, log, candidates, state);
  } catch (error) {
    if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
    treasuryConcluded = false;
    fail(state, log, 'reconcile treasury scan failed; chain report is partial', error);
  }
  // A Graph-incomplete window is retried, but not forever: after
  // RECONCILE_SAMPLE_HOLD_ROUNDS consecutive rounds the row is treated as
  // permanently gone (subgraph redeploy/reorg), reported, and the rotation
  // moves past it. A clean comparison resets the counter.
  let holdWindow = compared;
  let holdCapReached = false;
  if (compared && state.graphMissing > 0) {
    sampleHoldRounds += 1;
    if (sampleHoldRounds < RECONCILE_SAMPLE_HOLD_ROUNDS) {
      fail(
        state,
        log,
        `reconcile comparison incomplete: ${state.graphMissing} row(s) missing from the Graph; window not advanced (hold ${sampleHoldRounds}/${RECONCILE_SAMPLE_HOLD_ROUNDS})`,
      );
      holdWindow = false;
    } else {
      holdCapReached = true;
    }
  } else if (compared) {
    sampleHoldRounds = 0;
  }
  // A partial governor read leaves some rows unexamined; advancing the window
  // would skip them until the rotation wraps (coverageDays). Hold the window,
  // matching the threshold-failure contract above. The hold budget is spent
  // only when the window actually advances.
  if (holdWindow && treasuryConcluded) {
    sampleCursor = nextSampleCursor;
    if (holdCapReached) {
      sampleHoldRounds = 0;
      fail(
        state,
        log,
        `reconcile comparison incomplete: ${state.graphMissing} row(s) missing from the Graph; window advanced after ${RECONCILE_SAMPLE_HOLD_ROUNDS} held rounds`,
      );
    }
  } else if (holdCapReached) {
    sampleHoldRounds = RECONCILE_SAMPLE_HOLD_ROUNDS;
    fail(
      state,
      log,
      `reconcile comparison incomplete: ${state.graphMissing} row(s) missing from the Graph; window held at the ${RECONCILE_SAMPLE_HOLD_ROUNDS}-round cap because the treasury scan did not conclude`,
    );
  }
  state.nextSampleHoldRounds = sampleHoldRounds;

  let omniCursor = cursor.omni;
  try {
    omniCursor = await queueOmniPending(deps, log, chainId, omniCursor, effectiveOmniLimit, state);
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
 * outcome tells the worker whether the round was partial. A round cut short by
 * a graceful shutdown writes no report and gives its start stamp back, so the
 * next process runs the round the day is still owed; a crash keeps the stamp.
 * The end of the last chain is the exception: past its last checkpoint the
 * round is finished as it stands (see `signal`).
 */
export async function runReconcile(deps: ReconcileDeps): Promise<ReconcileResult> {
  const log = deps.logger ?? defaultLogger;
  deps.signal?.throwIfAborted();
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

  // Stamp the round start: the report (written at the end) carries cursors and
  // counters, but the next tick must measure the daily interval from when this
  // round began, not when it finished. From here on an abort owes the stamp back.
  deps.signal?.throwIfAborted();
  await beatHeartbeat(deps.pool, { id: RECONCILE_START_ID });
  try {
    return await reconcileFromStart(deps, log, {
      sampleSize,
      coverageDays,
      staleAfterMs,
      omniLimit,
      raiseAssetOf,
      cursors: previous.cursors,
    });
  } catch (error) {
    if (deps.signal?.aborted) await releaseStartStamp(deps, log);
    throw error;
  }
}

/** The round proper: every chain, then the landed-set probe and the report. */
async function reconcileFromStart(
  deps: ReconcileDeps,
  log: Logger,
  round: ReconcileRound,
): Promise<ReconcileResult> {
  const { sampleSize, coverageDays, staleAfterMs, omniLimit, raiseAssetOf, cursors } = round;
  const chains: ReconcileChainReport[] = [];
  const mismatches: ReconcileMismatch[] = [];
  for (const chainId of deps.config.chains) {
    deps.signal?.throwIfAborted();
    const cursor = cursors.get(chainId) ?? { sample: 0n, omni: 0n, sampleHoldRounds: 0 };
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
        graphMissing: state.graphMissing,
        dormantCandidates: state.dormantCandidates,
        mismatched: state.mismatched,
        supplyUpdated: state.supplyUpdated,
        treasuryQueued: state.treasuryQueued,
        omniQueued: state.omniQueued,
        bucketsRepaired: state.bucketsRepaired,
        errors: state.errors,
        partial: state.partial,
        nextSampleVerseId: state.nextSampleVerseId,
        nextSampleHoldRounds: state.nextSampleHoldRounds,
        nextOmniVerseId: state.nextOmniVerseId,
      });
      mismatches.push(...state.mismatches);
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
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
        graphMissing: 0,
        dormantCandidates: 0,
        mismatched: 0,
        supplyUpdated: 0,
        treasuryQueued: 0,
        omniQueued: 0,
        bucketsRepaired: 0,
        errors: 1,
        partial: true,
        nextSampleVerseId: cursor.sample.toString(),
        nextSampleHoldRounds: cursor.sampleHoldRounds,
        nextOmniVerseId: cursor.omni.toString(),
      });
    }
  }

  // Verse-level integrity probe (see LANDED_DIVERGENT_SQL): one count over
  // all verses, so it runs at round level, not per chain. Another known
  // full-table scan, hence queryLong (see db.ts). A failed probe is reported
  // as null — it must not fail the round's real findings.
  let landedDivergent: number | null = null;
  if (deps.signal?.aborted) {
    // Past the last chain no checkpoint remains. Its chains are done, so the
    // round is finished rather than thrown away for a re-walk on the next
    // start: only this optional probe, itself a full-table scan, is dropped.
    log.info({ landedDivergent: null }, 'landed-set probe skipped: shutdown in progress');
  } else {
    try {
      const probe = await queryLong<{ divergent: number }>(deps.pool, LANDED_DIVERGENT_SQL, []);
      landedDivergent = probe.rows[0]?.divergent ?? null;
    } catch (error) {
      log.error({ error: errorMessage(error) }, 'landed-set divergence probe failed');
    }
  }

  const sum = (pick: (chain: ReconcileChainReport) => number): number =>
    chains.reduce((total, chain) => total + pick(chain), 0);
  const missing = sum((chain) => chain.missing);
  if (landedDivergent !== null && landedDivergent > 0) {
    log.warn(
      { landedDivergent, missing },
      'landed_chain_ids diverges from stored rows (request-set poison or a migration/write race). ' +
        'A non-zero missing count this round means the divergence may be the missing-row ' +
        "repair's own transient (a row was inserted but its totals union lands next structure " +
        'round) — wait one round before running the 006 rebuild UPDATE playbook; when you do, ' +
        'pause the lanes first',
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
        {
          sampleVerseId: chain.nextSampleVerseId,
          omniVerseId: chain.nextOmniVerseId,
          sampleHoldRounds: chain.nextSampleHoldRounds,
        },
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
