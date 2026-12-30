import type { Logger } from 'pino';

import { queryWithRetry as query } from '../../db.ts';
import { requeueDirtyBatch, type DirtyRef } from '../../ingest/dirty.ts';
import type { VerseRow } from '../../ingest/graph.ts';
import type { RaiseAssetResolver } from '../../metrics/treasury-assets.ts';

import { MAX_REPORTED_MISMATCHES } from './constants.ts';
import { ROTATION_SQL } from './sql.ts';
import { fail } from './state.ts';
import { diffStructure } from './structure.ts';
import type { CandidateRow, ChainReportState, ReconcileDeps } from './types.ts';

// ---------------------------------------------------------------------------
// Rotation window + structural comparison
// ---------------------------------------------------------------------------

/**
 * Next rotation window. One extra row is requested so "exactly full" and
 * "end of chain" are distinguishable; at the end the cursor wraps to 0.
 */
export async function loadCandidates(
  deps: ReconcileDeps,
  log: Logger,
  chainId: number,
  cursor: bigint,
  sampleSize: number,
  staleAfterMs: number,
  state: ChainReportState,
): Promise<{ candidates: CandidateRow[]; nextCursor: bigint }> {
  if (sampleSize <= 0) return { candidates: [], nextCursor: 0n };
  try {
    const page = await query<CandidateRow>(deps.pool, ROTATION_SQL, [
      chainId,
      cursor.toString(),
      sampleSize + 1,
      staleAfterMs.toString(),
    ]);
    const candidates = page.rows.slice(0, sampleSize);
    const nextCursor =
      page.rows.length > sampleSize && candidates.length > 0
        ? BigInt(candidates[candidates.length - 1]!.verse_id) + 1n
        : 0n;
    return { candidates, nextCursor };
  } catch (error) {
    fail(state, log, 'reconcile rotation query failed; same window retried next round', error);
    return { candidates: [], nextCursor: cursor };
  }
}

/** Compare the window against one Graph batch; queue mismatches in one batch. */
export async function compareCandidates(
  deps: ReconcileDeps,
  log: Logger,
  chainId: number,
  candidates: readonly CandidateRow[],
  thresholds: ReadonlyMap<string, bigint | null>,
  raiseAssetOf: RaiseAssetResolver,
  /** Verse ids the missing-row repair inserted earlier this round. */
  insertedThisRound: ReadonlySet<string>,
  state: ChainReportState,
): Promise<boolean> {
  if (candidates.length === 0) return true;
  state.sampled += candidates.length;
  for (const candidate of candidates) if (candidate.dormant) state.dormantCandidates += 1;

  let graphById: Map<string, VerseRow>;
  try {
    const page = await deps.reader.fetchVersesByIds(
      chainId,
      candidates.map((candidate) => BigInt(candidate.verse_id)),
      deps.signal,
    );
    graphById = new Map(page.verses.map((row) => [row.verseId.toString(), row]));
  } catch (error) {
    if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
    // The cursor must not advance: these rows were not actually verified.
    fail(state, log, 'reconcile comparison read failed; window not advanced', error);
    return false;
  }

  let missingFromGraph = 0;
  const mismatchRefs: DirtyRef[] = [];
  for (const candidate of candidates) {
    const graphRow = graphById.get(candidate.verse_id);
    if (graphRow === undefined) {
      // Absence is not a match: the row was never compared, so the window must
      // not advance past it (same contract as the read throw above). Not queued
      // for structure: that lane cannot repair a verse the Graph lacks.
      missingFromGraph += 1;
      continue;
    }
    const fields = diffStructure(candidate, graphRow, thresholds, raiseAssetOf).filter(
      // A row inserted earlier this round is already queued for the structure
      // lane, which reads its supply: reporting the missing one would count
      // the same repair twice.
      (field) => !(field === 'local_supply' && insertedThisRound.has(candidate.verse_id)),
    );
    if (fields.length === 0) continue;
    state.mismatched += 1;
    mismatchRefs.push({ chainId, verseId: BigInt(candidate.verse_id), lane: 'structure' });
    if (state.mismatches.length < MAX_REPORTED_MISMATCHES) {
      state.mismatches.push({
        chainId,
        verseId: candidate.verse_id,
        fields,
        dormant: candidate.dormant,
      });
    }
  }
  // The hold/advance policy lives in reconcileChain (it needs the persisted
  // consecutive-hold count); the comparator only records what it could not
  // verify.
  if (missingFromGraph > 0) state.graphMissing += missingFromGraph;
  if (mismatchRefs.length > 0) {
    try {
      await requeueDirtyBatch(deps.dirty, mismatchRefs);
    } catch (error) {
      // Hold the sample window so a transient enqueue failure retries next round.
      fail(state, log, 'reconcile mismatch enqueue failed; window not advanced', error);
      return false;
    }
  }
  return true;
}
