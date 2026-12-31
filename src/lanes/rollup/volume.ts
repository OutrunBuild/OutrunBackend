import { canRetryPerRow, queryWithRetry as query } from '../../db.ts';

import { byBigint, errorMessage } from './apr.ts';
import { VOLUME_WRITE_BATCH_VERSES } from './constants.ts';
import type { RollupRoundContext } from './types.ts';

/**
 * Commit the verse-wide 24h volume: candidates in stable verse order, one
 * statement per batch, and a per-verse fallback only for failures a single row
 * can avoid. An unreachable pool aborts instead of retrying every verse.
 */
export async function writeVolume(
  ctx: RollupRoundContext,
  volumeByVerse: ReadonlyMap<string, string>,
  candidateIds: ReadonlySet<string>,
  writtenVerses: Set<string>,
  storedVolumeByVerse: ReadonlyMap<string, bigint>,
): Promise<void> {
  const { deps, log, pacer } = ctx;
  const sortedCandidates = [...candidateIds]
    .filter((id) => {
      const stored = storedVolumeByVerse.get(id);
      return stored === undefined || stored !== BigInt(volumeByVerse.get(id) ?? '0');
    })
    .map((id) => BigInt(id))
    .sort(byBigint);
  const writeVolumeBatch = async (ids: readonly bigint[]): Promise<void> => {
    const params: unknown[] = [];
    const tuples: string[] = [];
    for (const verseId of ids) {
      params.push(verseId.toString(), volumeByVerse.get(verseId.toString()) ?? '0');
      const first = params.length - 1;
      tuples.push(`($${first}::numeric, $${first + 1}::numeric)`);
    }
    const result = await query<{ verse_id: string }>(
      deps.pool,
      `UPDATE verse_totals t
       SET volume_uasset_24h = v.volume, updated_at = now()
       FROM (VALUES ${tuples.join(', ')}) AS v(verse_id, volume)
       WHERE t.verse_id = v.verse_id
         AND t.volume_uasset_24h IS DISTINCT FROM v.volume
       RETURNING t.verse_id::text AS verse_id`,
      params,
    );
    for (const row of result.rows) writtenVerses.add(row.verse_id);
    await pacer.pace(result.rowCount ?? 0, deps.signal);
  };
  for (let start = 0; start < sortedCandidates.length; start += VOLUME_WRITE_BATCH_VERSES) {
    deps.signal?.throwIfAborted();
    const batch = sortedCandidates.slice(start, start + VOLUME_WRITE_BATCH_VERSES);
    try {
      await writeVolumeBatch(batch);
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      // An unreachable pool cannot be fixed by smaller statements: fall back
      // only for failures a single row can avoid (data/integrity errors).
      if (!canRetryPerRow(error)) throw error;
      log.warn(
        { verses: batch.length, error: errorMessage(error) },
        'rollup lane volume batch write failed; retrying verse by verse',
      );
      // A bad row must not park the rest of its batch: retry one verse at a
      // time so the failure is attributed to the row that caused it.
      for (const verseId of batch) {
        try {
          await writeVolumeBatch([verseId]);
        } catch (inner) {
          if (deps.signal?.aborted) throw inner;
          if (!canRetryPerRow(inner)) throw inner;
          log.error(
            { verseId: verseId.toString(), error: errorMessage(inner) },
            'rollup lane volume write failed',
          );
        }
      }
    }
  }
}
