// Governance-event feed: map every income / spend / sync / reward payout since
// the persisted per-feed cursor to its verse and enqueue dirty(treasury).
import type { DirtyRef } from '../../ingest/dirty.ts';
import { emptyTreasuryEventCursors } from '../../ingest/graph.ts';

import { readEventCursor, writeEventCursor } from './notes.ts';
import { errorMessageOf as errorMessage } from '../../redact.ts';
import type {
  TreasuryEventCursor,
  TreasuryEventPollResult,
  TreasuryLaneConfig,
  TreasuryLaneDeps,
} from './types.ts';

export async function pollEvents(
  deps: TreasuryLaneDeps,
  config: TreasuryLaneConfig,
): Promise<TreasuryEventPollResult> {
  const feed = deps.events;
  const dirty = deps.dirty;
  if (feed === undefined || dirty === undefined) {
    return { queued: 0, chains: 0, errors: 0, errorChains: [] };
  }
  deps.signal?.throwIfAborted();
  let cursor: TreasuryEventCursor;
  try {
    cursor = await readEventCursor(deps.pool);
  } catch (error) {
    config.log.warn(
      { error: errorMessage(error) },
      'treasury event cursor read failed; poll skipped this tick',
    );
    const failedChains = [...new Set(feed.chains)];
    return {
      queued: 0,
      chains: feed.chains.length,
      errors: failedChains.length,
      errorChains: failedChains,
    };
  }

  const refs: DirtyRef[] = [];
  const errorChains = new Set<number>();
  for (const chainId of [...feed.chains].sort((a, b) => a - b)) {
    deps.signal?.throwIfAborted();
    try {
      const head = await feed.reader.fetchTreasuryHead(chainId, deps.signal);
      let entry = cursor.get(chainId);
      if (entry === undefined || entry.deployment !== head.deployment) {
        // A fresh cursor (first poll) or a new subgraph deployment id
        // (full reindex/graft) starts at the current head block. Older
        // snapshots belong to backfill; trusting a cursor from another
        // deployment would skip the re-indexed rows' older events.
        const start = head.block * 1_000_000n - 1n;
        if (entry !== undefined) {
          config.log.warn(
            { chainId, from: entry.deployment, to: head.deployment },
            'treasury event feed deployment changed; cursor reset to the head block',
          );
        }
        entry = {
          deployment: head.deployment,
          cursors: emptyTreasuryEventCursors(start < 0n ? 0n : start),
        };
      }
      const page = await feed.reader.fetchTreasuryEvents(
        chainId,
        entry.cursors,
        feed.pageSize,
        deps.signal,
      );
      for (const verseId of page.verseIds) {
        refs.push({ chainId, verseId, lane: 'treasury' });
      }
      cursor.set(chainId, { deployment: head.deployment, cursors: page.cursors });
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      errorChains.add(chainId);
      config.log.warn(
        { chainId, error: errorMessage(error) },
        'treasury event head/feed read failed; cursor kept for the next tick',
      );
    }
  }

  if (refs.length > 0) {
    try {
      // One atomic upsert (chunked inside the store): a new row starts at
      // attempts 0, an exhausted row is revived, and a healthy row keeps
      // its backoff. A per-row enqueue loop would be 9k round-trips at the
      // page cap; a plain enqueue would leave exhausted rows dead.
      if (dirty.enqueueOrReviveDirty !== undefined) {
        await dirty.enqueueOrReviveDirty(refs);
      } else {
        for (const ref of refs) {
          await dirty.enqueueDirty(ref.chainId, ref.verseId, 'treasury');
        }
      }
    } catch (error) {
      for (const chainId of feed.chains) errorChains.add(chainId);
      config.log.warn(
        { error: errorMessage(error), queued: refs.length },
        'treasury event enqueue failed; cursor kept for the next tick',
      );
      return {
        queued: 0,
        chains: feed.chains.length,
        errors: errorChains.size,
        errorChains: [...errorChains],
      };
    }
  }

  try {
    await writeEventCursor(deps.pool, cursor, [...errorChains]);
  } catch (error) {
    for (const chainId of feed.chains) errorChains.add(chainId);
    config.log.warn(
      { error: errorMessage(error) },
      'treasury event cursor write failed; events re-read next tick',
    );
  }
  if (refs.length > 0) {
    config.log.info(
      { queued: refs.length, chains: feed.chains.length, errors: errorChains.size },
      'treasury event feed enqueued verse re-reads',
    );
  }
  return {
    queued: refs.length,
    chains: feed.chains.length,
    errors: errorChains.size,
    errorChains: [...errorChains],
  };
}
