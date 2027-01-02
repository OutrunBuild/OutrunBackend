// Structure lane: the 5-minute writer of verse identity + structural metrics.
// Consumes the ingest layer (graph reader, watermark, dirty queue) and the
// derive layer (sizeOf / progressOf). Single-writer discipline:
// this lane owns the identity columns (insert-if-missing; stage tracks the
// lifecycle), the structural metric columns, local_supply (one RPC read per
// locked transition) and the verse-level omni_* columns — sums over the
// verse's stored sibling-chain rows, never Graph sibling-chain queries.
// Money-path numerics are bigint in memory and exact decimal strings across
// SQL; only integer counters pass through Number.

import { queryWithRetry as query } from '../../db.ts';
import { logger as defaultLogger } from '../../logger.ts';
import { createRaiseAssetResolver } from '../../metrics/treasury-assets.ts';
import { createSharedWritePacer } from '../../pacing.ts';

import { drainDirty } from './dirty.ts';
import { invalidateIndexerReadiness, probeIndexerReadinessCached } from './readiness.ts';
import { scanChain } from './scan.ts';
import { syncThresholds } from './thresholds.ts';
import type {
  NotReadyChain,
  RoundContext,
  StructureLaneDeps,
  StructureLaneResult,
} from './types.ts';
import { errorMessageOf as errorMessage } from '../../redact.ts';

// ---------------------------------------------------------------------------
// Lane
// ---------------------------------------------------------------------------

/**
 * One structure-lane round: readiness self-check (a successful probe is cached
 * for an hour and invalidated by a failed structure Graph read), threshold
 * sync, dirty(structure) drain, then the per-chain change scan. A chain whose
 * indexer is not ready is skipped for the whole round — no threshold sync, no
 * dirty(structure) re-read, no scan — while the other chains proceed, and the
 * skipped chains come back in `notReady` so the worker keeps them on the lane
 * as its last error until a ready round. A chain with no data this round is
 * indistinguishable from one with no changes, which is the lane's normal state;
 * `omni_as_of` keeps the skipped chain's stored watermark, so the staleness is
 * published rather than hidden.
 */
export async function runStructureLane(deps: StructureLaneDeps): Promise<StructureLaneResult> {
  const log = deps.logger ?? defaultLogger;
  const chains = deps.chains ?? deps.config.chains;
  deps.signal?.throwIfAborted();
  const notReady: NotReadyChain[] = [];
  for (const chainId of chains) {
    deps.signal?.throwIfAborted();
    const endpoint = deps.config.subgraphUrls[chainId];
    const reason =
      endpoint === undefined
        ? 'no subgraph endpoint configured'
        : await probeIndexerReadinessCached(
            endpoint,
            deps.config.graphRequestTimeoutMs,
            deps.signal,
          );
    if (reason !== null) {
      log.error(
        { chainId, indexerNotReady: true, reason },
        'indexer not ready: structure lane skips this chain this round',
      );
      notReady.push({ chainId, reason });
    }
  }
  deps.signal?.throwIfAborted();

  const ctx: RoundContext = {
    deps,
    log,
    chains,
    thresholds: new Map(),
    syncTs: new Map(),
    notReady: new Set(notReady.map((chain) => chain.chainId)),
    raiseAssetOf: createRaiseAssetResolver(deps.config.treasuryWhitelist),
    pacer: createSharedWritePacer(deps.writeRate ?? deps.config.writeRate),
  };
  const syncRows = await query<{ chain_id: number; last_activity_ts: string }>(
    deps.pool,
    'SELECT chain_id, last_activity_ts FROM sync_state',
    [],
  );
  for (const row of syncRows.rows) ctx.syncTs.set(row.chain_id, BigInt(row.last_activity_ts));

  if (deps.applyThresholdChanges !== false) {
    // A failed threshold read aborts the round before any write: the worker
    // records the lane error and the next round retries. Per-combo batch
    // failures are handled inside syncThresholds and do not block drain/scan.
    await syncThresholds(ctx);
  }
  let written = await drainDirty(ctx);
  let scanned = 0;
  if (deps.scanChanges !== false) {
    for (const chainId of chains) {
      if (ctx.notReady.has(chainId)) continue;
      try {
        const result = await scanChain(ctx, chainId);
        scanned += result.scanned;
        written += result.written;
      } catch (error) {
        if (ctx.deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
        const endpoint = ctx.deps.config.subgraphUrls[chainId];
        if (endpoint !== undefined) invalidateIndexerReadiness(endpoint);
        // Each fully written page advances the watermark; a failed page leaves
        // the bookmark there, so the next round resumes from that page.
        log.error(
          { chainId, error: errorMessage(error) },
          'structure scan failed for chain; watermark kept at the last written page',
        );
      }
    }
  }
  return notReady.length > 0 ? { scanned, written, notReady } : { scanned, written };
}
