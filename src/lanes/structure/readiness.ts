import {
  graphRateLimitRemainingMs,
  recordGraphRateLimit,
  requestSignal,
} from '../../ingest/graph.ts';
import { isAbortError } from '../../redact.ts';

import { errorMessageOf as errorMessage } from '../../redact.ts';

/** Minimal readiness probe: fails when the deployed indexer lacks any field it
 *  reads (lastActivityAt is the walk cursor; totalLeveragedDebt feeds the genesis
 *  market cap; totalCreditInterest separates GenesisCredit interest from the launch
 *  threshold, so an indexer without them must stop the lanes, not be queried). */
const READINESS_QUERY = `query IndexerReadiness {
  verses(first: 1, orderBy: lastActivityAt, orderDirection: desc) { lastActivityAt totalLeveragedDebt totalCreditInterest }
}`;

/**
 * The indexer readiness probe, exported so the worker's startup self-check
 * applies exactly the same rule as the lane (the lane re-checks at round start;
 * the worker uses this to refuse to write at all until the indexer is ready).
 * `signal` is the caller's shutdown: it cuts a probe in flight short, and the
 * probe then rejects with the abort itself — never an "unready" verdict about
 * the indexer, which the lane would otherwise carry through a shutdown.
 */
export async function probeIndexerReadiness(
  endpoint: string,
  timeoutMs: number,
  signal?: AbortSignal,
): Promise<string | null> {
  signal?.throwIfAborted();
  const limitedFor = graphRateLimitRemainingMs(endpoint);
  if (limitedFor > 0) {
    return `probe skipped: endpoint rate limited for ${Math.ceil(limitedFor / 1000)}s`;
  }
  let response: Response;
  try {
    response = await fetch(endpoint, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ query: READINESS_QUERY }),
      signal: requestSignal(timeoutMs, signal),
    });
  } catch (cause) {
    if (signal?.aborted) throw cause;
    return `probe request failed: ${errorMessage(cause)}`;
  }
  if (response.status === 429) {
    const retryInMs = recordGraphRateLimit(endpoint, response.headers);
    response.body?.cancel().catch(() => {});
    return `probe answered HTTP 429; rate limited for ${Math.ceil(retryInMs / 1000)}s`;
  }
  let body: { data?: { verses?: { lastActivityAt?: string }[] }; errors?: { message: string }[] };
  try {
    body = (await response.json()) as typeof body;
  } catch (cause) {
    if (signal?.aborted) throw cause;
    if (isAbortError(cause)) {
      return `probe timed out after ${timeoutMs}ms (HTTP ${response.status})`;
    }
    return `probe returned non-JSON (HTTP ${response.status})`;
  }
  if (!response.ok) return `probe answered HTTP ${response.status}`;
  if (body.errors !== undefined && body.errors.length > 0) {
    return `indexer lacks lastActivityAt/totalLeveragedDebt/totalCreditInterest: ${body.errors.map((e) => e.message).join('; ')}`;
  }
  const top = body.data?.verses?.[0];
  if (top !== undefined) {
    const raw = top.lastActivityAt ?? '';
    const newest = /^[+-]?\d+$/.test(raw) ? BigInt(raw) : 0n;
    if (newest === 0n) {
      return 'newest verse still reports lastActivityAt = 0 (indexer backfill incomplete)';
    }
  }
  return null;
}

const READINESS_CACHE_TTL_MS = 60 * 60_000;

/** endpoint -> epoch ms through which a successful probe is reused. */
const readinessCache = new Map<string, number>();

/** Drop a cached success so the next round probes the endpoint again. */
export function invalidateIndexerReadiness(endpoint: string): void {
  readinessCache.delete(endpoint);
}

/** Test seam: clear all cached probe results. */
export function resetIndexerReadinessCache(): void {
  readinessCache.clear();
}

/**
 * Round-start form of the probe: a successful probe is reused for one hour
 * (the structure lane runs every five minutes, so the probe is not re-sent on
 * every tick). A failed probe is never cached, and callers invalidate the
 * cache when a structure query fails so a mid-run schema change is re-probed
 * on the next round.
 */
export async function probeIndexerReadinessCached(
  endpoint: string,
  timeoutMs: number,
  signal?: AbortSignal,
): Promise<string | null> {
  const cachedUntil = readinessCache.get(endpoint);
  if (cachedUntil !== undefined && cachedUntil > Date.now()) return null;
  const reason = await probeIndexerReadiness(endpoint, timeoutMs, signal);
  if (reason === null) {
    readinessCache.set(endpoint, Date.now() + READINESS_CACHE_TTL_MS);
  } else {
    readinessCache.delete(endpoint);
  }
  return reason;
}
