import { requestSignal } from '../../ingest/graph.ts';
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
