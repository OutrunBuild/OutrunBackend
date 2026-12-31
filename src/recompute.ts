// Local recompute endpoint: POST /recompute { chainId, verseId } with a shared
// token header. It exists for write-after-write visibility: a verse
// the site just registered must land a row — and a market cap — before the
// 5-minute structure lane reaches it, so the endpoint first drains a forced
// dirty(structure) entry through the REAL structure lane (its upsert arm is the
// insert-if-missing path) and then the price lane for the market cap. No metric
// math lives here; the lanes and the derive layer stay the single writers.
// The listener binds loopback by default (RECOMPUTE_HOST widens it for a
// container); the token never reaches the logs.
//
// WIRE CONTRACT (site -> worker), pinned here and mirrored in
// contracts/recompute.json for the cross-repo contract test:
//   POST http://127.0.0.1:4176/recompute
//   headers: { 'x-recompute-token': <shared secret>, 'content-type': 'application/json' }
//   body:    { chainId: number, verseId: string /* decimal, no prefix */ }
//   success: 200 { ok: true }
// verseId is a uint256 and MUST be a decimal string. JSON.parse has already
// rounded any JSON number above 2^53 before validation can see it, so accepting
// a number would silently recompute a different verse; the handler rejects it
// with a "verseId must be a decimal string" issue instead.
import { timingSafeEqual } from 'node:crypto';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';

import type { Pool } from 'pg';
import type { Logger } from 'pino';
import { z } from 'zod';

import type { Config } from './config.ts';
import type { DirtyLane, DirtyRow, DirtyStore } from './ingest/dirty.ts';
import type { GraphReader, VersePage } from './ingest/graph.ts';
import type { WatermarkStore } from './ingest/watermark.ts';
import { runPriceLane, type PriceGraphReader } from './lanes/price.ts';
import { runStructureLane, type StructureLanePorts } from './lanes/structure.ts';
import { logger as defaultLogger } from './logger.ts';
import { errorMessageOf } from './redact.ts';

/** The only route this server answers. */
export const RECOMPUTE_PATH = '/recompute';

/** The site pins this exact URL; it is a fixed wire-contract value, not config. */
export const RECOMPUTE_PORT = 4176;

/** The header carrying the shared token; part of the wire contract. */
export const RECOMPUTE_TOKEN_HEADER = 'x-recompute-token';

/** Default bind address — the endpoint is an internal same-host trigger. */
const LOOPBACK_HOST = '127.0.0.1';

/** A recompute body is two short fields; anything larger is not our client. */
const MAX_BODY_BYTES = 4096;

const UINT256_MAX = 1n << 256n;

export type RecomputeDeps = {
  config: Config;
  pool: Pool;
  /**
   * Structure-lane collaborators, shared with the timer-driven lane. The lane
   * owns the identity insert and the structural metric columns; this endpoint
   * only forces one verse through it.
   */
  structure: {
    reader: GraphReader;
    watermark: WatermarkStore;
    dirty: DirtyStore;
    ports: StructureLanePorts;
  };
  /** Price-graph reader (main pool prices) for the market-cap step. */
  priceReader: PriceGraphReader;
  logger?: Logger;
};

export type RecomputeServer = {
  /** Listen on `host` (loopback by default) and `port` (RECOMPUTE_PORT by default); resolves the bound port. */
  start(port?: number, host?: string): Promise<number>;
  /** Stop accepting work and drop open connections. */
  close(): Promise<void>;
  /** Bound address while listening, null otherwise. */
  address(): { address: string; port: number } | null;
};

/** Raised for recompute failures that map to a specific HTTP status. */
export class RecomputeError extends Error {
  readonly status: number;

  constructor(message: string, status = 502) {
    super(message);
    this.name = 'RecomputeError';
    this.status = status;
  }
}

/**
 * Cap one request at `timeoutMs`. The lanes have no cancellation signal, so the
 * abandoned run may still finish its idempotent writes in the background; what
 * this guarantees is the caller is answered at the deadline with 504, never
 * with a late `{ ok: true }`. Every DB statement goes through `pool.query`,
 * which acquires and releases its own client per statement, so neither the
 * completed nor the timed-out path holds a pool connection past a query.
 */
async function withTimeout<T>(work: Promise<T>, timeoutMs: number): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([
      work,
      new Promise<never>((_resolve, reject) => {
        timer = setTimeout(() => reject(new RecomputeError('timeout', 504)), timeoutMs);
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

/**
 * Constant-time token comparison. Lengths differ for any wrong token of the
 * wrong size, so the comparison is skipped rather than padded.
 */
function tokenMatches(provided: string | string[] | undefined, expected: string): boolean {
  if (typeof provided !== 'string') return false;
  const candidate = Buffer.from(provided, 'utf8');
  const target = Buffer.from(expected, 'utf8');
  return candidate.length === target.length && timingSafeEqual(candidate, target);
}

/**
 * The endpoint is one verse wide: the structure lane's ambient change walk is
 * suppressed so a recompute never touches the shared scan watermark. The by-id
 * read (the dirty drain path) stays live.
 */
function singleVerseReader(reader: GraphReader): GraphReader {
  return {
    fetchVersesByIds(chainId, verseIds) {
      return reader.fetchVersesByIds(chainId, verseIds);
    },
    async *fetchChangedVerses(): AsyncGenerator<VersePage, void, unknown> {},
  };
}

/** Same targeting for price: only the forced dirty(price) candidate, no hour sweep. */
function singleVersePriceReader(reader: PriceGraphReader): PriceGraphReader {
  return {
    async fetchHourBuckets() {
      return [];
    },
    fetchMainPools(chainId, verseIds) {
      return reader.fetchMainPools(chainId, verseIds);
    },
  };
}

/**
 * Restrict a lane's queue view to one verse. The forced row is returned even
 * when it is inside a retry backoff (a user-triggered recompute is an explicit
 * retry) or excluded, while every other due row is left in place for the timed
 * lane. Uses a primary-key lookup when the backing store provides `getDirty`,
 * falling back to `takeDirty` otherwise.
 *
 * Contract the timed lanes lean on: `takeDirty` must never return an empty
 * array for a positive limit — a lane ends its drain on a short take, so an
 * empty view would silently turn the request's own batch into a no-op.
 */
export function scopedDirtyStore(base: DirtyStore, chainId: number, verseId: bigint): DirtyStore {
  const forcedRow = (lane: DirtyLane): DirtyRow => ({
    chainId,
    verseId,
    lane,
    attempts: 0,
    nextAttemptAt: new Date(0),
    lastError: null,
  });

  return {
    enqueueDirty(nextChainId, nextVerseId, lane) {
      return base.enqueueDirty(nextChainId, nextVerseId, lane);
    },
    invalidateDirty(rows) {
      return base.invalidateDirty(rows);
    },
    async takeDirty(lane, limit, options) {
      if (limit <= 0) return [];
      if (base.getDirty !== undefined) {
        if (options?.excludeChainIds?.includes(chainId)) return [forcedRow(lane)];
        const match = await base.getDirty(chainId, verseId, lane);
        return [match ?? forcedRow(lane)];
      }
      const due = await base.takeDirty(lane, limit, options);
      const match = due.find(
        (row) => row.chainId === chainId && row.verseId === verseId && row.lane === lane,
      );
      return [match ?? forcedRow(lane)];
    },
    markDirtyFailed(rows, error) {
      return base.markDirtyFailed(rows, error);
    },
    clearDirty(rows, settledAt) {
      return base.clearDirty(rows, settledAt);
    },
  };
}

/**
 * One verse through both writers: structure (identity insert-if-missing +
 * structural metrics, which also enqueues dirty(price)) then price (market
 * cap). Both runs are scoped to the requested verse; a run that processes
 * nothing is an error, never a silent ok.
 */
async function recomputeVerse(
  deps: RecomputeDeps,
  chainId: number,
  verseId: bigint,
): Promise<void> {
  const log = deps.logger ?? defaultLogger;
  const dirty = scopedDirtyStore(deps.structure.dirty, chainId, verseId);
  // Scope the structure lane to the requested chain: readiness/threshold work
  // for other chains would only add latency and failure modes. Threshold sync is
  // disabled entirely: the request recomputes the structural columns but must
  // not publish threshold-derived progress, so no marker/batch snapshot can race
  // the timed lane's batch. That lane is the sole progress publisher.
  await dirty.enqueueDirty(chainId, verseId, 'structure');
  const structure = await runStructureLane({
    pool: deps.pool,
    config: deps.config,
    chains: [chainId],
    reader: singleVerseReader(deps.structure.reader),
    watermark: deps.structure.watermark,
    dirty,
    ports: deps.structure.ports,
    logger: log,
    applyThresholdChanges: false,
    scanChanges: false,
  });
  // The lane is scoped to the requested chain, so `notReady` names at most it.
  const unready = structure.notReady?.[0];
  if (unready !== undefined) {
    // A dependency that is not ready yet answers "retry later", not "not found".
    throw new RecomputeError(
      `indexer not ready on chain ${unready.chainId}: ${unready.reason}`,
      503,
    );
  }
  if (structure.written !== 1) {
    throw new RecomputeError(
      'structure recompute wrote no row (verse not found in the subgraph yet?)',
    );
  }

  const price = await runPriceLane({
    pool: deps.pool,
    config: deps.config,
    reader: singleVersePriceReader(deps.priceReader),
    dirty,
    logger: log,
    // A verse-scoped lane must not read the hour window or advance the shared
    // bucket cursor; the timed lane owns that ingestion.
    ingestHourBuckets: false,
  });
  if (price.written !== 1) {
    throw new RecomputeError('market cap recompute wrote no row');
  }
}

// ---------------------------------------------------------------------------
// HTTP surface
// ---------------------------------------------------------------------------

export const bodySchema = z.object({
  chainId: z.number().int().positive().max(0xffff_ffff),
  // uint256 identifiers travel as decimal strings: a JSON number would already
  // have been rounded by JSON.parse before validation could reject it.
  verseId: z
    .string({ error: 'verseId must be a decimal string' })
    .regex(/^[0-9]{1,78}$/, 'verseId must be a decimal string'),
});

function send(res: ServerResponse, status: number, payload: unknown): void {
  const body = JSON.stringify(payload);
  res.statusCode = status;
  res.setHeader('content-type', 'application/json; charset=utf-8');
  res.setHeader('content-length', Buffer.byteLength(body));
  res.end(body);
}

class BodyError extends Error {}

function readBody(req: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    let rejected = false;
    req.on('data', (chunk: Buffer) => {
      if (rejected) return; // keep draining without buffering past the limit
      size += chunk.length;
      if (size > MAX_BODY_BYTES) {
        rejected = true;
        reject(new BodyError('request body too large'));
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', (error) => reject(error));
  });
}

async function handle(
  deps: RecomputeDeps,
  req: IncomingMessage,
  res: ServerResponse,
): Promise<void> {
  const log = deps.logger ?? defaultLogger;
  const path = new URL(req.url ?? '/', 'http://localhost').pathname;
  if (path !== RECOMPUTE_PATH) {
    send(res, 404, { ok: false, error: 'not found' });
    return;
  }
  if (req.method !== 'POST') {
    send(res, 405, { ok: false, error: 'method not allowed' });
    return;
  }
  if (!tokenMatches(req.headers[RECOMPUTE_TOKEN_HEADER], deps.config.recomputeToken)) {
    send(res, 401, { ok: false, error: 'unauthorized' });
    return;
  }

  let raw: string;
  try {
    raw = await readBody(req);
  } catch (error) {
    if (error instanceof BodyError) {
      send(res, 413, { ok: false, error: error.message });
      return;
    }
    send(res, 400, { ok: false, error: 'unreadable body' });
    return;
  }

  let parsedBody: unknown;
  try {
    parsedBody = JSON.parse(raw);
  } catch {
    send(res, 400, { ok: false, error: 'invalid JSON body' });
    return;
  }

  const parsed = bodySchema.safeParse(parsedBody);
  if (!parsed.success) {
    send(res, 400, {
      ok: false,
      error: 'invalid body',
      issues: parsed.error.issues.map(
        (issue) => `${issue.path.join('.') || '(root)'}: ${issue.message}`,
      ),
    });
    return;
  }

  const { chainId } = parsed.data;
  const verseId = BigInt(parsed.data.verseId);
  if (verseId >= UINT256_MAX) {
    send(res, 400, { ok: false, error: 'invalid body', issues: ['verseId: exceeds uint256'] });
    return;
  }
  if (!deps.config.chains.includes(chainId)) {
    send(res, 400, { ok: false, error: `unknown chain ${chainId}` });
    return;
  }

  const startedAt = Date.now();
  try {
    await withTimeout(recomputeVerse(deps, chainId, verseId), deps.config.recomputeTimeoutMs);
    log.info(
      { chainId, verseId: verseId.toString(), durationMs: Date.now() - startedAt },
      'verse recomputed',
    );
    send(res, 200, { ok: true });
  } catch (error) {
    const durationMs = Date.now() - startedAt;
    if (error instanceof RecomputeError) {
      log.warn(
        { chainId, verseId: verseId.toString(), durationMs, error: error.message },
        'recompute failed',
      );
      send(res, error.status, { ok: false, error: error.message });
      return;
    }
    log.error(
      { chainId, verseId: verseId.toString(), durationMs, error: errorMessageOf(error) },
      'recompute failed unexpectedly',
    );
    send(res, 500, { ok: false, error: 'recompute failed' });
  }
}

/**
 * Build the endpoint without binding it. The worker mounts it on the fixed
 * RECOMPUTE_PORT; tests start it on an ephemeral port.
 */
export function createRecomputeServer(deps: RecomputeDeps): RecomputeServer {
  const log = deps.logger ?? defaultLogger;
  const server = createServer((req, res) => {
    handle(deps, req, res).catch((error: unknown) => {
      log.error({ error: errorMessageOf(error) }, 'recompute request crashed');
      if (!res.headersSent) send(res, 500, { ok: false, error: 'internal error' });
      else res.end();
    });
  });

  return {
    async start(port = RECOMPUTE_PORT, host = LOOPBACK_HOST) {
      if (server.listening) {
        const current = server.address();
        if (current !== null && typeof current !== 'string') return current.port;
        return port;
      }
      await new Promise<void>((resolve, reject) => {
        const onError = (error: Error): void => {
          server.off('listening', onListening);
          reject(error);
        };
        const onListening = (): void => {
          server.off('error', onError);
          resolve();
        };
        server.once('error', onError);
        server.once('listening', onListening);
        server.listen(port, host);
      });
      const address = server.address();
      if (address === null || typeof address === 'string') {
        throw new Error('recompute server did not report its bound address');
      }
      return address.port;
    },

    async close() {
      if (!server.listening) return;
      await new Promise<void>((resolve, reject) => {
        server.close((error) => (error === undefined ? resolve() : reject(error)));
        server.closeAllConnections();
      });
    },

    address() {
      const address = server.address();
      if (address === null || typeof address === 'string') return null;
      return { address: address.address, port: address.port };
    },
  };
}
