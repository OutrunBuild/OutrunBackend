import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { isIP } from 'node:net';

import type { Logger } from 'pino';

import { errorMessageOf } from '../redact.ts';

import type { CandleStreamConfig } from './config.ts';
import {
  createCandleIpcClient,
  type CandleIpcClient,
  type CandleIpcClientOptions,
  type CandleTopicSnapshotMessage,
  type IpcServerMessage,
} from './ipc.ts';
import { isCandleTf, type CandleTf } from './types.ts';

export const CANDLE_STREAM_PATH = '/v1/candles/stream';

const ALLOWED_PARAMS = new Set(['chainId', 'verseId', 'tf']);
const UINT256_MAX = (1n << 256n) - 1n;
const DECIMAL_RE = /^(0|[1-9][0-9]*)$/;
const SUBSCRIBE_TIMEOUT_MS = 10_000;

export type CandleStreamServer = {
  start(port?: number, host?: string): Promise<number>;
  close(): Promise<void>;
  forceClose(): void;
  address(): { address: string; port: number } | null;
  stats(): { connections: number; activeTopics: number; ipcConnected: boolean };
};

export type CandleStreamServerDeps = {
  config: CandleStreamConfig;
  allowedChainIds: readonly number[];
  logger?: Logger;
  createIpcClient?: (options: CandleIpcClientOptions) => CandleIpcClient;
  nowMs?: () => number;
  random?: () => number;
};

type SseConnection = {
  id: string;
  req: IncomingMessage;
  res: ServerResponse;
  ip: string;
  prefix: string;
  asn: string | null;
  chainId: number;
  verseId: string;
  tf: CandleTf;
  topicKey: string;
  subscriptionId: string;
  createdAt: number;
  seq: number;
  revision: string;
  pending: boolean;
  closed: boolean;
  heartbeatTimer: NodeJS.Timeout | null;
  ttlTimer: NodeJS.Timeout | null;
  subscribeTimer: NodeJS.Timeout | null;
};

function formatSse(event: string, payload: unknown): string {
  return `event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`;
}

function parseSingleParam(url: URL, name: string): string | null {
  const values = url.searchParams.getAll(name);
  if (values.length === 0) return null;
  if (values.length > 1) throw new StreamRequestError(400, 'duplicate query parameter');
  return values[0] ?? null;
}

class StreamRequestError extends Error {
  readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.name = 'StreamRequestError';
    this.status = status;
  }
}

function parseStreamParams(
  url: URL,
  allowedChainIds: ReadonlySet<number>,
): { chainId: number; verseId: string; tf: CandleTf } {
  for (const key of url.searchParams.keys()) {
    if (!ALLOWED_PARAMS.has(key)) {
      throw new StreamRequestError(400, `unknown query parameter: ${key}`);
    }
  }
  const rawChainId = parseSingleParam(url, 'chainId');
  if (rawChainId === null || !/^[1-9][0-9]*$/.test(rawChainId)) {
    throw new StreamRequestError(400, 'invalid chainId');
  }
  const chainId = Number(rawChainId);
  if (!Number.isSafeInteger(chainId) || !allowedChainIds.has(chainId)) {
    throw new StreamRequestError(400, 'unsupported chainId');
  }
  const rawVerseId = parseSingleParam(url, 'verseId');
  if (rawVerseId === null || !DECIMAL_RE.test(rawVerseId) || rawVerseId.length > 78) {
    throw new StreamRequestError(400, 'invalid verseId');
  }
  const verseId = BigInt(rawVerseId);
  if (verseId > UINT256_MAX) throw new StreamRequestError(400, 'invalid verseId');
  const rawTf = parseSingleParam(url, 'tf') ?? '1h';
  if (!isCandleTf(rawTf)) throw new StreamRequestError(400, 'invalid tf');
  return { chainId, verseId: rawVerseId, tf: rawTf };
}

function normalizeIp(raw: string | undefined): string | null {
  if (raw === undefined) return null;
  let value = raw.trim();
  if (value.startsWith('[') && value.endsWith(']')) value = value.slice(1, -1);
  if (value.startsWith('::ffff:')) value = value.slice(7);
  if (value.length === 0 || value.length > 64 || isIP(value) === 0) return null;
  return value.toLowerCase();
}

function expandIpv6Groups(ip: string): number[] | null {
  const halves = ip.split('::');
  if (halves.length > 2) return null;
  const left = halves[0] === '' ? [] : halves[0]!.split(':');
  const right = halves.length === 2 && halves[1] !== '' ? halves[1]!.split(':') : [];
  const missing = halves.length === 2 ? 8 - left.length - right.length : 0;
  if (halves.length === 2 && missing < 1) return null;
  const parts =
    halves.length === 2 ? [...left, ...Array<string>(missing).fill('0'), ...right] : left;
  if (parts.length !== 8) return null;
  const groups: number[] = [];
  for (const part of parts) {
    if (!/^[0-9a-f]{1,4}$/.test(part)) return null;
    groups.push(Number.parseInt(part, 16));
  }
  return groups;
}

export function ipPrefix(ip: string): string {
  if (ip.includes('.')) {
    const parts = ip.split('.');
    return parts.length === 4 ? `${parts[0]}.${parts[1]}.${parts[2]}.0/24` : ip;
  }
  const groups = expandIpv6Groups(ip);
  if (groups === null) return ip;
  return `${groups
    .slice(0, 3)
    .map((group) => group.toString(16))
    .join(':')}::/48`;
}

function resolveClientIp(req: IncomingMessage, config: CandleStreamConfig): string {
  const socketIp = normalizeIp(req.socket.remoteAddress) ?? 'unknown';
  if (!config.trustCfConnectingIp && !config.trustProxy) return socketIp;
  const cf = req.headers['cf-connecting-ip'];
  const cfRaw = Array.isArray(cf) ? cf[0] : cf;
  const cfIp = normalizeIp(cfRaw);
  if (cfIp !== null) return cfIp;
  if (config.trustProxy) {
    const forwarded = req.headers['x-forwarded-for'];
    const raw = Array.isArray(forwarded) ? forwarded[0] : forwarded;
    const first = raw?.split(',')[0];
    const forwardedIp = normalizeIp(first);
    if (forwardedIp !== null) return forwardedIp;
  }
  return socketIp;
}

function resolveAsn(req: IncomingMessage, config: CandleStreamConfig): string | null {
  if (!config.trustProxy && !config.trustCfConnectingIp) return null;
  const header = req.headers[config.asnHeader];
  const raw = Array.isArray(header) ? header[0] : header;
  if (raw === undefined) return null;
  const value = raw.trim();
  if (value.length === 0 || value.length > 32 || !/^[0-9A-Za-z_-]+$/.test(value)) return null;
  return value;
}

export function createCandleStreamServer(deps: CandleStreamServerDeps): CandleStreamServer {
  const { config } = deps;
  const nowMs = deps.nowMs ?? (() => Date.now());
  const random = deps.random ?? Math.random;
  const allowed = new Set(deps.allowedChainIds);
  const createIpc = deps.createIpcClient ?? createCandleIpcClient;
  const connections = new Map<string, SseConnection>();
  const connectionsByIp = new Map<string, number>();
  const connectionsByPrefix = new Map<string, number>();
  const connectionsByAsn = new Map<string, number>();
  const connectionsByTopic = new Map<string, Set<string>>();
  const connectRate = new Map<string, { windowStart: number; count: number }>();
  let nextConnectionId = 1;
  let nextSubscriptionId = 1;
  let server: Server | null = null;
  let boundAddress: { address: string; port: number } | null = null;
  let ipc: CandleIpcClient | null = null;
  let ipcConnected = false;
  let reconnectTimer: NodeJS.Timeout | null = null;
  let reconnectDelayMs: number;
  let closed = false;

  function randomRetryMs(): number {
    const span = Math.max(0, config.retryMaxMs - config.retryMinMs);
    return Math.round(config.retryMinMs + random() * span);
  }

  function reportStats(): void {
    if (ipc === null || !ipcConnected) return;
    ipc.send({
      type: 'stream-stats',
      connections: connections.size,
      activeTopics: connectionsByTopic.size,
    });
  }

  function bump(map: Map<string, number>, key: string, delta: number): void {
    const next = (map.get(key) ?? 0) + delta;
    if (next <= 0) map.delete(key);
    else map.set(key, next);
  }

  function releaseQuotas(conn: SseConnection): void {
    bump(connectionsByIp, conn.ip, -1);
    bump(connectionsByPrefix, conn.prefix, -1);
    if (conn.asn !== null) bump(connectionsByAsn, conn.asn, -1);
    const topic = connectionsByTopic.get(conn.topicKey);
    if (topic !== undefined) {
      topic.delete(conn.id);
      if (topic.size === 0) connectionsByTopic.delete(conn.topicKey);
    }
  }

  function cleanupConnection(
    conn: SseConnection,
    unsubscribe: boolean,
    options: { endResponse?: boolean } = {},
  ): void {
    if (conn.closed) return;
    conn.closed = true;
    connections.delete(conn.id);
    releaseQuotas(conn);
    if (conn.heartbeatTimer !== null) clearInterval(conn.heartbeatTimer);
    if (conn.ttlTimer !== null) clearTimeout(conn.ttlTimer);
    if (conn.subscribeTimer !== null) clearTimeout(conn.subscribeTimer);
    conn.heartbeatTimer = null;
    conn.ttlTimer = null;
    conn.subscribeTimer = null;
    if (unsubscribe && ipc !== null && ipcConnected) {
      ipc.send({ type: 'unsubscribe', id: conn.subscriptionId });
    }
    if (options.endResponse !== false) {
      try {
        if (!conn.res.writableEnded) conn.res.end();
      } catch {
        // socket already gone
      }
    }
    reportStats();
  }

  function closeAllConnections(): void {
    for (const conn of [...connections.values()]) {
      cleanupConnection(conn, false);
    }
  }

  function sendJson(
    res: ServerResponse,
    status: number,
    payload: unknown,
    headers: Record<string, string> = {},
  ): void {
    const body = JSON.stringify(payload);
    res.statusCode = status;
    res.setHeader('content-type', 'application/json; charset=utf-8');
    res.setHeader('content-length', Buffer.byteLength(body));
    res.setHeader('cache-control', 'no-store');
    res.setHeader('x-content-type-options', 'nosniff');
    for (const [name, value] of Object.entries(headers)) res.setHeader(name, value);
    res.end(body);
  }

  function writeSse(conn: SseConnection, event: string, payload: unknown): boolean {
    if (conn.closed) return false;
    const frame = formatSse(event, payload);
    const bytes = Buffer.byteLength(frame);
    if (conn.res.writableLength + bytes > config.maxBufferedBytes) {
      cleanupConnection(conn, true);
      conn.req.socket?.destroy();
      return false;
    }
    try {
      conn.res.write(frame);
    } catch {
      cleanupConnection(conn, true);
      return false;
    }
    if (conn.res.writableLength > config.maxBufferedBytes) {
      cleanupConnection(conn, true);
      conn.req.socket?.destroy();
      return false;
    }
    return true;
  }

  function sendHeartbeat(conn: SseConnection): void {
    if (conn.closed) return;
    try {
      conn.res.write(': hb\n\n');
    } catch {
      cleanupConnection(conn, true);
      return;
    }
    conn.seq += 1;
    writeSse(conn, 'ping', { seq: conn.seq, at: Math.floor(nowMs() / 1000) });
  }

  function emitSnapshot(
    conn: SseConnection,
    event: 'snapshot' | 'reset',
    snapshot: CandleTopicSnapshotMessage,
  ): void {
    conn.revision = snapshot.revision;
    conn.seq += 1;
    const payload = {
      v: 1,
      chainId: snapshot.chainId,
      verseId: snapshot.verseId,
      tf: snapshot.tf,
      revision: snapshot.revision,
      seq: conn.seq,
      head: snapshot.head,
      finalizedThroughTs: snapshot.finalizedThroughTs,
      tailFromTs: snapshot.tailFromTs,
      truncated: snapshot.truncated,
      candles: snapshot.candles,
    };
    writeSse(conn, event, payload);
  }

  function handleIpcMessage(message: IpcServerMessage): void {
    if (message.type === 'hello-ok' || message.type === 'pong') return;
    const id = 'id' in message ? message.id : null;
    if (id === null) return;
    const conn = [...connections.values()].find((item) => item.subscriptionId === id);
    if (conn === undefined) return;
    if (message.type === 'unavailable') {
      if (conn.pending) {
        conn.pending = false;
        cleanupConnection(conn, false, { endResponse: false });
        sendJson(conn.res, message.status, {
          error: { code: message.code, message: message.message },
        });
      } else {
        cleanupConnection(conn, false);
      }
      return;
    }
    if (message.type === 'bar') {
      if (conn.pending) return;
      if (message.bar.revision !== conn.revision) return;
      conn.seq += 1;
      const payload = {
        v: 1,
        chainId: message.bar.chainId,
        verseId: message.bar.verseId,
        tf: message.bar.tf,
        revision: message.bar.revision,
        seq: conn.seq,
        candle: message.bar.candle,
      };
      writeSse(conn, 'bar', payload);
      return;
    }
    if (message.type === 'snapshot' || message.type === 'reset') {
      if (conn.pending) {
        if (message.type === 'reset') return;
        conn.pending = false;
        if (conn.subscribeTimer !== null) clearTimeout(conn.subscribeTimer);
        conn.subscribeTimer = null;
        const retry = randomRetryMs();
        conn.res.statusCode = 200;
        conn.res.setHeader('content-type', 'text/event-stream; charset=utf-8');
        conn.res.setHeader('cache-control', 'no-cache, no-transform');
        conn.res.setHeader('x-accel-buffering', 'no');
        conn.res.setHeader('vary', 'Origin');
        if (conn.res.getHeader('access-control-allow-origin') === undefined) {
          // Origin check already ran; keep Vary even for wildcard-free responses.
        }
        conn.res.flushHeaders?.();
        try {
          conn.res.write(`retry: ${retry}\n\n`);
        } catch {
          cleanupConnection(conn, true);
          return;
        }
        emitSnapshot(conn, 'snapshot', message.snapshot);
        reportStats();
        return;
      }
      emitSnapshot(conn, message.type, message.snapshot);
    }
  }

  function ensureIpcLoop(): void {
    if (closed || ipc !== null) return;
    const client = createIpc({
      socketPath: config.ipc.socketPath,
      token: config.ipc.token,
      onMessage: handleIpcMessage,
      onDisconnect: () => {
        ipcConnected = false;
        ipc = null;
        closeAllConnections();
        scheduleReconnect();
      },
    });
    ipc = client;
    client
      .connect()
      .then(() => {
        if (closed || ipc !== client) {
          client.close();
          return;
        }
        ipcConnected = true;
        reconnectDelayMs = config.retryMinMs;
        reportStats();
      })
      .catch((error: unknown) => {
        if (ipc === client) {
          ipcConnected = false;
          ipc = null;
        }
        client.close();
        deps.logger?.warn(
          { error: errorMessageOf(error, [config.ipc.token]) },
          'candle stream IPC unavailable; retrying',
        );
        scheduleReconnect();
      });
  }

  function scheduleReconnect(): void {
    if (closed || reconnectTimer !== null) return;
    const base = reconnectDelayMs;
    const jitter = Math.round(base * 0.2 * random());
    reconnectDelayMs = Math.min(config.retryMaxMs, Math.max(config.retryMinMs, base * 2));
    reconnectTimer = setTimeout(() => {
      reconnectTimer = null;
      ensureIpcLoop();
    }, base + jitter);
    reconnectTimer.unref?.();
  }

  function allowedOrigin(req: IncomingMessage): string | null {
    const origin = req.headers.origin;
    if (typeof origin !== 'string') return null;
    return config.allowedOrigins.includes(origin) ? origin : null;
  }

  function checkConnectRate(ip: string): boolean {
    const now = nowMs();
    const entry = connectRate.get(ip);
    if (entry === undefined || now - entry.windowStart >= config.connectWindowMs) {
      connectRate.set(ip, { windowStart: now, count: 1 });
      return true;
    }
    if (entry.count >= config.connectPerIpMax) return false;
    entry.count += 1;
    return true;
  }

  function evictOldestForTopic(topicKey: string): void {
    const ids = connectionsByTopic.get(topicKey);
    if (ids === undefined) return;
    let oldest: SseConnection | null = null;
    for (const id of ids) {
      const candidate = connections.get(id);
      if (candidate === undefined) continue;
      if (oldest === null || candidate.createdAt < oldest.createdAt) oldest = candidate;
    }
    if (oldest !== null) cleanupConnection(oldest, true);
  }

  const handleRequest = async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
    const origin = allowedOrigin(req);
    if (req.headers.origin !== undefined && origin === null) {
      sendJson(res, 403, { error: { code: 'ORIGIN_NOT_ALLOWED', message: 'origin not allowed' } });
      return;
    }
    res.setHeader('vary', 'Origin');
    if (origin !== null) res.setHeader('access-control-allow-origin', origin);
    const method = (req.method ?? 'GET').toUpperCase();
    if (method === 'OPTIONS') {
      res.statusCode = 204;
      res.setHeader('access-control-allow-methods', 'GET, OPTIONS');
      res.setHeader('access-control-allow-headers', 'cache-control');
      res.setHeader('cache-control', 'no-store');
      res.end();
      return;
    }
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    if (url.pathname !== CANDLE_STREAM_PATH) {
      sendJson(res, 404, { error: { code: 'NOT_FOUND', message: 'not found' } });
      return;
    }
    if (method !== 'GET') {
      sendJson(
        res,
        405,
        { error: { code: 'METHOD_NOT_ALLOWED', message: 'GET only' } },
        { allow: 'GET' },
      );
      return;
    }
    let params: { chainId: number; verseId: string; tf: CandleTf };
    try {
      params = parseStreamParams(url, allowed);
    } catch (error) {
      const status = error instanceof StreamRequestError ? error.status : 400;
      sendJson(res, status, { error: { code: 'INVALID_REQUEST', message: 'invalid request' } });
      return;
    }
    const ip = resolveClientIp(req, config);
    if (!checkConnectRate(ip)) {
      sendJson(
        res,
        429,
        { error: { code: 'RATE_LIMITED', message: 'too many connections' } },
        {
          'retry-after': '1',
        },
      );
      return;
    }
    if (connections.size >= config.globalMaxConnections) {
      sendJson(
        res,
        503,
        { error: { code: 'CAPACITY', message: 'stream capacity reached' } },
        {
          'retry-after': '1',
        },
      );
      return;
    }
    if (
      (connectionsByIp.get(ip) ?? 0) >= config.perIpMaxConnections ||
      (connectionsByPrefix.get(ipPrefix(ip)) ?? 0) >= config.perIpPrefixMaxConnections
    ) {
      sendJson(
        res,
        429,
        { error: { code: 'RATE_LIMITED', message: 'too many connections' } },
        {
          'retry-after': '1',
        },
      );
      return;
    }
    const asn = resolveAsn(req, config);
    if (asn !== null && (connectionsByAsn.get(asn) ?? 0) >= config.perAsnMaxConnections) {
      sendJson(
        res,
        429,
        { error: { code: 'RATE_LIMITED', message: 'too many connections' } },
        {
          'retry-after': '1',
        },
      );
      return;
    }
    if (ipc === null || !ipcConnected) {
      sendJson(
        res,
        503,
        { error: { code: 'UNAVAILABLE', message: 'stream backend unavailable' } },
        {
          'retry-after': '1',
        },
      );
      return;
    }
    const topicKey = `${params.chainId}:${params.verseId}:${params.tf}`;
    if ((connectionsByTopic.get(topicKey)?.size ?? 0) >= config.perTopicMaxConnections) {
      evictOldestForTopic(topicKey);
    }
    const connId = `c${nextConnectionId++}`;
    const subscriptionId = `s${nextSubscriptionId++}`;
    const conn: SseConnection = {
      id: connId,
      req,
      res,
      ip,
      prefix: ipPrefix(ip),
      asn,
      chainId: params.chainId,
      verseId: params.verseId,
      tf: params.tf,
      topicKey,
      subscriptionId,
      createdAt: nowMs(),
      seq: 0,
      revision: '',
      pending: true,
      closed: false,
      heartbeatTimer: null,
      ttlTimer: null,
      subscribeTimer: null,
    };
    connections.set(connId, conn);
    bump(connectionsByIp, ip, 1);
    bump(connectionsByPrefix, conn.prefix, 1);
    if (asn !== null) bump(connectionsByAsn, asn, 1);
    let topicSet = connectionsByTopic.get(topicKey);
    if (topicSet === undefined) {
      topicSet = new Set();
      connectionsByTopic.set(topicKey, topicSet);
    }
    topicSet.add(connId);

    req.on('close', () => cleanupConnection(conn, true));
    res.on('error', () => cleanupConnection(conn, true));
    conn.subscribeTimer = setTimeout(() => {
      if (conn.pending && !conn.closed) {
        conn.pending = false;
        cleanupConnection(conn, true, { endResponse: false });
        sendJson(res, 504, {
          error: { code: 'SUBSCRIBE_TIMEOUT', message: 'subscribe timed out' },
        });
      }
    }, SUBSCRIBE_TIMEOUT_MS);
    conn.heartbeatTimer = setInterval(() => sendHeartbeat(conn), config.heartbeatMs);
    conn.ttlTimer = setTimeout(() => cleanupConnection(conn, true), config.maxConnectionTtlMs);
    conn.subscribeTimer.unref?.();
    conn.heartbeatTimer.unref?.();
    conn.ttlTimer.unref?.();

    if (
      !ipc.send({
        type: 'subscribe',
        id: subscriptionId,
        chainId: params.chainId,
        verseId: params.verseId,
        tf: params.tf,
      })
    ) {
      cleanupConnection(conn, false);
      sendJson(
        res,
        503,
        { error: { code: 'UNAVAILABLE', message: 'stream backend unavailable' } },
        {
          'retry-after': '1',
        },
      );
      return;
    }
    reportStats();
  };

  return {
    start(port = config.port, host = config.host) {
      if (server !== null) throw new Error('candle stream server already started');
      closed = false;
      reconnectDelayMs = config.retryMinMs;
      const instance = createServer((req, res) => {
        void handleRequest(req, res).catch((error: unknown) => {
          deps.logger?.error(
            { error: errorMessageOf(error, [config.ipc.token]) },
            'candle stream request failed',
          );
          if (!res.headersSent) {
            sendJson(res, 500, { error: { code: 'INTERNAL', message: 'stream failed' } });
          } else {
            res.destroy();
          }
        });
      });
      instance.requestTimeout = 0;
      instance.headersTimeout = 10_000;
      return new Promise<number>((resolve, reject) => {
        const onError = (error: Error): void => {
          instance.removeListener('listening', onListening);
          reject(error);
        };
        const onListening = (): void => {
          instance.removeListener('error', onError);
          const addr = instance.address();
          if (addr === null || typeof addr === 'string') {
            reject(new Error('candle stream server has no TCP address'));
            return;
          }
          server = instance;
          boundAddress = { address: addr.address, port: addr.port };
          ensureIpcLoop();
          resolve(addr.port);
        };
        instance.once('error', onError);
        instance.once('listening', onListening);
        instance.listen(port, host);
      });
    },
    async close() {
      closed = true;
      if (reconnectTimer !== null) {
        clearTimeout(reconnectTimer);
        reconnectTimer = null;
      }
      closeAllConnections();
      if (ipc !== null) {
        const client = ipc;
        ipc = null;
        ipcConnected = false;
        client.close();
      }
      const instance = server;
      server = null;
      boundAddress = null;
      if (instance === null) return;
      await new Promise<void>((resolve) => {
        instance.close(() => resolve());
        instance.closeAllConnections?.();
      });
    },
    forceClose() {
      closed = true;
      closeAllConnections();
      const instance = server;
      server = null;
      boundAddress = null;
      if (instance === null) return;
      instance.closeAllConnections?.();
      instance.close();
    },
    address: () => boundAddress,
    stats: () => ({
      connections: connections.size,
      activeTopics: connectionsByTopic.size,
      ipcConnected,
    }),
  };
}
