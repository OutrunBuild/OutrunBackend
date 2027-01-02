import { readFileSync } from 'node:fs';

import { buildCandleChains, parseChainsConfig, type Config } from '../config.ts';

export class CandleConfigError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'CandleConfigError';
  }
}

export type Env = Record<string, string | undefined>;

export const DEFAULT_CANDLE_API_PORT = 4182;
export const DEFAULT_CANDLE_STREAM_PORT = 4183;
export const DEFAULT_CANDLE_IPC_SOCKET = '/tmp/outrun-candle-ipc.sock';
export const DEFAULT_CANDLE_LOG_RANGE_BLOCKS = 10_000n;
export const DEFAULT_CANDLE_MAX_POOLS_PER_FILTER = 10;

export function parseIntegerEnv(
  env: Env,
  name: string,
  fallback: number,
  options: { min?: number; max?: number } = {},
): number {
  const raw = env[name]?.trim();
  if (raw === undefined || raw === '') return fallback;
  if (!/^[0-9]+$/.test(raw)) throw new CandleConfigError(`${name} must be an integer`);
  const value = Number(raw);
  const min = options.min ?? 1;
  if (
    !Number.isSafeInteger(value) ||
    value < min ||
    (options.max !== undefined && value > options.max)
  ) {
    throw new CandleConfigError(
      `${name} must be between ${min} and ${options.max ?? Number.MAX_SAFE_INTEGER}`,
    );
  }
  return value;
}

export function parseBigIntEnv(env: Env, name: string, fallback: bigint): bigint {
  const raw = env[name]?.trim();
  if (raw === undefined || raw === '') return fallback;
  if (!/^[0-9]+$/.test(raw)) throw new CandleConfigError(`${name} must be a non-negative integer`);
  const value = BigInt(raw);
  if (value <= 0n) throw new CandleConfigError(`${name} must be positive`);
  return value;
}

function parseToken(env: Env, name: string): string {
  const token = env[name]?.trim() ?? '';
  if (token.length === 0) throw new CandleConfigError(`${name} is required`);
  if (env.NODE_ENV === 'production' && token.length < 32) {
    throw new CandleConfigError(`${name} must be at least 32 characters in production`);
  }
  return token;
}

export type CandleRateLimitConfig = {
  windowMs: number;
  globalMax: number;
  perIpMax: number;
};

export type CandleApiConfig = {
  host: string;
  port: number;
  token: string;
  maxInFlight: number;
  timeoutMs: number;
  trustProxy: boolean;
  rateLimit: CandleRateLimitConfig;
};

export function loadCandleApiConfig(env: Env = process.env): CandleApiConfig {
  const port = parseIntegerEnv(env, 'CANDLE_API_PORT', DEFAULT_CANDLE_API_PORT, { max: 65_535 });
  const host = env.CANDLE_API_HOST?.trim() || '127.0.0.1';
  const trustProxyEnv = env.CANDLE_API_TRUST_PROXY?.trim();
  const loopbackHost = host === '127.0.0.1' || host === '::1' || host === 'localhost';
  return {
    host,
    port,
    token: parseToken(env, 'CANDLE_API_TOKEN'),
    maxInFlight: parseIntegerEnv(env, 'CANDLE_API_MAX_IN_FLIGHT', 32),
    timeoutMs: parseIntegerEnv(env, 'CANDLE_API_TIMEOUT_MS', 5_000),
    trustProxy: trustProxyEnv === undefined ? loopbackHost : trustProxyEnv === '1',
    rateLimit: {
      windowMs: parseIntegerEnv(env, 'CANDLE_API_RATE_WINDOW_MS', 60_000),
      globalMax: parseIntegerEnv(env, 'CANDLE_API_RATE_GLOBAL_MAX', 600),
      perIpMax: parseIntegerEnv(env, 'CANDLE_API_RATE_IP_MAX', 60),
    },
  };
}

export type CandleIpcConfig = {
  socketPath: string;
  token: string;
};

export function loadCandleIpcConfig(env: Env = process.env): CandleIpcConfig {
  return {
    socketPath: env.CANDLE_IPC_SOCKET?.trim() || DEFAULT_CANDLE_IPC_SOCKET,
    token: parseToken(env, 'CANDLE_IPC_TOKEN'),
  };
}

export type CandleWorkerConfig = {
  api: CandleApiConfig;
  ipc: CandleIpcConfig;
  reconcileMs: number;
  finalityPollMs: number;
  heartbeatMs: number;
  leasePollMs: number;
  logRangeBlocks: bigint;
  maxPoolsPerFilter: number;
  wsReconnectMs: number;
  wsReconnectMaxMs: number;
  streamMaxSnapshotCandles: number;
  rpcTimeoutMs: number;
};

export function loadCandleWorkerConfig(env: Env = process.env): CandleWorkerConfig {
  return {
    api: loadCandleApiConfig(env),
    ipc: loadCandleIpcConfig(env),
    reconcileMs: parseIntegerEnv(env, 'CANDLE_RECONCILE_MS', 60_000),
    finalityPollMs: parseIntegerEnv(env, 'CANDLE_FINALITY_POLL_MS', 300_000),
    heartbeatMs: parseIntegerEnv(env, 'CANDLE_HEARTBEAT_MS', 30_000),
    leasePollMs: parseIntegerEnv(env, 'CANDLE_LEASE_POLL_MS', 5_000),
    logRangeBlocks: parseBigIntEnv(env, 'CANDLE_LOG_RANGE_BLOCKS', DEFAULT_CANDLE_LOG_RANGE_BLOCKS),
    maxPoolsPerFilter: parseIntegerEnv(
      env,
      'CANDLE_MAX_POOLS_PER_FILTER',
      DEFAULT_CANDLE_MAX_POOLS_PER_FILTER,
    ),
    wsReconnectMs: parseIntegerEnv(env, 'CANDLE_WS_RECONNECT_MS', 2_000),
    wsReconnectMaxMs: parseIntegerEnv(env, 'CANDLE_WS_RECONNECT_MAX_MS', 30_000),
    streamMaxSnapshotCandles: parseIntegerEnv(env, 'CANDLE_STREAM_MAX_SNAPSHOT_CANDLES', 500),
    rpcTimeoutMs: parseIntegerEnv(env, 'CANDLE_RPC_TIMEOUT_MS', 15_000),
  };
}

export type CandleStreamConfig = {
  host: string;
  port: number;
  allowedOrigins: readonly string[];
  ipc: CandleIpcConfig;
  globalMaxConnections: number;
  perIpMaxConnections: number;
  perIpPrefixMaxConnections: number;
  perAsnMaxConnections: number;
  perTopicMaxConnections: number;
  connectWindowMs: number;
  connectPerIpMax: number;
  maxConnectionTtlMs: number;
  maxBufferedBytes: number;
  heartbeatMs: number;
  retryMinMs: number;
  retryMaxMs: number;
  trustCfConnectingIp: boolean;
  trustProxy: boolean;
  asnHeader: string;
};

function parseAllowedOrigins(raw: string | undefined): readonly string[] {
  const trimmed = raw?.trim();
  if (trimmed === undefined || trimmed === '') return [];
  const out: string[] = [];
  for (const part of trimmed.split(',')) {
    const origin = part.trim();
    if (origin === '*') {
      throw new CandleConfigError('CANDLE_STREAM_ALLOWED_ORIGINS must not contain *');
    }
    if (origin.length === 0) continue;
    let parsed: URL;
    try {
      parsed = new URL(origin);
    } catch {
      throw new CandleConfigError('CANDLE_STREAM_ALLOWED_ORIGINS contains an invalid origin');
    }
    if (parsed.origin !== origin || parsed.pathname !== '/') {
      throw new CandleConfigError('CANDLE_STREAM_ALLOWED_ORIGINS must contain exact origins only');
    }
    if (!out.includes(parsed.origin)) out.push(parsed.origin);
  }
  return out;
}

export function loadCandleStreamConfig(env: Env = process.env): CandleStreamConfig {
  const port = parseIntegerEnv(env, 'CANDLE_STREAM_PORT', DEFAULT_CANDLE_STREAM_PORT, {
    max: 65_535,
  });
  return {
    host: env.CANDLE_STREAM_HOST?.trim() || '127.0.0.1',
    port,
    allowedOrigins: parseAllowedOrigins(env.CANDLE_STREAM_ALLOWED_ORIGINS),
    ipc: loadCandleIpcConfig(env),
    globalMaxConnections: parseIntegerEnv(env, 'CANDLE_STREAM_GLOBAL_MAX', 500),
    perIpMaxConnections: parseIntegerEnv(env, 'CANDLE_STREAM_IP_MAX', 8),
    perIpPrefixMaxConnections: parseIntegerEnv(env, 'CANDLE_STREAM_PREFIX_MAX', 32),
    perAsnMaxConnections: parseIntegerEnv(env, 'CANDLE_STREAM_ASN_MAX', 64),
    perTopicMaxConnections: parseIntegerEnv(env, 'CANDLE_STREAM_TOPIC_MAX', 64),
    connectWindowMs: parseIntegerEnv(env, 'CANDLE_STREAM_CONNECT_WINDOW_MS', 10_000),
    connectPerIpMax: parseIntegerEnv(env, 'CANDLE_STREAM_CONNECT_IP_MAX', 30),
    maxConnectionTtlMs: parseIntegerEnv(env, 'CANDLE_STREAM_MAX_TTL_MS', 30 * 60_000),
    maxBufferedBytes: parseIntegerEnv(env, 'CANDLE_STREAM_MAX_BUFFERED_BYTES', 256 * 1024),
    heartbeatMs: parseIntegerEnv(env, 'CANDLE_STREAM_HEARTBEAT_MS', 15_000),
    retryMinMs: parseIntegerEnv(env, 'CANDLE_STREAM_RETRY_MIN_MS', 5_000),
    retryMaxMs: parseIntegerEnv(env, 'CANDLE_STREAM_RETRY_MAX_MS', 30_000),
    trustCfConnectingIp: env.CANDLE_STREAM_TRUST_CF_CONNECTING_IP?.trim() === '1',
    trustProxy: env.CANDLE_STREAM_TRUST_PROXY?.trim() === '1',
    asnHeader: (env.CANDLE_STREAM_ASN_HEADER?.trim() || 'cf-asn').toLowerCase(),
  };
}

export type ResolvedChainRpc = {
  chainId: number;
  rpcUrl: string;
  wsUrl: string | null;
  startBlock: bigint;
  finality: {
    mode: 'tag' | 'confirmations';
    confirmations: number;
    blockTimeSeconds: number;
    maxTailBlocks: bigint;
  };
  poolManager: string;
  hook: string;
  launcher: string;
};

function deriveWsUrl(httpUrl: string): string | null {
  try {
    const url = new URL(httpUrl);
    if (url.protocol === 'https:') url.protocol = 'wss:';
    else if (url.protocol === 'http:') url.protocol = 'ws:';
    else return null;
    return url.toString();
  } catch {
    return null;
  }
}

/** Read config/chains.json without requiring metrics-worker ENV (no subgraph/RPC secrets). */
export function readCandleChainsFile(): {
  chainIds: number[];
  candleChains: Config['candleChains'];
} {
  const raw = readFileSync(new URL('../../config/chains.json', import.meta.url), 'utf8');
  const entries = parseChainsConfig(JSON.parse(raw));
  return {
    chainIds: entries.map((entry) => entry.chainId).sort((a, b) => a - b),
    candleChains: buildCandleChains(entries),
  };
}

/** Resolve every configured chain's candle RPC settings from config/chains.json + ENV. */
export function loadCandleChainRpcs(env: Env = process.env): ResolvedChainRpc[] {
  const { chainIds, candleChains } = readCandleChainsFile();
  return chainIds.map((chainId) => resolveCandleChainRpc({ candleChains }, chainId, env));
}

export function resolveCandleChainRpc(
  config: Pick<Config, 'candleChains'>,
  chainId: number,
  env: Env = process.env,
): ResolvedChainRpc {
  const chain = config.candleChains[chainId];
  if (chain === undefined) throw new CandleConfigError(`chain ${chainId} is not configured`);
  if (chain.startBlock === null) {
    throw new CandleConfigError(
      `chain ${chainId} has no candleStartBlock in config/chains.json; refusing to scan from genesis`,
    );
  }
  const rpcOverride = env[`RPC_URL_${chainId}`]?.trim();
  const url = rpcOverride !== undefined && rpcOverride.length > 0 ? rpcOverride : chain.rpcUrls[0];
  if (url === undefined) throw new CandleConfigError(`chain ${chainId} has no RPC URL`);
  const wsOverride = env[`WS_RPC_URL_${chainId}`]?.trim();
  const wsUrl =
    wsOverride !== undefined && wsOverride.length > 0
      ? wsOverride
      : (() => {
          for (const candidate of chain.rpcUrls) {
            const derived = deriveWsUrl(candidate);
            if (derived !== null) return derived;
          }
          return null;
        })();
  const maxTailOverride = env[`CANDLE_MAX_TAIL_BLOCKS_${chainId}`]?.trim();
  let maxTailBlocks = BigInt(chain.finality.maxTailBlocks);
  if (maxTailOverride !== undefined && maxTailOverride.length > 0) {
    if (!/^[0-9]+$/.test(maxTailOverride) || BigInt(maxTailOverride) <= 0n) {
      throw new CandleConfigError(`CANDLE_MAX_TAIL_BLOCKS_${chainId} must be a positive integer`);
    }
    maxTailBlocks = BigInt(maxTailOverride);
  }
  if (!/^0x[0-9a-f]{40}$/.test(chain.poolManager)) {
    throw new CandleConfigError(`chain ${chainId} has no UniswapV4PoolManager`);
  }
  if (!/^0x[0-9a-f]{40}$/.test(chain.hook)) {
    throw new CandleConfigError(`chain ${chainId} has no MemeverseUniswapHook`);
  }
  if (!/^0x[0-9a-f]{40}$/.test(chain.launcher)) {
    throw new CandleConfigError(`chain ${chainId} has no MemeverseLauncher`);
  }
  return {
    chainId,
    rpcUrl: url,
    wsUrl,
    startBlock: BigInt(chain.startBlock),
    finality: {
      mode: chain.finality.mode,
      confirmations: chain.finality.confirmations,
      blockTimeSeconds: chain.finality.blockTimeSeconds,
      maxTailBlocks,
    },
    poolManager: chain.poolManager,
    hook: chain.hook,
    launcher: chain.launcher,
  };
}
