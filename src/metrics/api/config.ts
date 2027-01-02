// Metrics API process configuration. The process loads only
// .env.metrics-api(.local) so the worker's read-write DATABASE_URL and
// RECOMPUTE_TOKEN never enter its environment.
import { readFileSync } from 'node:fs';

import type { Address } from 'viem';
import { isAddress } from 'viem';

import { type ChainConfigEntry, type Env, parseChainsConfig } from '../../config.ts';
import { NATIVE_FAMILY_CHAIN_ID } from '../../prices/usd-snapshot.ts';
import { METRICS_API_PORT } from './contract.ts';

export const DEFAULT_API_HOST = '127.0.0.1';
export const DEFAULT_DB_POOL_MAX = 6;
export const DEFAULT_MAX_IN_FLIGHT = 12;
export const DEFAULT_SHUTDOWN_GRACE_MS = 20_000;
export const DEFAULT_REQUEST_TIMEOUT_MS = 8_000;
export const DEFAULT_PRICE_TTL_MS = 30_000;
export const DEFAULT_PRICE_RETENTION_MS = 300_000;
export const DEFAULT_PRICE_FAILURE_TTL_MS = 10_000;
export const DEFAULT_STALE_MS = 3_600_000;
export const DEFAULT_GATE_TTL_MS = 30_000;
export const DEFAULT_PROBE_TTL_MS = 30_000;
export const DEFAULT_DB_CONNECTION_TIMEOUT_MS = 3_000;

export class MetricsApiConfigError extends Error {
  constructor(message: string, issues: readonly string[] = []) {
    super(issues.length > 0 ? `${message}: ${issues.join('; ')}` : message);
    this.name = 'MetricsApiConfigError';
  }
}

export type MetricsApiChain = {
  chainId: number;
  nativeUsdFeed: Address | null;
  rpcUrls: readonly string[];
};

export type MetricsApiConfig = {
  apiHost: string;
  apiPort: number;
  apiToken: string;
  apiTokenPrevious?: string | undefined;
  databaseUrl: string;
  dbPoolMax: number;
  dbConnectionTimeoutMs: number;
  maxInFlight: number;
  shutdownGraceMs: number;
  requestTimeoutMs: number;
  priceTtlMs: number;
  priceRetentionMs: number;
  priceFailureTtlMs: number;
  priceRpcUrls: readonly string[];
  staleMs: number;
  gateTtlMs: number;
  probeTtlMs: number;
  chains: readonly MetricsApiChain[];
  chainIds: ReadonlySet<number>;
};

function parsePositiveIntEnv(
  env: Env,
  name: string,
  fallback: number,
  options: { max?: number } = {},
): number {
  const raw = env[name]?.trim();
  if (raw === undefined || raw === '') return fallback;
  if (!/^[0-9]+$/.test(raw)) {
    throw new MetricsApiConfigError(`${name} must be an integer`);
  }
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new MetricsApiConfigError(`${name} must be >= 1`);
  }
  if (options.max !== undefined && value > options.max) {
    throw new MetricsApiConfigError(`${name} must be <= ${options.max}`);
  }
  return value;
}

function validateHttpUrl(raw: string, name: string, production: boolean): string {
  let parsed: URL;
  try {
    parsed = new URL(raw);
  } catch {
    throw new MetricsApiConfigError(`${name} must be a valid URL`);
  }
  if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') {
    throw new MetricsApiConfigError(`${name} must use http or https`);
  }
  if (production && parsed.protocol !== 'https:') {
    throw new MetricsApiConfigError(`${name} must use https in production`);
  }
  return raw;
}

function validateHttpUrlList(raw: string, name: string, production: boolean): string[] {
  const urls: string[] = [];
  for (const part of raw.split(',')) {
    const value = part.trim();
    if (value.length === 0) continue;
    const validated = validateHttpUrl(value, name, production);
    if (!urls.includes(validated)) urls.push(validated);
  }
  if (urls.length === 0) {
    throw new MetricsApiConfigError(`${name} must include at least one URL`);
  }
  return urls;
}

function loadChainEntriesFromFile(): ChainConfigEntry[] {
  const raw = readFileSync(new URL('../../../config/chains.json', import.meta.url), 'utf8');
  return parseChainsConfig(JSON.parse(raw));
}

/** Validate ENV + the chain manifest for the Metrics API process. */
export function loadMetricsApiConfig(
  env: Env = process.env,
  entries?: readonly ChainConfigEntry[],
): MetricsApiConfig {
  const production = env.NODE_ENV === 'production';
  const apiToken = env.METRICS_API_TOKEN?.trim() ?? '';
  if (apiToken.length === 0) {
    throw new MetricsApiConfigError('METRICS_API_TOKEN is required');
  }
  if (production && apiToken.length < 32) {
    throw new MetricsApiConfigError(
      'METRICS_API_TOKEN must be at least 32 characters in production',
    );
  }
  const apiTokenPreviousRaw = env.METRICS_API_TOKEN_PREVIOUS?.trim();
  const apiTokenPrevious =
    apiTokenPreviousRaw === undefined || apiTokenPreviousRaw.length === 0
      ? undefined
      : apiTokenPreviousRaw;
  if (production && apiTokenPrevious !== undefined && apiTokenPrevious.length < 32) {
    throw new MetricsApiConfigError(
      'METRICS_API_TOKEN_PREVIOUS must be at least 32 characters in production',
    );
  }
  const databaseUrl = env.METRICS_API_DATABASE_URL?.trim() ?? '';
  if (databaseUrl.length === 0) {
    throw new MetricsApiConfigError('METRICS_API_DATABASE_URL is required');
  }
  if (production && env.DATABASE_URL?.trim() === databaseUrl) {
    throw new MetricsApiConfigError(
      'METRICS_API_DATABASE_URL must not reuse the worker read-write DATABASE_URL',
    );
  }

  const apiHost = env.METRICS_API_HOST?.trim() || DEFAULT_API_HOST;
  const apiPort = parsePositiveIntEnv(env, 'METRICS_API_PORT', METRICS_API_PORT, { max: 65_535 });
  const dbPoolMax = parsePositiveIntEnv(env, 'METRICS_API_DB_POOL_MAX', DEFAULT_DB_POOL_MAX, {
    max: 32,
  });
  const maxInFlight = parsePositiveIntEnv(env, 'METRICS_API_MAX_IN_FLIGHT', DEFAULT_MAX_IN_FLIGHT, {
    max: 256,
  });
  const shutdownGraceMs = parsePositiveIntEnv(
    env,
    'METRICS_API_SHUTDOWN_GRACE_MS',
    DEFAULT_SHUTDOWN_GRACE_MS,
    { max: 120_000 },
  );
  const requestTimeoutMs = parsePositiveIntEnv(
    env,
    'METRICS_API_REQUEST_TIMEOUT_MS',
    DEFAULT_REQUEST_TIMEOUT_MS,
    { max: 60_000 },
  );
  if (requestTimeoutMs <= 1_500) {
    throw new MetricsApiConfigError('METRICS_API_REQUEST_TIMEOUT_MS must be > 1500');
  }
  const priceTtlMs = parsePositiveIntEnv(env, 'METRICS_PRICE_TTL_MS', DEFAULT_PRICE_TTL_MS);
  const priceRetentionMs = parsePositiveIntEnv(
    env,
    'METRICS_PRICE_RETENTION_MS',
    DEFAULT_PRICE_RETENTION_MS,
  );
  const priceFailureTtlMs = parsePositiveIntEnv(
    env,
    'METRICS_PRICE_FAILURE_TTL_MS',
    DEFAULT_PRICE_FAILURE_TTL_MS,
  );
  const staleMs = parsePositiveIntEnv(env, 'METRICS_STALE_MS', DEFAULT_STALE_MS);
  const gateTtlMs = parsePositiveIntEnv(env, 'METRICS_GATE_TTL_MS', DEFAULT_GATE_TTL_MS);
  const probeTtlMs = parsePositiveIntEnv(env, 'METRICS_PROBE_TTL_MS', DEFAULT_PROBE_TTL_MS);

  const priceRpcOverride = env.METRICS_PRICE_RPC_URL?.trim();
  const priceRpcOverrideUrls =
    priceRpcOverride === undefined || priceRpcOverride.length === 0
      ? undefined
      : validateHttpUrlList(priceRpcOverride, 'METRICS_PRICE_RPC_URL', production);

  let chainEntries: readonly ChainConfigEntry[];
  if (entries === undefined) {
    try {
      chainEntries = loadChainEntriesFromFile();
    } catch (error) {
      throw new MetricsApiConfigError(
        error instanceof Error ? error.message : 'config/chains.json is invalid',
      );
    }
  } else {
    chainEntries = entries;
  }
  if (chainEntries.length === 0) {
    throw new MetricsApiConfigError('config/chains.json must define at least one chain');
  }
  const chains: MetricsApiChain[] = chainEntries.map((entry) => ({
    chainId: entry.chainId,
    nativeUsdFeed:
      entry.chainId === NATIVE_FAMILY_CHAIN_ID &&
      entry.nativeUsdFeed !== null &&
      isAddress(entry.nativeUsdFeed)
        ? entry.nativeUsdFeed
        : null,
    rpcUrls: [...entry.rpc.public],
  }));
  const feedChain = chains.find((chain) => chain.chainId === NATIVE_FAMILY_CHAIN_ID);
  const priceRpcUrls =
    priceRpcOverrideUrls !== undefined ? priceRpcOverrideUrls : [...(feedChain?.rpcUrls ?? [])];
  if (priceRpcUrls.length === 0) {
    throw new MetricsApiConfigError(
      'no price RPC URL configured (set METRICS_PRICE_RPC_URL or config/chains.json)',
    );
  }
  const chainIds = new Set(chains.map((chain) => chain.chainId));

  return {
    apiHost,
    apiPort,
    apiToken,
    ...(apiTokenPrevious !== undefined ? { apiTokenPrevious } : {}),
    databaseUrl,
    dbPoolMax,
    dbConnectionTimeoutMs: DEFAULT_DB_CONNECTION_TIMEOUT_MS,
    maxInFlight,
    shutdownGraceMs,
    requestTimeoutMs,
    priceTtlMs,
    priceRetentionMs,
    priceFailureTtlMs,
    priceRpcUrls,
    staleMs,
    gateTtlMs,
    probeTtlMs,
    chains,
    chainIds,
  };
}

export function feedForChain(config: MetricsApiConfig): {
  chainId: number;
  nativeUsdFeed: Address | null;
} {
  const chain = config.chains.find((entry) => entry.chainId === NATIVE_FAMILY_CHAIN_ID);
  return {
    chainId: NATIVE_FAMILY_CHAIN_ID,
    nativeUsdFeed: chain?.nativeUsdFeed ?? null,
  };
}
