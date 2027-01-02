import { describe, expect, it } from 'vitest';

import type { ChainConfigEntry } from '../../src/config.ts';
import { readChainEntries } from '../../src/runtime.ts';
import {
  DEFAULT_DB_POOL_MAX,
  DEFAULT_GATE_TTL_MS,
  DEFAULT_MAX_IN_FLIGHT,
  DEFAULT_PRICE_FAILURE_TTL_MS,
  DEFAULT_PRICE_RETENTION_MS,
  DEFAULT_PRICE_TTL_MS,
  DEFAULT_PROBE_TTL_MS,
  DEFAULT_REQUEST_TIMEOUT_MS,
  DEFAULT_STALE_MS,
  loadMetricsApiConfig,
  MetricsApiConfigError,
} from '../../src/metrics/api/config.ts';
import { METRICS_API_PORT } from '../../src/metrics/api/contract.ts';

const entries = readChainEntries();

function env(
  overrides: Record<string, string | undefined> = {},
): Record<string, string | undefined> {
  return {
    METRICS_API_TOKEN: 'token',
    METRICS_API_DATABASE_URL: 'postgres:///outrun_ro?host=/var/run/postgresql',
    ...overrides,
  };
}

describe('metrics api config', () => {
  it('applies the documented defaults', () => {
    const config = loadMetricsApiConfig(env(), entries);
    expect(config.apiHost).toBe('127.0.0.1');
    expect(config.apiPort).toBe(METRICS_API_PORT);
    expect(config.dbPoolMax).toBe(DEFAULT_DB_POOL_MAX);
    expect(config.maxInFlight).toBe(DEFAULT_MAX_IN_FLIGHT);
    expect(config.requestTimeoutMs).toBe(DEFAULT_REQUEST_TIMEOUT_MS);
    expect(config.priceTtlMs).toBe(DEFAULT_PRICE_TTL_MS);
    expect(config.priceRetentionMs).toBe(DEFAULT_PRICE_RETENTION_MS);
    expect(config.priceFailureTtlMs).toBe(DEFAULT_PRICE_FAILURE_TTL_MS);
    expect(config.staleMs).toBe(DEFAULT_STALE_MS);
    expect(config.gateTtlMs).toBe(DEFAULT_GATE_TTL_MS);
    expect(config.probeTtlMs).toBe(DEFAULT_PROBE_TTL_MS);
    expect([...config.chainIds].sort((a, b) => a - b)).toEqual(
      entries.map((entry) => entry.chainId).sort((a, b) => a - b),
    );
    expect(config.priceRpcUrls.length).toBeGreaterThan(0);
  });

  it('requires a token and a dedicated read-only database URL', () => {
    expect(() => loadMetricsApiConfig(env({ METRICS_API_TOKEN: '' }), entries)).toThrow(
      MetricsApiConfigError,
    );
    expect(() => loadMetricsApiConfig(env({ METRICS_API_DATABASE_URL: '' }), entries)).toThrow(
      MetricsApiConfigError,
    );
  });

  it('enforces production token strength and rejects the worker write URL', () => {
    expect(() =>
      loadMetricsApiConfig(env({ NODE_ENV: 'production', METRICS_API_TOKEN: 'short' }), entries),
    ).toThrow(MetricsApiConfigError);
    const databaseUrl = 'postgres:///outrun_ro?host=/var/run/postgresql';
    expect(() =>
      loadMetricsApiConfig(
        env({
          NODE_ENV: 'production',
          METRICS_API_TOKEN: 'x'.repeat(32),
          DATABASE_URL: databaseUrl,
        }),
        entries,
      ),
    ).toThrow(MetricsApiConfigError);
  });

  it('accepts a previous token for rotation and validates the RPC override list', () => {
    const config = loadMetricsApiConfig(
      env({
        METRICS_API_TOKEN_PREVIOUS: 'previous-token',
        METRICS_PRICE_RPC_URL: 'https://rpc.example, https://rpc2.example',
      }),
      entries,
    );
    expect(config.apiTokenPrevious).toBe('previous-token');
    expect(config.priceRpcUrls).toEqual(['https://rpc.example', 'https://rpc2.example']);
    expect(() =>
      loadMetricsApiConfig(env({ METRICS_PRICE_RPC_URL: 'not a url' }), entries),
    ).toThrow(MetricsApiConfigError);
    expect(() =>
      loadMetricsApiConfig(env({ METRICS_PRICE_RPC_URL: 'https://rpc.example, bad' }), entries),
    ).toThrow(MetricsApiConfigError);
    expect(() => loadMetricsApiConfig(env({ METRICS_PRICE_RPC_URL: ',' }), entries)).toThrow(
      MetricsApiConfigError,
    );
    expect(() =>
      loadMetricsApiConfig(
        env({
          NODE_ENV: 'production',
          METRICS_API_TOKEN: 'x'.repeat(32),
          METRICS_PRICE_RPC_URL: 'http://rpc.example',
        }),
        entries,
      ),
    ).toThrow(MetricsApiConfigError);
  });

  it('rejects invalid numeric env values', () => {
    expect(() => loadMetricsApiConfig(env({ METRICS_API_DB_POOL_MAX: 'abc' }), entries)).toThrow(
      MetricsApiConfigError,
    );
    expect(() =>
      loadMetricsApiConfig(env({ METRICS_API_REQUEST_TIMEOUT_MS: '1000' }), entries),
    ).toThrow(MetricsApiConfigError);
  });

  it('accepts explicit chain entries and drops non-feed chains', () => {
    const minimal: ChainConfigEntry[] = [
      {
        ...entries[0]!,
        chainId: 421614,
        nativeUsdFeed: null,
      },
    ];
    const config = loadMetricsApiConfig(
      env({ METRICS_PRICE_RPC_URL: 'https://rpc.example' }),
      minimal,
    );
    expect(config.chains).toHaveLength(1);
    expect(config.chains[0]?.nativeUsdFeed).toBeNull();
  });
});
