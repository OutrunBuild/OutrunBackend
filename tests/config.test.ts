import { describe, expect, it } from 'vitest';

import { ConfigError, loadConfig, parseChainsConfig } from '../src/config.ts';

function captureConfigError(load: () => unknown): ConfigError | null {
  try {
    load();
    return null;
  } catch (error) {
    expect(error).toBeInstanceOf(ConfigError);
    return error as ConfigError;
  }
}

const fullEnv = {
  DATABASE_URL: 'postgres://outrun:outrun@localhost:5433/outrun',
  RECOMPUTE_TOKEN: 'recompute-token',
  SUBGRAPH_URL_421614: 'https://api.thegraph.com/subgraphs/name/outrun-arb-sepolia',
  SUBGRAPH_URL_84532: 'https://api.thegraph.com/subgraphs/name/outrun-base-sepolia',
  SUBGRAPH_URL_11155111: 'https://api.thegraph.com/subgraphs/name/outrun-eth-sepolia',
};

describe('loadConfig', () => {
  it('throws ConfigError when DATABASE_URL is missing', () => {
    expect(() => loadConfig({})).toThrow(ConfigError);
  });

  it('throws ConfigError when RECOMPUTE_TOKEN is missing', () => {
    expect(() => loadConfig({ DATABASE_URL: fullEnv.DATABASE_URL })).toThrow(ConfigError);
  });

  it('rejects a short or placeholder token in production', () => {
    expect(() => loadConfig({ ...fullEnv, NODE_ENV: 'production' })).toThrow(ConfigError);
    expect(() =>
      loadConfig({ ...fullEnv, NODE_ENV: 'production', RECOMPUTE_TOKEN: 'x'.repeat(32) }),
    ).not.toThrow();
    expect(() => loadConfig({ ...fullEnv, NODE_ENV: 'development' })).not.toThrow();
  });

  it('returns pinned defaults for the full environment set', () => {
    const config = loadConfig({ ...fullEnv });

    expect(config.databaseUrl).toBe(fullEnv.DATABASE_URL);
    expect(config.recomputeToken).toBe(fullEnv.RECOMPUTE_TOKEN);
    // numeric ascending, independent of chains.json key order
    expect(config.chains).toEqual([84532, 421614, 11155111]);
    expect(config.priceLaneMs).toBe(600000);
    expect(config.writeRate).toBe(2000);
    expect(config.treasuryRevalueThresholdBps).toBe(300);
    expect(config.treasuryTargetCycleSeconds).toBe(3600);
    expect(config.reconcileCoverageDays).toBe(30);
    expect(config.subgraphUrls).toEqual({
      421614: fullEnv.SUBGRAPH_URL_421614,
      84532: fullEnv.SUBGRAPH_URL_84532,
      11155111: fullEnv.SUBGRAPH_URL_11155111,
    });
    // Per-chain subset: only the three uAssets exist on this testnet set.
    for (const chainId of [421614, 84532, 11155111]) {
      expect(config.treasuryWhitelist[chainId]?.map((entry) => entry.symbol)).toEqual([
        'UUSD',
        'UETH',
        'UBNB',
      ]);
      expect(config.treasuryWhitelist[chainId]?.map((entry) => entry.decimals)).toEqual([
        18, 18, 18,
      ]);
      // UBNB is BNB-priced; no BNB feed exists on this chain set, so it stays unpriced.
      expect(config.treasuryWhitelist[chainId]?.map((entry) => entry.priceFamily)).toEqual([
        'uusd',
        'native',
        'bnb',
      ]);
    }
  });

  it('throws ConfigError listing every chain without a subgraph endpoint', () => {
    // config/chains.json ships empty-string placeholders, so omitting the env
    // keys must fail validation per chain.
    const error = captureConfigError(() =>
      loadConfig({
        DATABASE_URL: fullEnv.DATABASE_URL,
        RECOMPUTE_TOKEN: fullEnv.RECOMPUTE_TOKEN,
      }),
    );
    expect(error).not.toBeNull();
    expect(error?.message).toContain('SUBGRAPH_URL_421614');
    expect(error?.message).toContain('SUBGRAPH_URL_84532');
    expect(error?.message).toContain('SUBGRAPH_URL_11155111');
  });

  it('throws ConfigError when only some chains resolve endpoints', () => {
    const error = captureConfigError(() =>
      loadConfig({
        ...fullEnv,
        SUBGRAPH_URL_84532: '',
      }),
    );
    expect(error).not.toBeNull();
    expect(error?.message).toContain('SUBGRAPH_URL_84532');
    expect(error?.message).not.toContain('SUBGRAPH_URL_421614');
  });

  it('rejects a subgraph endpoint that is not a URL', () => {
    const error = captureConfigError(() =>
      loadConfig({ ...fullEnv, SUBGRAPH_URL_11155111: 'not a url' }),
    );
    expect(error).toBeInstanceOf(ConfigError);
  });

  it('honors explicit environment overrides over the defaults', () => {
    const config = loadConfig({
      ...fullEnv,
      PRICE_LANE_MS: '300000',
      WRITE_RATE: '250',
      TREASURY_REVALUE_THRESHOLD_BPS: '250',
      TREASURY_TARGET_CYCLE_SECONDS: '7200',
      RECONCILE_COVERAGE_DAYS: '7',
    });

    expect(config.priceLaneMs).toBe(300000);
    expect(config.writeRate).toBe(250);
    expect(config.treasuryRevalueThresholdBps).toBe(250);
    expect(config.treasuryTargetCycleSeconds).toBe(7200);
    expect(config.reconcileCoverageDays).toBe(7);
  });

  it('rejects a non-positive reconcile coverage window at load', () => {
    for (const value of ['0', '-3']) {
      expect(() => loadConfig({ ...fullEnv, RECONCILE_COVERAGE_DAYS: value })).toThrow(ConfigError);
    }
  });

  it('rejects a non-positive treasury target cycle at load', () => {
    for (const value of ['0', '-3600']) {
      expect(() => loadConfig({ ...fullEnv, TREASURY_TARGET_CYCLE_SECONDS: value })).toThrow(
        ConfigError,
      );
    }
  });

  it('rejects a negative treasury revaluation threshold at load', () => {
    expect(() => loadConfig({ ...fullEnv, TREASURY_REVALUE_THRESHOLD_BPS: '-1' })).toThrow(
      ConfigError,
    );
  });

  it('defaults the recompute bind host to loopback', () => {
    const config = loadConfig({ ...fullEnv });

    expect(config.recomputeHost).toBe('127.0.0.1');
  });

  it('accepts an explicit recompute bind host', () => {
    const config = loadConfig({ ...fullEnv, RECOMPUTE_HOST: '0.0.0.0' });

    expect(config.recomputeHost).toBe('0.0.0.0');
  });
});

describe('parseChainsConfig', () => {
  const ZERO_ADDRESS = '0x0000000000000000000000000000000000000000';

  function chainEntry(overrides: Record<string, unknown> = {}): Record<string, unknown> {
    return {
      chainId: 421614,
      name: 'Arbitrum Sepolia',
      environment: 'testnet',
      rpc: { public: ['https://rpc.example'] },
      subgraphUrl: '',
      contracts: { MemeverseLauncher: '0x1111111111111111111111111111111111111111' },
      treasuryWhitelist: [],
      ...overrides,
    };
  }

  function chainsDocument(entry: Record<string, unknown>): unknown {
    return { chains: { '421614': entry } };
  }

  it('rejects an empty chains map', () => {
    // An empty manifest starts every lane with no chain to maintain and still
    // reports the worker as healthy; fail at the parse boundary instead.
    const error = captureConfigError(() => parseChainsConfig({ chains: {} }));
    expect(error).not.toBeNull();
    expect(error?.message).toContain('chains: chains must not be empty');
  });

  it('rejects a zero address in contracts', () => {
    const error = captureConfigError(() =>
      parseChainsConfig(
        chainsDocument(chainEntry({ contracts: { MemeverseLauncher: ZERO_ADDRESS } })),
      ),
    );
    expect(error).not.toBeNull();
    expect(error?.message).toContain('zero address is not a valid target');
  });

  it('rejects a zero treasury whitelist address', () => {
    const error = captureConfigError(() =>
      parseChainsConfig(
        chainsDocument(
          chainEntry({
            treasuryWhitelist: [
              { symbol: 'UUSD', address: ZERO_ADDRESS, decimals: 18, priceFamily: 'uusd' },
            ],
          }),
        ),
      ),
    );
    expect(error).not.toBeNull();
    expect(error?.message).toContain('zero address is not a valid target');
  });

  it('rejects a zero native usd feed', () => {
    const error = captureConfigError(() =>
      parseChainsConfig(chainsDocument(chainEntry({ nativeUsdFeed: ZERO_ADDRESS }))),
    );
    expect(error).not.toBeNull();
    expect(error?.message).toContain('zero address is not a valid target');
  });

  it('still accepts a null native usd feed', () => {
    expect(() =>
      parseChainsConfig(chainsDocument(chainEntry({ nativeUsdFeed: null }))),
    ).not.toThrow();
  });

  it('rejects a non-canonical chain key even when Number(key) matches', () => {
    const error = captureConfigError(() =>
      parseChainsConfig({ chains: { '0421614': chainEntry() } }),
    );
    expect(error).not.toBeNull();
    expect(error?.message).toContain('key/chainId mismatch');
  });

  it('rejects duplicate chain ids in a pre-parsed manifest', () => {
    const entry = parseChainsConfig(chainsDocument(chainEntry()))[0]!;
    const error = captureConfigError(() => loadConfig({ ...fullEnv }, [entry, entry]));
    expect(error).not.toBeNull();
    expect(error?.message).toContain('duplicate chainId');
  });
});
