import { describe, expect, it } from 'vitest';

import { ConfigError, loadConfig } from '../src/config.ts';

const fullEnv = {
  DATABASE_URL: 'postgres://outrun:outrun@localhost:5433/outrun',
  RECOMPUTE_TOKEN: 'recompute-token',
};

describe('loadConfig', () => {
  it('throws ConfigError when DATABASE_URL is missing', () => {
    expect(() => loadConfig({})).toThrow(ConfigError);
  });

  it('throws ConfigError when RECOMPUTE_TOKEN is missing', () => {
    expect(() =>
      loadConfig({ DATABASE_URL: fullEnv.DATABASE_URL }),
    ).toThrow(ConfigError);
  });

  it('returns pinned defaults for the full environment set', () => {
    const config = loadConfig({ ...fullEnv });

    expect(config.databaseUrl).toBe(fullEnv.DATABASE_URL);
    expect(config.recomputeToken).toBe(fullEnv.RECOMPUTE_TOKEN);
    // numeric ascending, independent of chains.json key order
    expect(config.chains).toEqual([84532, 421614, 11155111]);
    expect(config.priceLaneMs).toBe(600000);
    expect(config.writeRate).toBe(500);
    expect(config.searchMaxPages).toBe(20);
    expect(config.recomputePort).toBe(4176);
  });

  it('honors explicit environment overrides over the defaults', () => {
    const config = loadConfig({
      ...fullEnv,
      PRICE_LANE_MS: '300000',
      WRITE_RATE: '250',
      SEARCH_MAX_PAGES: '5',
      RECOMPUTE_PORT: '4180',
    });

    expect(config.priceLaneMs).toBe(300000);
    expect(config.writeRate).toBe(250);
    expect(config.searchMaxPages).toBe(5);
    expect(config.recomputePort).toBe(4180);
  });
});
