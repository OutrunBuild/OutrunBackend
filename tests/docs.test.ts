// Documentation drift gates: documented commands and .env.example defaults
// must stay equal to the code they describe.
import { readFileSync } from 'node:fs';

import { describe, expect, it } from 'vitest';

import { loadConfig } from '../src/config.ts';
import { loadMetricsApiConfig } from '../src/metrics/api/config.ts';

const read = (path: string): string => readFileSync(new URL(`../${path}`, import.meta.url), 'utf8');

const packageJson = JSON.parse(read('package.json')) as { scripts: Record<string, string> };

// pnpm commands that are built in, not package.json scripts.
const PNPM_BUILT_INS = new Set([
  'add',
  'audit',
  'bin',
  'config',
  'dlx',
  'exec',
  'import',
  'init',
  'install',
  'link',
  'list',
  'ls',
  'node',
  'outdated',
  'pack',
  'patch',
  'patch-commit',
  'prune',
  'publish',
  'recursive',
  'remove',
  'root',
  'run',
  'setup',
  'store',
  'unlink',
  'why',
]);

describe('documented pnpm commands', () => {
  it('only names scripts that exist', () => {
    const missing: string[] = [];
    for (const doc of ['AGENTS.md', 'README.md']) {
      for (const line of read(doc).split('\n')) {
        if (!line.trimStart().startsWith('|')) continue;
        for (const match of line.matchAll(/`pnpm\s+([a-z][a-z0-9:_-]*)/g)) {
          const command = match[1]!;
          if (PNPM_BUILT_INS.has(command)) continue;
          if (!(command in packageJson.scripts)) missing.push(`${doc}: pnpm ${command}`);
        }
      }
    }
    expect(missing).toEqual([]);
  });
});

function parseEnvExample(path = '.env.example'): Map<string, string> {
  const values = new Map<string, string>();
  for (const line of read(path).split('\n')) {
    const match = /^\s*#?\s*([A-Z][A-Z0-9_]*)=(.*)$/.exec(line);
    if (match) values.set(match[1]!, match[2]!.trim());
  }
  return values;
}

describe('.env.example defaults', () => {
  it('matches the config defaults', () => {
    const example = parseEnvExample();
    const config = loadConfig({
      DATABASE_URL: 'postgres://example/outrun',
      RECOMPUTE_TOKEN: 'example-token',
      SUBGRAPH_URL_421614: 'https://example.invalid/421614',
      SUBGRAPH_URL_84532: 'https://example.invalid/84532',
      SUBGRAPH_URL_11155111: 'https://example.invalid/11155111',
    });
    const pairs: ReadonlyArray<readonly [string, string | number]> = [
      ['PRICE_LANE_MS', config.priceLaneMs],
      ['WRITE_RATE', config.writeRate],
      ['RECOMPUTE_TIMEOUT_MS', config.recomputeTimeoutMs],
      ['RECOMPUTE_HOST', config.recomputeHost],
      ['GRAPH_REQUEST_TIMEOUT_MS', config.graphRequestTimeoutMs],
      ['PRICE_SNAPSHOT_TTL_MS', config.priceSnapshotTtlMs],
      ['TREASURY_REVALUE_THRESHOLD_BPS', config.treasuryRevalueThresholdBps],
      ['TREASURY_TARGET_CYCLE_SECONDS', config.treasuryTargetCycleSeconds],
      ['RECONCILE_COVERAGE_DAYS', config.reconcileCoverageDays],
    ];
    for (const [key, value] of pairs) {
      expect(example.get(key), `.env.example ${key}`).toBe(String(value));
    }
  });

  it('matches the Metrics API config defaults', () => {
    const example = parseEnvExample('.env.metrics-api.example');
    const config = loadMetricsApiConfig({
      METRICS_API_TOKEN: 'example-token',
      METRICS_API_DATABASE_URL: 'postgres://example/outrun_ro',
    });
    const pairs: ReadonlyArray<readonly [string, string | number]> = [
      ['METRICS_API_HOST', config.apiHost],
      ['METRICS_API_PORT', config.apiPort],
      ['METRICS_API_DB_POOL_MAX', config.dbPoolMax],
      ['METRICS_API_MAX_IN_FLIGHT', config.maxInFlight],
      ['METRICS_API_SHUTDOWN_GRACE_MS', config.shutdownGraceMs],
      ['METRICS_API_REQUEST_TIMEOUT_MS', config.requestTimeoutMs],
      ['METRICS_PRICE_TTL_MS', config.priceTtlMs],
      ['METRICS_PRICE_RETENTION_MS', config.priceRetentionMs],
      ['METRICS_PRICE_FAILURE_TTL_MS', config.priceFailureTtlMs],
      ['METRICS_STALE_MS', config.staleMs],
      ['METRICS_GATE_TTL_MS', config.gateTtlMs],
      ['METRICS_PROBE_TTL_MS', config.probeTtlMs],
    ];
    for (const [key, value] of pairs) {
      expect(example.get(key), `.env.metrics-api.example ${key}`).toBe(String(value));
    }
  });
});

describe('agent context budget', () => {
  it('keeps AGENTS.md within 16 KiB', () => {
    expect(Buffer.byteLength(read('AGENTS.md'), 'utf8')).toBeLessThanOrEqual(16 * 1024);
  });
});
