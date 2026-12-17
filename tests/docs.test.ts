// Documentation drift gates: documented commands, .env.example defaults, and
// coverage thresholds must stay equal to the code they describe.
import { readFileSync } from 'node:fs';

import { describe, expect, it } from 'vitest';

import { loadConfig } from '../src/config.ts';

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

function parseEnvExample(): Map<string, string> {
  const values = new Map<string, string>();
  for (const line of read('.env.example').split('\n')) {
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
});

const GLOBAL_THRESHOLDS = {
  lines: '88.44',
  functions: '88.65',
  branches: '78.27',
  statements: '86.11',
} as const;

describe('documented coverage thresholds', () => {
  const vitestConfig = read('vitest.config.ts');

  it('matches the global thresholds in the config', () => {
    for (const [key, value] of Object.entries(GLOBAL_THRESHOLDS)) {
      expect(vitestConfig, `vitest.config.ts ${key}`).toContain(`${key}: ${value}`);
      for (const doc of ['AGENTS.md', 'docs/spec.md']) {
        const pattern = new RegExp(`${key}[^0-9]{0,4}${value.replace('.', '\\.')}`);
        expect(read(doc), `${doc} ${key}`).toMatch(pattern);
      }
    }
  });

  it('pins the derive.ts override', () => {
    expect(vitestConfig).toContain("'src/metrics/derive.ts'");
    expect(vitestConfig).toContain('lines: 95');
    expect(vitestConfig).toContain('functions: 95');
    for (const doc of ['AGENTS.md', 'docs/spec.md']) {
      expect(read(doc), doc).toContain('lines/functions 95');
    }
  });
});

describe('agent context budget', () => {
  it('keeps AGENTS.md within 16 KiB', () => {
    expect(Buffer.byteLength(read('AGENTS.md'), 'utf8')).toBeLessThanOrEqual(16 * 1024);
  });
});
