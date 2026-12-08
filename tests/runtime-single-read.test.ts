// The runtime assembly must read config/chains.json exactly once: loadConfig
// returns the parsed manifest and createRuntime reuses it. A second read would
// reopen the TOCTOU window between two parses of a mutable deployment file.
import { pino } from 'pino';
import { describe, expect, it, vi } from 'vitest';

const { chainsJsonReads } = vi.hoisted(() => ({ chainsJsonReads: { value: 0 } }));

vi.mock('node:fs', async (importOriginal) => {
  const actual = await importOriginal<typeof import('node:fs')>();
  const actualReadFileSync = actual.readFileSync as (path: unknown, ...args: unknown[]) => unknown;
  return {
    ...actual,
    readFileSync: ((path: unknown, ...args: unknown[]) => {
      if (String(path).endsWith('config/chains.json')) chainsJsonReads.value += 1;
      return actualReadFileSync(path, ...args);
    }) as typeof actual.readFileSync,
  };
});

import { createRuntime, readChainEntries } from '../src/runtime.ts';

const silentLogger = pino({ level: 'silent' });

describe('createRuntime manifest snapshot', () => {
  it('reads config/chains.json exactly once and reuses the parsed manifest', async () => {
    const manifest = readChainEntries();
    const env: Record<string, string> = {
      DATABASE_URL: 'postgres:///unused?host=/var/run/postgresql',
      RECOMPUTE_TOKEN: ['unit', 'test', 'token'].join('-'),
    };
    for (const entry of manifest) {
      env[`SUBGRAPH_URL_${entry.chainId}`] = `https://example.invalid/${entry.chainId}`;
    }

    // readChainEntries() above is the test's own fixture read; the assertion
    // covers only what createRuntime does.
    chainsJsonReads.value = 0;
    const runtime = createRuntime(env, { logger: silentLogger });
    try {
      expect(chainsJsonReads.value).toBe(1);
      expect(runtime.config.chains).toEqual(
        manifest.map((entry) => entry.chainId).sort((a, b) => a - b),
      );
    } finally {
      await runtime.pool.end();
    }
  });
});
