import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';

import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import {
  checkCandleStreamBoundary,
  checkCrossRepo,
  checkLaneImports,
  checkMigrations,
  checkNumeric,
} from '../scripts/check-invariants.ts';

let root: string;

beforeEach(() => {
  root = mkdtempSync(join(tmpdir(), 'outrun-invariants-'));
});

afterEach(() => {
  rmSync(root, { recursive: true, force: true });
});

function write(relativePath: string, content: string): void {
  const path = join(root, relativePath);
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, content);
}

describe('checkNumeric', () => {
  it('flags Number/parseFloat on money and verse identifiers', () => {
    write('src/lane.ts', 'const a = Number(verseId);\nconst b = parseFloat(amount);\n');
    expect(checkNumeric(root)).toHaveLength(2);
  });

  it('allows counts, chain ids, timestamps, and token decimals', () => {
    write(
      'src/lane.ts',
      [
        'const a = Number(chainId);',
        'const b = Number(row.total);',
        'const c = Number(entry.result);',
        'const d = Number(updatedAt);',
        '',
      ].join('\n'),
    );
    expect(checkNumeric(root)).toEqual([]);
  });
});

describe('checkCandleStreamBoundary', () => {
  it('flags DB/RPC imports in the stream process and allows pure modules', () => {
    write(
      'src/candles/stream-server.ts',
      "import type { Pool } from 'pg';\nimport { store } from './store.ts';\n",
    );
    write(
      'src/candle-stream.ts',
      "import { createCandleStreamServer } from './candles/stream-server.ts';\n",
    );
    expect(checkCandleStreamBoundary(root).join('\n')).toContain('store.ts');
    write(
      'src/candles/stream-server.ts',
      "import type { Pool } from 'pg';\nimport { createCandleIpcServer } from './ipc.ts';\n",
    );
    expect(checkCandleStreamBoundary(root)).toEqual([]);
  });
});

describe('checkMigrations', () => {
  it('creates the manifest and accepts an unchanged tree', () => {
    write('migrations/001_init.sql', 'select 1;');
    expect(checkMigrations(root, true).problems).toEqual([]);
    expect(checkMigrations(root, false).problems).toEqual([]);
  });

  it('fails when an applied migration changes', () => {
    write('migrations/001_init.sql', 'select 1;');
    checkMigrations(root, true);
    write('migrations/001_init.sql', 'select 2;');
    expect(checkMigrations(root, false).problems.join('\n')).toContain('changed');
  });

  it('fails when a new migration is not recorded, and update appends it', () => {
    write('migrations/001_init.sql', 'select 1;');
    checkMigrations(root, true);
    write('migrations/002_new.sql', 'select 2;');
    expect(checkMigrations(root, false).problems.join('\n')).toContain('not recorded');
    expect(checkMigrations(root, true).problems).toEqual([]);
    expect(checkMigrations(root, false).problems).toEqual([]);
  });

  it('fails when a recorded migration is deleted', () => {
    write('migrations/001_init.sql', 'select 1;');
    checkMigrations(root, true);
    rmSync(join(root, 'migrations/001_init.sql'));
    expect(checkMigrations(root, false).problems.join('\n')).toContain('missing');
  });

  it('rejects inserting a migration before an applied one', () => {
    write('migrations/001_init.sql', 'select 1;');
    checkMigrations(root, true);
    write('migrations/000_before.sql', 'select 0;');
    expect(checkMigrations(root, true).problems.join('\n')).toContain('order');
  });
});

describe('checkLaneImports', () => {
  it('flags a value import from another lane', () => {
    write('src/lanes/price/a.ts', "import { x } from '../structure/b.ts';\n");
    write('src/lanes/structure/b.ts', 'export const x = 1;\n');
    expect(checkLaneImports(root).join('\n')).toContain('structure');
  });

  it('allows type-only and shared imports', () => {
    write(
      'src/lanes/price/a.ts',
      [
        "import type { X } from '../structure/types.ts';",
        "import { dirty } from '../../ingest/dirty.ts';",
        '',
      ].join('\n'),
    );
    write('src/lanes/structure/types.ts', 'export type X = 1;\n');
    write('src/ingest/dirty.ts', 'export const dirty = 1;\n');
    expect(checkLaneImports(root)).toEqual([]);
  });

  it('allows imports inside the same lane', () => {
    write('src/lanes/price/a.ts', "import { b } from './b.ts';\n");
    write('src/lanes/price/b.ts', 'export const b = 1;\n');
    expect(checkLaneImports(root)).toEqual([]);
  });
});

describe('checkCrossRepo', () => {
  const backend = {
    chains: {
      '1': {
        contracts: { A: '0xAa' },
        treasuryWhitelist: [{ symbol: 'UUSD', address: '0xAa' }],
      },
    },
  };

  function setupFrontend(chainIds: string, contracts: Record<string, string>): void {
    write('config/chains.json', JSON.stringify(backend));
    write(
      'OutrunDapp/lib/web3/chain-ids.ts',
      `export const TESTNET_CHAIN_IDS = [${chainIds}] as const;\n`,
    );
    write('OutrunDapp/lib/web3/chains.ts', "export { TESTNET_CHAIN_IDS } from './chain-ids';\n");
    write('OutrunDapp/deployments/1.json', JSON.stringify({ chainId: 1, contracts }));
    for (const name of [
      'recompute.json',
      'heartbeat-note.json',
      'schema.json',
      'account-api.json',
      'metrics-api.json',
    ]) {
      write(`contracts/${name}`, '{"fixture":true}');
      write(`OutrunDapp/contracts/outrun-backend/${name}`, '{"fixture":true}');
    }
  }

  it('passes when chain ids and addresses agree', () => {
    setupFrontend('1', { A: '0xaa' });
    expect(checkCrossRepo(root, join(root, 'OutrunDapp'))).toEqual({
      skipped: false,
      problems: [],
    });
  });

  it('flags an address mismatch', () => {
    setupFrontend('1', { A: '0xbb' });
    expect(checkCrossRepo(root, join(root, 'OutrunDapp')).problems.join('\n')).toContain(
      'address differs',
    );
  });

  it('flags a chain id mismatch', () => {
    setupFrontend('2', { A: '0xaa' });
    expect(checkCrossRepo(root, join(root, 'OutrunDapp')).problems.join('\n')).toContain(
      'chain ids differ',
    );
  });

  it('skips when the sibling checkout is absent', () => {
    expect(checkCrossRepo(root, join(root, 'OutrunDapp'))).toEqual({
      skipped: true,
      problems: [],
    });
  });

  it('flags a drifted vendored contract fixture', () => {
    setupFrontend('1', { A: '0xaa' });
    write('OutrunDapp/contracts/outrun-backend/recompute.json', '{"fixture":false}');
    expect(checkCrossRepo(root, join(root, 'OutrunDapp')).problems.join('\n')).toContain('differs');
  });
});
