import { Pool } from 'pg';
import { beforeAll, describe, expect, it } from 'vitest';

import { loadConfig } from '../../src/config.ts';
import { health, renderHealthReport } from '../../src/health.ts';
import { createDirtyStore } from '../../src/ingest/dirty.ts';
import type { GraphReader, VersePage } from '../../src/ingest/graph.ts';
import { beatHeartbeat, createWatermarkStore } from '../../src/ingest/watermark.ts';
import type { PriceGraphReader } from '../../src/lanes/price.ts';
import { RECONCILE_LANE_ID } from '../../src/lanes/reconcile.ts';
import { startWorker } from '../../src/worker.ts';
import {
  CHAIN_A,
  CHAIN_B,
  CHAIN_C,
  E18,
  silentLogger,
  databaseUrl,
  FakeIndexer,
  waitFor,
  verse,
  insertFromVerse,
  reconcileNote,
  setupWorld,
} from '../helpers/reconcile-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('reconcile lane: report', () => {
  let pool: Pool;
  const getPool = useDbSuite([
    'verse_metrics',
    'verse_totals',
    'verse_volume_hour',
    'hour_bucket_state',
    'sync_state',
    'threshold_state',
    'dirty',
    'service_heartbeat',
    'rollup_apr_state',
  ]);
  beforeAll(() => {
    pool = getPool();
  });

  it('marks a chain failure partial, reports it, and exposes it through health', async () => {
    const graphRow = verse({ chainId: CHAIN_A, verseId: 16n, normal: 2n * E18 });
    const world = await setupWorld([graphRow], {
      failChains: new Set([CHAIN_B]),
      omniLimit: 0,
    });
    try {
      await insertFromVerse(pool, graphRow, {
        treasuryAssets: { UUSD: '1' },
        treasuryUsd: '1.000000',
      });
      const result = await world.run();
      expect(result.partial).toBe(true);
      expect(result.errors).toBeGreaterThan(0);
      const note = await reconcileNote(pool);
      expect(note?.partial).toBe(true);
      expect(note?.partialChains).toEqual([CHAIN_B]);
      expect(note?.chains.find((chain) => chain.chainId === CHAIN_B)?.partial).toBe(true);

      const report = await health({ pool, config: { chains: [CHAIN_A, CHAIN_B, CHAIN_C] } });
      expect(report.reconcile).toMatchObject({
        partial: true,
        partialChains: [CHAIN_B],
        fixed: 0,
        mismatched: 0,
      });
      expect(report.reconcile.errors).toBeGreaterThan(0);
      expect(report.reconcile.lastRunAt).not.toBeNull();
    } finally {
      await world.pool.end();
    }
  });

  it('parses a clean reconcile report through health', async () => {
    const graphRow = verse({ chainId: CHAIN_A, verseId: 17n, normal: 1n * E18 });
    const world = await setupWorld([graphRow], { omniLimit: 0 });
    try {
      await insertFromVerse(pool, graphRow, {
        treasuryAssets: { UUSD: '1' },
        treasuryUsd: '1.000000',
      });
      await world.run();
      const report = await health({ pool, config: { chains: [CHAIN_A, CHAIN_B, CHAIN_C] } });
      expect(report.reconcile).toMatchObject({
        fixed: 0,
        mismatched: 0,
        missing: 0,
        dormantCandidates: 0,
        coverageDays: 1,
        errors: 0,
        partial: false,
        partialChains: [],
      });
      expect(typeof report.reconcile.lastRunAt).toBe('string');

      // The CLI serialization path must carry every reconcile field.
      const rendered = JSON.parse(renderHealthReport(report)) as {
        reconcile: Record<string, unknown>;
      };
      expect(typeof rendered.reconcile.lastRunAt).toBe('string');
      for (const field of [
        'fixed',
        'mismatched',
        'missing',
        'dormantCandidates',
        'coverageDays',
        'errors',
        'partial',
        'partialChains',
      ]) {
        expect(rendered.reconcile, `reconcile.${field}`).toHaveProperty(field);
      }
      expect(rendered.reconcile.partial).toBe(false);
      expect(rendered.reconcile.coverageDays).toBe(1);
    } finally {
      await world.pool.end();
    }
  });

  it('treats a structurally invalid (but valid JSON) reconcile note as partial', async () => {
    for (const note of ['[]', '"scalar"', '42', 'null']) {
      await beatHeartbeat(pool, { id: RECONCILE_LANE_ID, note });
      const report = await health({ pool, config: { chains: [CHAIN_A, CHAIN_B, CHAIN_C] } });
      expect(report.reconcile.partial, note).toBe(true);
      expect(report.reconcile.errors, note).toBe(1);
      expect(report.reconcile.fixed, note).toBe(0);
    }
  });

  it('records a partial reconcile round on the worker lane status', async () => {
    const indexer = await FakeIndexer.start();
    const config = loadConfig({
      DATABASE_URL: databaseUrl,
      RECOMPUTE_TOKEN: 'test-token',
      SUBGRAPH_URL_421614: indexer.url,
      SUBGRAPH_URL_84532: indexer.url,
      SUBGRAPH_URL_11155111: indexer.url,
    });
    const idleReader: GraphReader = {
      async *fetchChangedVerses(): AsyncGenerator<VersePage, void, unknown> {},
      async fetchVersesByIds() {
        return { verses: [], headBlock: 0n };
      },
    };
    const idlePriceReader: PriceGraphReader = {
      async fetchHourBuckets() {
        return [];
      },
      async fetchMainPools() {
        return new Map();
      },
    };
    let reconcileCalls = 0;
    const worker = startWorker({
      config,
      pool,
      structure: {
        reader: idleReader,
        watermark: createWatermarkStore(pool),
        dirty: createDirtyStore(pool),
        ports: {
          async readThresholds() {
            return new Map<string, bigint | null>();
          },
          async readTotalSupplies() {
            return new Map<string, bigint | null>();
          },
          async readUAssetDecimals() {
            return new Map<string, number | null>();
          },
        },
      },
      priceReader: idlePriceReader,
      treasury: {
        balances: {
          async readBalances() {
            return new Map<string, bigint | null>();
          },
        },
        governors: {
          async resolveGovernor() {
            return null;
          },
          async resolveGovernors() {
            return { resolved: new Map(), failed: 0 };
          },
        },
        prices: () => ({}),
      },
      logger: silentLogger,
      reconcile: async () => {
        reconcileCalls += 1;
        return reconcileCalls === 1
          ? { fixed: 0, mismatched: 0, errors: 2, partial: true }
          : { fixed: 0, mismatched: 0, errors: 0, partial: false, skipped: true };
      },
      recomputePort: false,
      intervals: {
        structure: 3_600_000,
        price: 3_600_000,
        rollup: 3_600_000,
        treasury: 3_600_000,
        reconcile: 10,
      },
      heartbeatMs: 3_600_000,
    });
    try {
      await worker.start();
      await waitFor(() => worker.status().lanes.reconcile.runs >= 2);
      // The skipped round must not erase the previous round's partial flag.
      expect(reconcileCalls).toBeGreaterThanOrEqual(2);
      expect(worker.status().lanes.reconcile.lastError).toContain('reconcile partial');
    } finally {
      await worker.stop();
      await indexer.close();
    }
  });
});
