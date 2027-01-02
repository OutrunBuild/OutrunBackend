import { Pool } from 'pg';
import { afterEach, beforeAll, describe, expect, it } from 'vitest';
import { probeIndexerReadiness } from '../../src/lanes/structure.ts';
import { invalidateIndexerReadiness } from '../../src/lanes/structure/readiness.ts';
import {
  CHAIN_A,
  CHAIN_B,
  UUSD,
  LAUNCHER_A,
  E18,
  fakeVerse,
  databaseUrl,
  openServers,
  setupWorld,
  metricsRow,
  dirtyRows,
  thresholdRows,
  metricsCount,
  syncStateCount,
  setThreshold,
} from '../helpers/structure-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('structure lane: readiness', () => {
  let pool: Pool;
  const getPool = useDbSuite([
    'verse_metrics',
    'verse_totals',
    'sync_state',
    'threshold_state',
    'dirty',
    'service_heartbeat',
  ]);
  beforeAll(() => {
    pool = getPool();
  });

  it('writes nothing when the indexer lacks lastActivityAt (probe errors)', async () => {
    const world = await setupWorld([
      fakeVerse({ chainId: CHAIN_A, verseId: 7n, ts: 1_700_000_100n, normal: 10n * E18 }),
    ]);
    setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
    world.graphA.mode = 'probe-error';
    try {
      // The round writes nothing, but it is not a clean round: the unready
      // chain travels back to the worker, which keeps it as the lane's error.
      const result = await world.run();
      expect(result).toEqual({
        scanned: 0,
        written: 0,
        notReady: [
          {
            chainId: CHAIN_A,
            reason:
              'indexer lacks lastActivityAt/totalLeveragedDebt/totalCreditInterest: Cannot query field `lastActivityAt` on type `Verse`',
          },
        ],
      });
      // The unready chain is skipped, not the round: the other chains still run
      // their own steps, but nothing reads or writes for CHAIN_A.
      expect(await metricsCount(pool)).toBe(0);
      expect(await syncStateCount(pool)).toBe(0);
      expect(await thresholdRows(pool)).toEqual([]);
      expect(await dirtyRows(pool)).toEqual([]);
      expect(world.rpc.calls.flat().map((call) => call.to)).not.toContain(LAUNCHER_A.toLowerCase());
    } finally {
      await world.pool.end();
    }
  });

  it('writes nothing when the newest verse still reports lastActivityAt = 0', async () => {
    const world = await setupWorld([
      fakeVerse({ chainId: CHAIN_A, verseId: 7n, ts: 1_700_000_100n, normal: 10n * E18 }),
    ]);
    world.graphA.mode = 'probe-zeros';
    try {
      const result = await world.run();
      expect(result).toEqual({
        scanned: 0,
        written: 0,
        notReady: [
          {
            chainId: CHAIN_A,
            reason: 'newest verse still reports lastActivityAt = 0 (indexer backfill incomplete)',
          },
        ],
      });
      expect(await metricsCount(pool)).toBe(0);
      expect(await syncStateCount(pool)).toBe(0);
      expect(await thresholdRows(pool)).toEqual([]);
      expect(await dirtyRows(pool)).toEqual([]);
    } finally {
      await world.pool.end();
    }
  });

  it('writes nothing when the indexer lacks totalLeveragedDebt', async () => {
    const world = await setupWorld([
      fakeVerse({ chainId: CHAIN_A, verseId: 7n, ts: 1_700_000_100n, normal: 10n * E18 }),
    ]);
    world.graphA.mode = 'probe-no-debt';
    try {
      // The probe names the missing field, so the deploy order (subgraph, then
      // worker) is enforced before any lane query would fail on it.
      expect(await probeIndexerReadiness(world.graphA.url, 1_000)).toContain('totalLeveragedDebt');
      const result = await world.run();
      expect(result).toEqual({
        scanned: 0,
        written: 0,
        notReady: [
          {
            chainId: CHAIN_A,
            reason:
              'indexer lacks lastActivityAt/totalLeveragedDebt/totalCreditInterest: Cannot query field `totalLeveragedDebt` on type `Verse`',
          },
        ],
      });
      expect(await metricsCount(pool)).toBe(0);
      expect(await syncStateCount(pool)).toBe(0);
      expect(await dirtyRows(pool)).toEqual([]);
    } finally {
      await world.pool.end();
    }
  });

  it('writes nothing when the indexer lacks totalCreditInterest', async () => {
    const world = await setupWorld([
      fakeVerse({ chainId: CHAIN_A, verseId: 7n, ts: 1_700_000_100n, normal: 10n * E18 }),
    ]);
    world.graphA.mode = 'probe-no-credit';
    try {
      expect(await probeIndexerReadiness(world.graphA.url, 1_000)).toContain('totalCreditInterest');
      const result = await world.run();
      expect(result).toEqual({
        scanned: 0,
        written: 0,
        notReady: [
          {
            chainId: CHAIN_A,
            reason:
              'indexer lacks lastActivityAt/totalLeveragedDebt/totalCreditInterest: Cannot query field `totalCreditInterest` on type `Verse`',
          },
        ],
      });
      expect(await metricsCount(pool)).toBe(0);
      expect(await syncStateCount(pool)).toBe(0);
      expect(await dirtyRows(pool)).toEqual([]);
    } finally {
      await world.pool.end();
    }
  });

  it('skips the unready chain and still writes the ready ones in the same round', async () => {
    const world = await setupWorld(
      [fakeVerse({ chainId: CHAIN_A, verseId: 7n, ts: 1_700_000_100n, normal: 10n * E18 })],
      [fakeVerse({ chainId: CHAIN_B, verseId: 9n, ts: 1_700_000_100n, normal: 10n * E18 })],
    );
    world.graphA.mode = 'probe-error';
    try {
      const result = await world.run();

      // The unready chain is skipped, not the round: chain B's verse is written.
      expect(result.notReady?.map((chain) => chain.chainId)).toEqual([CHAIN_A]);
      expect(result.written).toBeGreaterThan(0);
      const rows = await pool.query<{ verse_id: string; chain_id: number }>(
        'SELECT verse_id::text AS verse_id, chain_id FROM verse_metrics ORDER BY chain_id',
      );
      expect(rows.rows).toEqual([{ verse_id: '9', chain_id: CHAIN_B }]);
      // No watermark for the skipped chain: its bookmark stays where it was.
      expect(
        await pool.query('SELECT chain_id FROM sync_state WHERE chain_id = $1', [CHAIN_A]),
      ).toMatchObject({ rows: [] });
    } finally {
      await world.pool.end();
    }
  });

  it("does not let an unready chain's dirty backlog starve the ready chains", async () => {
    const world = await setupWorld(
      [fakeVerse({ chainId: CHAIN_A, verseId: 7n, ts: 1_700_000_100n, normal: 10n * E18 })],
      [fakeVerse({ chainId: CHAIN_B, verseId: 9n, ts: 1_700_000_100n, normal: 10n * E18 })],
    );
    // A full take window of due rows for the chain that will be unready, all
    // older than the one ready row behind them.
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       SELECT $1, g, 'structure', 0, now() - interval '1 hour'
       FROM generate_series(1000, 1599) AS g`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       VALUES ($1, '9', 'structure', 0, now())`,
      [CHAIN_B],
    );
    const frozenBefore = await pool.query<{ attempts: number; next_attempt_at: Date }>(
      `SELECT attempts, next_attempt_at FROM dirty WHERE chain_id = $1 ORDER BY verse_id LIMIT 1`,
      [CHAIN_A],
    );
    world.graphA.mode = 'probe-error';
    try {
      await world.run();

      // The ready chain's retry ran: its row is settled and the verse written.
      expect(
        await pool.query("SELECT 1 FROM dirty WHERE chain_id = $1 AND lane = 'structure'", [
          CHAIN_B,
        ]),
      ).toMatchObject({ rows: [] });
      expect(await metricsRow(pool, 9n, CHAIN_B)).not.toBeNull();
      // The skipped chain's backlog is untouched: no attempt burned, no delay
      // pushed — it is retried as-is once the indexer is ready.
      const frozenAfter = await pool.query<{ attempts: number; next_attempt_at: Date }>(
        `SELECT attempts, next_attempt_at FROM dirty WHERE chain_id = $1 ORDER BY verse_id LIMIT 1`,
        [CHAIN_A],
      );
      expect(frozenAfter.rows[0]).toEqual(frozenBefore.rows[0]);
      const count = await pool.query<{ n: string }>(
        "SELECT count(*)::text AS n FROM dirty WHERE chain_id = $1 AND lane = 'structure'",
        [CHAIN_A],
      );
      expect(count.rows[0]?.n).toBe('600');
    } finally {
      await world.pool.end();
    }
  });

  it('reuses a successful readiness probe across rounds and re-probes after invalidation', async () => {
    const world = await setupWorld([
      fakeVerse({ chainId: CHAIN_A, verseId: 7n, ts: 1_700_000_100n, normal: 10n * E18 }),
    ]);
    const probeCount = (): number =>
      world.graphA.requests.filter((request) => request.query.includes('IndexerReadiness')).length;
    try {
      await world.run();
      expect(probeCount()).toBe(1);

      await world.run();
      expect(probeCount()).toBe(1);

      invalidateIndexerReadiness(world.graphA.url);
      await world.run();
      expect(probeCount()).toBe(2);
    } finally {
      await world.pool.end();
    }
  });

  it('invalidates the cached probe when a structure scan fails and reports the chain unready next round', async () => {
    const world = await setupWorld([
      fakeVerse({ chainId: CHAIN_A, verseId: 7n, ts: 1_700_000_100n, normal: 10n * E18 }),
    ]);
    try {
      await world.run();
      const probeBefore = world.graphA.requests.filter((request) =>
        request.query.includes('IndexerReadiness'),
      ).length;
      expect(probeBefore).toBe(1);

      // With a warm probe cache the failed scan is the only signal; it drops
      // the cache entry, so the next round probes again and skips the chain.
      world.graphA.mode = 'all-error';
      const degraded = await world.run();
      expect(degraded.notReady).toBeUndefined();
      const next = await world.run();
      expect(next.notReady?.map((chain) => chain.chainId)).toContain(CHAIN_A);
      expect(
        world.graphA.requests.filter((request) => request.query.includes('IndexerReadiness'))
          .length,
      ).toBe(2);
    } finally {
      await world.pool.end();
    }
  });

  it('reports every chain whose indexer is not ready, in configured order', async () => {
    const world = await setupWorld(
      [fakeVerse({ chainId: CHAIN_A, verseId: 7n, ts: 1_700_000_100n, normal: 10n * E18 })],
      [fakeVerse({ chainId: CHAIN_B, verseId: 9n, ts: 1_700_000_100n, normal: 10n * E18 })],
    );
    world.graphA.mode = 'probe-error';
    world.graphB.mode = 'probe-zeros';
    try {
      const result = await world.run();
      expect(result.scanned).toBe(0);
      expect(result.written).toBe(0);
      // Configured order, whichever the world lists first.
      const probed = world.deps.config.chains.filter(
        (chainId) => chainId === CHAIN_A || chainId === CHAIN_B,
      );
      expect(result.notReady?.map((chain) => chain.chainId)).toEqual(probed);
      const reasonOf: Record<number, RegExp> = {
        [CHAIN_A]: /indexer lacks lastActivityAt\/totalLeveragedDebt\/totalCreditInterest/,
        [CHAIN_B]: /lastActivityAt = 0/,
      };
      for (const chain of result.notReady ?? [])
        expect(chain.reason).toMatch(reasonOf[chain.chainId]!);
      expect(await metricsCount(pool)).toBe(0);
    } finally {
      await world.pool.end();
    }
  });
});

afterEach(async () => {
  await Promise.all(openServers.splice(0).map((server) => server.close()));
});
