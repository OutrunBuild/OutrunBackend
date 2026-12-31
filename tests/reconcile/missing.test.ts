import { Writable } from 'node:stream';

import { pino } from 'pino';
import { Pool } from 'pg';
import { beforeAll, describe, expect, it } from 'vitest';
import { type DirtyRef } from '../../src/ingest/dirty.ts';
import type { VerseRow } from '../../src/ingest/graph.ts';
import { createSharedWritePacer } from '../../src/pacing.ts';
import {
  CHAIN_A,
  CHAIN_B,
  GOVERNOR,
  E18,
  databaseUrl,
  setSupply,
  poolRejectingMetricInserts,
  verse,
  insertRow,
  insertFromVerse,
  storedRow,
  dirtyRows,
  reconcileNote,
  setupWorld,
} from '../helpers/reconcile-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('reconcile lane: missing rows', () => {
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

  it('adds a row the Graph has but the database never received', async () => {
    const graphRow = verse({
      chainId: CHAIN_A,
      verseId: 7n,
      stage: 'genesis',
      normal: 100n * E18,
      leverage: 40n * E18,
      credit: 10n * E18,
      preorder: 999n * E18,
      holders: 11,
      landed: [CHAIN_A],
      flash: true,
    });
    const world = await setupWorld([graphRow], { omniLimit: 0 });
    try {
      const result = await world.run();
      expect(result).toMatchObject({ fixed: 1, mismatched: 0, partial: false, errors: 0 });

      const stored = await storedRow(pool, CHAIN_A, 7n);
      expect(stored?.stage).toBe('genesis');
      expect(stored?.genesis_raised).toBe((100n * E18).toString());
      expect(stored?.leverage_interest).toBe((40n * E18).toString());
      expect(stored?.credit_interest).toBe((10n * E18).toString());
      // The borrowed principal comes with the first-sight insert (10x the interest here).
      expect(stored?.leverage_debt).toBe((400n * E18).toString());
      expect(stored?.local_holders).toBe(11);
      // size is genesis + leverage; the preorder leg never leaks in.
      expect(stored?.size_uasset).toBe((140n * E18).toString());
      // The insert carries no supply: the structure lane reads it (at any stage)
      // off the dirty(structure) row queued just before the insert.
      expect(stored?.local_supply).toBeNull();
      // The structure lane still owns omni_*; the new row is queued for it.
      expect(await dirtyRows(pool)).toContainEqual({
        chain_id: CHAIN_A,
        verse_id: '7',
        lane: 'structure',
      });

      const note = await reconcileNote(pool);
      expect(note?.fixed).toBe(1);
      expect(note?.missing).toBe(1);
      expect(note?.mismatched).toBe(0);
      expect(note?.partial).toBe(false);
      expect(note?.dormantCandidates).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('bills the shared pacer per payload row version for a missing-row repair, not per verse', async () => {
    const graphRows = [1n, 2n, 3n, 4n].map((verseId) =>
      verse({ chainId: CHAIN_A, verseId, landed: [CHAIN_A] }),
    );
    // 4 repairs × 2 payload inserts (verse_metrics + verse_totals) = 8 row
    // versions at 8 rows/s, billed as one 4-row batch per table.
    const world = await setupWorld(graphRows, { omniLimit: 0, writeRate: 8, readRate: 1_000_000 });
    const shared = createSharedWritePacer(8);
    const originalPace = shared.pace;
    const calls: number[] = [];
    shared.pace = async (rows, signal) => {
      calls.push(rows);
      await originalPace.call(shared, rows, signal);
    };
    try {
      const result = await world.run();
      expect(result).toMatchObject({ fixed: 4, mismatched: 0, partial: false, errors: 0 });
      expect(calls).toEqual([4, 4]);
    } finally {
      shared.pace = originalPace;
      await world.pool.end();
    }
  });

  it('queues dirty(treasury) only when balances are missing and a governor exists', async () => {
    const sealed = (verseId: bigint): VerseRow =>
      verse({ chainId: CHAIN_A, verseId, stage: 'locked', normal: 5n * E18, holders: 1 });
    const governed = sealed(11n);
    const ungoverned = sealed(12n);
    const alreadySnapshotted = sealed(13n);
    const world = await setupWorld([governed, ungoverned, alreadySnapshotted], {
      governors: new Map([['421614:11', GOVERNOR]]),
      omniLimit: 0,
    });
    try {
      await insertFromVerse(pool, governed, { localSupply: 5n, treasuryUsd: null });
      await insertFromVerse(pool, ungoverned, { localSupply: 5n, treasuryUsd: null });
      await insertFromVerse(pool, alreadySnapshotted, {
        localSupply: 5n,
        treasuryAssets: { UUSD: '1' },
        treasuryUsd: '1.000000',
      });
      setSupply(world.ports, CHAIN_A, 11n, 5n);
      setSupply(world.ports, CHAIN_A, 12n, 5n);
      setSupply(world.ports, CHAIN_A, 13n, 5n);

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 0 });
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '11', lane: 'treasury' },
      ]);
      expect(world.governorCalls).toContain('421614:11');
      expect(world.governorCalls).toContain('421614:12');
      // A verse that already holds a treasury snapshot is not re-probed.
      expect(world.governorCalls).not.toContain('421614:13');
      // One batch per chain replaces the per-verse probe: both missing verses
      // travel in the same request, and the snapshotted verse is not read.
      expect(world.governorBatches).toEqual([{ chainId: CHAIN_A, verseIds: ['11', '12'] }]);
      const note = await reconcileNote(pool);
      expect(note?.treasuryQueued).toBe(1);
    } finally {
      await world.pool.end();
    }
  });

  it('queues the lowest landed chain that actually holds the governor', async () => {
    const graphRow = verse({
      chainId: CHAIN_A,
      verseId: 21n,
      stage: 'locked',
      normal: 5n * E18,
      holders: 1,
      landed: [CHAIN_A, CHAIN_B],
    });
    const world = await setupWorld([graphRow], {
      governors: new Map([['84532:21', GOVERNOR]]),
      omniLimit: 0,
    });
    try {
      for (const chainId of [CHAIN_A, CHAIN_B]) {
        await insertRow(pool, chainId, 21n, {
          stage: 'locked',
          landed: [CHAIN_A, CHAIN_B],
          normal: 5n * E18,
          holders: 1,
          localSupply: 5n,
          treasuryUsd: null,
        });
        setSupply(world.ports, chainId, 21n, 5n);
      }

      await world.run();

      expect(await dirtyRows(pool)).toContainEqual({
        chain_id: CHAIN_B,
        verse_id: '21',
        lane: 'treasury',
      });
    } finally {
      await world.pool.end();
    }
  });

  it('prefers the lower landed chain when both hold a governor', async () => {
    const graphRow = verse({
      chainId: CHAIN_A,
      verseId: 22n,
      stage: 'locked',
      normal: 5n * E18,
      holders: 1,
      landed: [CHAIN_A, CHAIN_B],
    });
    const world = await setupWorld([graphRow], {
      governors: new Map([
        ['421614:22', GOVERNOR],
        ['84532:22', GOVERNOR],
      ]),
      omniLimit: 0,
    });
    try {
      for (const chainId of [CHAIN_A, CHAIN_B]) {
        await insertRow(pool, chainId, 22n, {
          stage: 'locked',
          landed: [CHAIN_A, CHAIN_B],
          normal: 5n * E18,
          holders: 1,
          localSupply: 5n,
          treasuryUsd: null,
        });
        setSupply(world.ports, chainId, 22n, 5n);
      }

      await world.run();

      const rows = await dirtyRows(pool);
      // 84532 sorts before 421614, so the lower chain id wins when both hold a governor.
      expect(rows).toContainEqual({ chain_id: CHAIN_B, verse_id: '22', lane: 'treasury' });
      expect(rows).not.toContainEqual({ chain_id: CHAIN_A, verse_id: '22', lane: 'treasury' });
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the pages a chain already resolved when another chain batch fails', async () => {
    const errors: { error?: string }[] = [];
    const logger = pino(
      { level: 'error' },
      new Writable({
        write(chunk, _encoding, callback) {
          errors.push(JSON.parse(chunk.toString()) as { error?: string });
          callback();
        },
      }),
    );
    const graphRow = verse({
      chainId: CHAIN_A,
      verseId: 23n,
      stage: 'locked',
      normal: 5n * E18,
      holders: 1,
      landed: [CHAIN_A, CHAIN_B],
    });
    const world = await setupWorld([graphRow], {
      governors: new Map([['421614:23', GOVERNOR]]),
      failGovernorChains: new Set([CHAIN_B]),
      omniLimit: 0,
      logger,
    });
    try {
      for (const chainId of [CHAIN_A, CHAIN_B]) {
        await insertRow(pool, chainId, 23n, {
          stage: 'locked',
          landed: [CHAIN_A, CHAIN_B],
          normal: 5n * E18,
          holders: 1,
          localSupply: 5n,
          treasuryUsd: null,
        });
        setSupply(world.ports, chainId, 23n, 5n);
      }

      const result = await world.run();

      expect(result.partial).toBe(true);
      expect(result.errors).toBeGreaterThanOrEqual(1);
      expect(await dirtyRows(pool)).toContainEqual({
        chain_id: CHAIN_A,
        verse_id: '23',
        lane: 'treasury',
      });
      // The partial read's reason reaches the lane log, not just the counter.
      expect(errors.some((entry) => entry.error === 'synthetic governor page failure')).toBe(true);
    } finally {
      await world.pool.end();
    }
  });

  it('enqueues the repair before inserting, so a failed insert is retried next round', async () => {
    const graphRow = verse({ chainId: CHAIN_A, verseId: 20n, normal: 7n * E18 });
    const failing = await setupWorld([graphRow], {
      omniLimit: 0,
      runIntervalMs: 0,
      wrapLanePool: poolRejectingMetricInserts,
    });
    try {
      const first = await failing.run();
      expect(first.partial).toBe(true);
      expect(first.errors).toBeGreaterThan(0);
      expect(first.fixed).toBe(0);
      expect(await storedRow(pool, CHAIN_A, 20n)).toBeUndefined();
      // The queue entry survived the failed insert.
      expect(await dirtyRows(pool)).toContainEqual({
        chain_id: CHAIN_A,
        verse_id: '20',
        lane: 'structure',
      });
    } finally {
      await failing.pool.end();
    }

    const retry = await setupWorld([graphRow], { omniLimit: 0, runIntervalMs: 0 });
    try {
      const second = await retry.run();
      expect(second).toMatchObject({ fixed: 1, mismatched: 0, errors: 0, partial: false });
      expect((await storedRow(pool, CHAIN_A, 20n))?.size_uasset).toBe((7n * E18).toString());
    } finally {
      await retry.pool.end();
    }
  });

  it('enqueues a treasury read when reconcile first builds a settled row', async () => {
    const graphRow = verse({
      chainId: CHAIN_A,
      verseId: 24n,
      stage: 'locked',
      normal: 7n * E18,
      holders: 1,
    });
    const world = await setupWorld([graphRow], { omniLimit: 0, runIntervalMs: 0 });
    try {
      const result = await world.run();
      expect(result).toMatchObject({ fixed: 1, mismatched: 0, errors: 0 });
      // The structure lane only reads treasury on first sight, and this row is
      // already present when its repair runs — so reconcile must request it.
      expect(await dirtyRows(pool)).toContainEqual({
        chain_id: CHAIN_A,
        verse_id: '24',
        lane: 'treasury',
      });
    } finally {
      await world.pool.end();
    }
  });

  it('batches missing-treasury repairs across chains into one enqueueOrReviveDirty call', async () => {
    const first = verse({
      chainId: CHAIN_A,
      verseId: 31n,
      stage: 'locked',
      normal: 5n * E18,
      holders: 1,
      landed: [CHAIN_A],
    });
    const second = verse({
      chainId: CHAIN_A,
      verseId: 32n,
      stage: 'locked',
      normal: 5n * E18,
      holders: 1,
      landed: [CHAIN_A, CHAIN_B],
    });
    const batches: DirtyRef[][] = [];
    const world = await setupWorld([first, second], {
      governors: new Map([
        ['421614:31', GOVERNOR],
        ['84532:32', GOVERNOR],
      ]),
      omniLimit: 0,
      runIntervalMs: 0,
      wrapDirty: (dirty) => ({
        ...dirty,
        enqueueOrReviveDirty: async (refs: readonly DirtyRef[]) => {
          batches.push([...refs]);
          await dirty.enqueueOrReviveDirty?.(refs);
        },
      }),
    });
    try {
      await insertFromVerse(pool, first, { localSupply: 5n, treasuryUsd: null });
      await insertFromVerse(pool, second, {
        landed: [CHAIN_A, CHAIN_B],
        localSupply: 5n,
        treasuryUsd: null,
      });
      setSupply(world.ports, CHAIN_A, 31n, 5n);
      setSupply(world.ports, CHAIN_A, 32n, 5n);

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 0, partial: false, errors: 0 });
      expect(batches).toEqual([
        [
          { chainId: CHAIN_A, verseId: 31n, lane: 'treasury' },
          { chainId: CHAIN_B, verseId: 32n, lane: 'treasury' },
        ],
      ]);
      expect((await reconcileNote(pool))?.treasuryQueued).toBe(2);

      batches.length = 0;
      await pool.query(
        `UPDATE verse_totals SET treasury_assets = '{"UUSD":"1"}'::jsonb, treasury_usd = '1.000000'
         WHERE verse_id IN ('31', '32')`,
      );
      const clean = await world.run();
      expect(clean).toMatchObject({ fixed: 0, mismatched: 0, partial: false, errors: 0 });
      expect(batches).toEqual([]);
    } finally {
      await world.pool.end();
    }
  });

  it('holds the sample window without inflating treasuryQueued when batch enqueue fails', async () => {
    const graphRows = [1n, 2n, 3n].map((verseId) =>
      verse({ chainId: CHAIN_A, verseId, stage: 'locked', normal: 5n * E18, holders: 1 }),
    );
    let failEnqueue = true;
    const world = await setupWorld(graphRows, {
      governors: new Map([
        ['421614:1', GOVERNOR],
        ['421614:2', GOVERNOR],
        ['421614:3', GOVERNOR],
      ]),
      sampleSize: 2,
      omniLimit: 0,
      runIntervalMs: 0,
      wrapDirty: (dirty) => ({
        ...dirty,
        enqueueOrReviveDirty: async (refs: readonly DirtyRef[]) => {
          if (failEnqueue) throw new Error('synthetic treasury batch enqueue failure');
          await dirty.enqueueOrReviveDirty?.(refs);
        },
      }),
    });
    try {
      for (const graphRow of graphRows) {
        await insertFromVerse(pool, graphRow, { localSupply: 5n, treasuryUsd: null });
        setSupply(world.ports, CHAIN_A, graphRow.verseId, 5n);
      }

      const first = await world.run();
      expect(first).toMatchObject({ fixed: 0, mismatched: 0, partial: true, errors: 1 });
      expect((await reconcileNote(pool))?.treasuryQueued).toBe(0);
      expect(await dirtyRows(pool)).toEqual([]);
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('0');

      failEnqueue = false;
      const second = await world.run();
      expect(second).toMatchObject({ fixed: 0, mismatched: 0, partial: false, errors: 0 });
      expect((await reconcileNote(pool))?.treasuryQueued).toBe(2);
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '1', lane: 'treasury' },
        { chain_id: CHAIN_A, verse_id: '2', lane: 'treasury' },
      ]);
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('3');
    } finally {
      await world.pool.end();
    }
  });

  it('skips fetchVersesByIds when the slim walk finds no missing rows', async () => {
    const rows = [31n, 32n].map((verseId) =>
      verse({ chainId: CHAIN_A, verseId, landed: [CHAIN_A] }),
    );
    const world = await setupWorld(rows, { sampleSize: 0, omniLimit: 0, runIntervalMs: 0 });
    try {
      for (const row of rows) {
        await insertFromVerse(pool, row);
      }
      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 0, errors: 0, partial: false });
      expect(world.fake.walks).toContain(CHAIN_A);
      expect(world.fake.batches).toEqual([]);
      const chain = (await reconcileNote(pool))?.chains.find((entry) => entry.chainId === CHAIN_A);
      expect(chain?.graphRows).toBe(2);
      expect(chain?.missing).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('fetches full rows via fetchVersesByIds only for missing ids and keeps graphRows', async () => {
    const present = verse({ chainId: CHAIN_A, verseId: 41n, landed: [CHAIN_A] });
    const missingA = verse({
      chainId: CHAIN_A,
      verseId: 42n,
      normal: 9n * E18,
      landed: [CHAIN_A],
      ts: 1_700_000_010n,
    });
    const missingB = verse({
      chainId: CHAIN_A,
      verseId: 43n,
      normal: 11n * E18,
      landed: [CHAIN_A],
      ts: 1_700_000_020n,
    });
    const world = await setupWorld([present, missingA, missingB], {
      sampleSize: 0,
      omniLimit: 0,
      runIntervalMs: 0,
    });
    try {
      await insertFromVerse(pool, present);
      const result = await world.run();
      expect(result).toMatchObject({ fixed: 2, mismatched: 0, errors: 0, partial: false });
      expect(world.fake.batches).toEqual([{ chainId: CHAIN_A, verseIds: ['42', '43'] }]);
      expect((await storedRow(pool, CHAIN_A, 42n))?.genesis_raised).toBe((9n * E18).toString());
      expect((await storedRow(pool, CHAIN_A, 43n))?.genesis_raised).toBe((11n * E18).toString());
      const chain = (await reconcileNote(pool))?.chains.find((entry) => entry.chainId === CHAIN_A);
      expect(chain?.graphRows).toBe(3);
      expect(chain?.missing).toBe(2);
    } finally {
      await world.pool.end();
    }
  });

  it('skips missing ids omitted by fetchVersesByIds without failing the page', async () => {
    const warnings: { verseId?: string; msg?: string }[] = [];
    const logger = pino(
      { level: 'warn' },
      new Writable({
        write(chunk, _encoding, callback) {
          warnings.push(JSON.parse(chunk.toString()) as { verseId?: string; msg?: string });
          callback();
        },
      }),
    );
    const returned = verse({ chainId: CHAIN_A, verseId: 51n, normal: 5n * E18, landed: [CHAIN_A] });
    const vanished = verse({ chainId: CHAIN_A, verseId: 52n, normal: 6n * E18, landed: [CHAIN_A] });
    const world = await setupWorld([returned, vanished], {
      sampleSize: 0,
      omniLimit: 0,
      runIntervalMs: 0,
      logger,
    });
    try {
      const underlying = world.fake.reader.fetchVersesByIds.bind(world.fake.reader);
      world.fake.reader.fetchVersesByIds = async (chainId, verseIds, signal) => {
        const page = await underlying(chainId, verseIds, signal);
        return {
          verses: page.verses.filter((row) => row.verseId !== 52n),
          headBlock: page.headBlock,
        };
      };
      const result = await world.run();
      expect(result).toMatchObject({ fixed: 1, mismatched: 0, errors: 0, partial: false });
      expect((await storedRow(pool, CHAIN_A, 51n))?.genesis_raised).toBe((5n * E18).toString());
      expect(await storedRow(pool, CHAIN_A, 52n)).toBeUndefined();
      expect(warnings.some((entry) => entry.verseId === '52')).toBe(true);
    } finally {
      await world.pool.end();
    }
  });

  it('falls back to fetchChangedVerses when fetchVerseIds is omitted', async () => {
    const missing = verse({ chainId: CHAIN_A, verseId: 61n, normal: 8n * E18, landed: [CHAIN_A] });
    const world = await setupWorld([missing], { sampleSize: 0, omniLimit: 0, runIntervalMs: 0 });
    try {
      delete world.fake.reader.fetchVerseIds;
      const result = await world.run();
      expect(result).toMatchObject({ fixed: 1, mismatched: 0, errors: 0, partial: false });
      expect(world.fake.walks).toContain(CHAIN_A);
      expect(world.fake.batches).toEqual([]);
      expect((await storedRow(pool, CHAIN_A, 61n))?.genesis_raised).toBe((8n * E18).toString());
    } finally {
      await world.pool.end();
    }
  });

  it('batches page repair into one enqueue per lane, one metrics insert, and one totals insert', async () => {
    const rows = [
      verse({ chainId: CHAIN_A, verseId: 103n, normal: 3n * E18, landed: [CHAIN_A] }),
      verse({
        chainId: CHAIN_A,
        verseId: 101n,
        stage: 'locked',
        normal: 1n * E18,
        landed: [CHAIN_A],
      }),
      verse({ chainId: CHAIN_A, verseId: 102n, normal: 2n * E18, landed: [CHAIN_A] }),
    ];
    const batches: DirtyRef[][] = [];
    const metricSql: { text: string; params: unknown[] }[] = [];
    const totalsSql: { text: string; params: unknown[] }[] = [];
    const world = await setupWorld(rows, {
      sampleSize: 0,
      omniLimit: 0,
      runIntervalMs: 0,
      wrapDirty: (dirty) => ({
        ...dirty,
        enqueueOrReviveDirty: async (refs: readonly DirtyRef[]) => {
          batches.push([...refs]);
          await dirty.enqueueOrReviveDirty?.(refs);
        },
      }),
      wrapLanePool: (real) =>
        new Proxy(real, {
          get(target, property, receiver) {
            if (property === 'query') {
              return (text: string, params?: unknown[]) => {
                if (text.includes('INSERT INTO verse_metrics')) {
                  metricSql.push({ text, params: params ?? [] });
                }
                if (text.includes('INSERT INTO verse_totals')) {
                  totalsSql.push({ text, params: params ?? [] });
                }
                return target.query(text, params as never);
              };
            }
            return Reflect.get(target, property, receiver) as unknown;
          },
        }),
    });
    try {
      const result = await world.run();
      expect(result).toMatchObject({ fixed: 3, mismatched: 0, errors: 0, partial: false });
      expect(batches).toEqual([
        [
          { chainId: CHAIN_A, verseId: 101n, lane: 'structure' },
          { chainId: CHAIN_A, verseId: 102n, lane: 'structure' },
          { chainId: CHAIN_A, verseId: 103n, lane: 'structure' },
        ],
        [{ chainId: CHAIN_A, verseId: 101n, lane: 'treasury' }],
      ]);
      expect(metricSql).toHaveLength(1);
      expect(metricSql[0]!.text).toContain('FROM unnest');
      expect((metricSql[0]!.params[0] as string[]).length).toBe(3);
      expect(totalsSql).toHaveLength(1);
      expect(totalsSql[0]!.text).toContain('GROUP BY');
      expect((totalsSql[0]!.params[0] as string[]).length).toBe(3);
      expect((await storedRow(pool, CHAIN_A, 101n))?.size_uasset).toBe((1n * E18).toString());
      expect((await storedRow(pool, CHAIN_A, 102n))?.size_uasset).toBe((2n * E18).toString());
      expect((await storedRow(pool, CHAIN_A, 103n))?.size_uasset).toBe((3n * E18).toString());
      expect(await dirtyRows(pool)).toEqual(
        expect.arrayContaining([
          { chain_id: CHAIN_A, verse_id: '101', lane: 'structure' },
          { chain_id: CHAIN_A, verse_id: '102', lane: 'structure' },
          { chain_id: CHAIN_A, verse_id: '103', lane: 'structure' },
          { chain_id: CHAIN_A, verse_id: '101', lane: 'treasury' },
        ]),
      );
    } finally {
      await world.pool.end();
    }
  });

  it('restricts the batch totals insert to rows actually inserted by the metrics statement', async () => {
    const present = verse({ chainId: CHAIN_A, verseId: 71n, landed: [CHAIN_A] });
    const missingA = verse({ chainId: CHAIN_A, verseId: 72n, normal: 5n * E18, landed: [CHAIN_A] });
    const missingB = verse({ chainId: CHAIN_A, verseId: 73n, normal: 6n * E18, landed: [CHAIN_A] });
    const metricSql: { text: string; params: unknown[] }[] = [];
    const totalsSql: { text: string; params: unknown[] }[] = [];
    const world = await setupWorld([present, missingA, missingB], {
      sampleSize: 0,
      omniLimit: 0,
      runIntervalMs: 0,
      wrapLanePool: (real) =>
        new Proxy(real, {
          get(target, property, receiver) {
            if (property === 'query') {
              return (text: string, params?: unknown[]) => {
                if (text.includes('INSERT INTO verse_metrics')) {
                  metricSql.push({ text, params: params ?? [] });
                }
                if (text.includes('INSERT INTO verse_totals')) {
                  totalsSql.push({ text, params: params ?? [] });
                }
                return target.query(text, params as never);
              };
            }
            return Reflect.get(target, property, receiver) as unknown;
          },
        }),
    });
    try {
      await insertFromVerse(pool, present);
      const result = await world.run();
      expect(result).toMatchObject({ fixed: 2, mismatched: 0, errors: 0, partial: false });
      expect(metricSql[0]!.params[0]).toEqual(['72', '73']);
      expect(totalsSql[0]!.params[0]).toEqual(['72', '73']);
      expect((await storedRow(pool, CHAIN_A, 72n))?.genesis_raised).toBe((5n * E18).toString());
    } finally {
      await world.pool.end();
    }
  });

  it('falls back to per-row inserts when the batch insert hits a row-scoped error', async () => {
    const rows = [81n, 82n, 83n].map((verseId) =>
      verse({ chainId: CHAIN_A, verseId, normal: 1n * E18, landed: [CHAIN_A] }),
    );
    let metricInserts = 0;
    let failedBatch = false;
    const world = await setupWorld(rows, {
      sampleSize: 0,
      omniLimit: 0,
      runIntervalMs: 0,
      wrapLanePool: (real) =>
        new Proxy(real, {
          get(target, property, receiver) {
            if (property === 'query') {
              return (text: string, params?: unknown[]) => {
                if (text.includes('INSERT INTO verse_metrics')) {
                  metricInserts += 1;
                  if (!failedBatch && text.includes('FROM unnest')) {
                    failedBatch = true;
                    return Promise.reject(
                      Object.assign(new Error('invalid input syntax for type numeric'), {
                        code: '22P02',
                      }),
                    );
                  }
                }
                return target.query(text, params as never);
              };
            }
            return Reflect.get(target, property, receiver) as unknown;
          },
        }),
    });
    try {
      const result = await world.run();
      expect(result).toMatchObject({ fixed: 3, mismatched: 0, errors: 0, partial: false });
      expect(metricInserts).toBe(4);
      expect((await storedRow(pool, CHAIN_A, 81n))?.size_uasset).toBe((1n * E18).toString());
      expect((await storedRow(pool, CHAIN_A, 83n))?.size_uasset).toBe((1n * E18).toString());
    } finally {
      await world.pool.end();
    }
  });

  it('keeps inserting when the treasury enqueue fails because only the fast path is lost', async () => {
    const rows = [
      verse({
        chainId: CHAIN_A,
        verseId: 91n,
        stage: 'locked',
        normal: 5n * E18,
        holders: 1,
        landed: [CHAIN_A],
      }),
      verse({ chainId: CHAIN_A, verseId: 92n, normal: 6n * E18, landed: [CHAIN_A] }),
    ];
    const world = await setupWorld(rows, {
      sampleSize: 0,
      omniLimit: 0,
      runIntervalMs: 0,
      wrapDirty: (dirty) => ({
        ...dirty,
        enqueueOrReviveDirty: async (refs: readonly DirtyRef[]) => {
          if (refs.some((ref) => ref.lane === 'treasury')) {
            throw new Error('synthetic treasury enqueue failure');
          }
          await dirty.enqueueOrReviveDirty?.(refs);
        },
      }),
    });
    try {
      const result = await world.run();
      expect(result).toMatchObject({ fixed: 2, mismatched: 0, errors: 0, partial: false });
      expect((await storedRow(pool, CHAIN_A, 91n))?.size_uasset).toBe((5n * E18).toString());
      expect((await storedRow(pool, CHAIN_A, 92n))?.size_uasset).toBe((6n * E18).toString());
      expect(await dirtyRows(pool)).toEqual(
        expect.arrayContaining([
          { chain_id: CHAIN_A, verse_id: '91', lane: 'structure' },
          { chain_id: CHAIN_A, verse_id: '92', lane: 'structure' },
        ]),
      );
    } finally {
      await world.pool.end();
    }
  });
});
