import { Pool } from 'pg';
import { afterEach, beforeAll, describe, expect, it } from 'vitest';
import { type GraphReader, type VerseRow } from '../../src/ingest/graph.ts';
import { runStructureLane } from '../../src/lanes/structure.ts';
import {
  CHAIN_A,
  CHAIN_B,
  UUSD,
  UETH,
  LAUNCHER_A,
  MEMECOIN_V7,
  E18,
  fakeVerse,
  databaseUrl,
  openServers,
  setupWorld,
  metricsRow,
  epochOf,
  dirtyRows,
  waitFor,
  setThreshold,
} from '../helpers/structure-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('structure lane: writes', () => {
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

  it('first sight inserts identity columns once and writes structure metrics', async () => {
    const world = await setupWorld([
      // preorder is deliberately the largest leg: leakage into size/progress fails loudly
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 7n,
        ts: 1_700_000_100n,
        normal: 100n * E18,
        leverage: 40n * E18,
        credit: 10n * E18,
        preorder: 999n * E18,
        holders: 11,
        landed: [CHAIN_A],
        flash: true,
      }),
      // UETH is not among the configured threshold assets -> progress null
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 11n,
        ts: 1_700_000_050n,
        uAsset: UETH,
        normal: 2n * E18,
        holders: 3,
      }),
    ]);
    setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
    try {
      const result = await world.run();
      expect(result).toEqual({ scanned: 2, written: 2 });

      const verse7 = await metricsRow(pool, 7n, CHAIN_A);
      expect(verse7?.stage).toBe('genesis');
      expect(verse7?.raise_asset).toBe('UUSD');
      expect(verse7?.flash_genesis).toBe(true);
      expect(verse7?.landed_chain_ids).toEqual([CHAIN_A]);
      expect(epochOf(verse7?.created_at ?? null)).toBe(1_700_000_100 - 1_000);
      expect(verse7?.genesis_raised).toBe((100n * E18).toString());
      expect(verse7?.leverage_interest).toBe((40n * E18).toString());
      expect(verse7?.credit_interest).toBe((10n * E18).toString());
      // the borrowed principal behind the leveraged leg travels with the row
      expect(verse7?.leverage_debt).toBe((400n * E18).toString());
      expect(verse7?.preorder_raised).toBe((999n * E18).toString());
      expect(verse7?.local_holders).toBe(11);
      // size = normal + leverage, preorder excluded
      expect(verse7?.size_uasset).toBe((140n * E18).toString());
      // progress = real funds (100 + 40 - 10) / 20 × 100; credit is excluded
      expect(verse7?.progress_sort).toBe('650.000000');
      expect(epochOf(verse7?.ends_at ?? null)).toBe(1_700_000_100 + 100_000);
      expect(epochOf(verse7?.unlocks_at ?? null)).toBe(1_700_000_100 + 200_000);
      // single-chain verse: omni = own values, complete, as-of unknown this round
      expect(verse7?.omni_raised).toBe((140n * E18).toString());
      expect(verse7?.omni_holders).toBe(11);
      expect(verse7?.omni_complete).toBe(true);
      expect(verse7?.omni_as_of).toBeNull();
      // supply is a post-lock quantity: genesis publishes omni without it
      expect(verse7?.omni_supply).toBeNull();

      const verse11 = await metricsRow(pool, 11n, CHAIN_A);
      expect(verse11?.progress_sort).toBeNull();
      expect(verse11?.size_uasset).toBe((2n * E18).toString());

      // watermark = (last activity of the walk, verse id); dirty(price) per changed verse
      const { rows: syncRows } = await pool.query<{
        chain_id: number;
        last_activity_ts: string;
        last_activity_verse: string | null;
        scanned_through_ts: string;
        scanned_through_block: string;
      }>('SELECT * FROM sync_state WHERE chain_id = $1', [CHAIN_A]);
      expect(syncRows[0]?.last_activity_ts).toBe('1700000100');
      expect(syncRows[0]?.last_activity_verse).toBe('7');
      expect(syncRows[0]?.scanned_through_ts).toBe('1700000100');
      expect(syncRows[0]?.scanned_through_block).toBe('777');

      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '7', lane: 'price', attempts: 0, last_error: null },
        { chain_id: CHAIN_A, verse_id: '11', lane: 'price', attempts: 0, last_error: null },
        // First sight requests the treasury snapshot too (one governor lookup,
        // and a multicall only once the verse has a governor).
        { chain_id: CHAIN_A, verse_id: '7', lane: 'treasury', attempts: 0, last_error: null },
        { chain_id: CHAIN_A, verse_id: '11', lane: 'treasury', attempts: 0, last_error: null },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('bills the shared pacer per payload row version, not per verse (writeRate pacing)', async () => {
    const world = await setupWorld([
      fakeVerse({ chainId: CHAIN_A, verseId: 1n, ts: 1_700_000_100n }),
      fakeVerse({ chainId: CHAIN_A, verseId: 2n, ts: 1_700_000_150n }),
      fakeVerse({ chainId: CHAIN_A, verseId: 3n, ts: 1_700_000_200n }),
      fakeVerse({ chainId: CHAIN_A, verseId: 4n, ts: 1_700_000_250n }),
    ]);
    try {
      // 4 verses × 2 payload row versions (verse_metrics upsert + combined verse_totals upsert)
      // = 8 row versions at 8 rows/s. The first batch of 4 is immediate; the
      // second batch of 4 waits ≈500ms (proving billing is per row version, not per verse).
      world.deps.writeRate = 8;
      const startedAt = performance.now(); // monotonic: a wall-clock step must not fake the elapsed time
      const result = await world.run();
      const elapsed = performance.now() - startedAt;
      expect(result).toEqual({ scanned: 4, written: 4 });
      expect(elapsed).toBeGreaterThanOrEqual(450);
    } finally {
      await world.pool.end();
    }
  });

  it('advances the watermark after each written page instead of buffering the walk', async () => {
    const world = await setupWorld();
    const decoded = (p: Parameters<typeof fakeVerse>[0]): VerseRow => {
      const row = fakeVerse(p);
      return {
        id: row.id,
        chainId: row.chainId,
        verseId: BigInt(row.verseId),
        uAsset: row.uAsset,
        stage: row.stage,
        flashGenesis: row.flashGenesis,
        genesisRaised: BigInt(row.totalGenesisFunds),
        leverageInterest: BigInt(row.totalLeveragedInterest),
        creditInterest: BigInt(row.totalCreditInterest),
        leveragedDebt: BigInt(row.totalLeveragedDebt),
        preorderRaised: BigInt(row.totalPreorderFunds),
        participantCount: row.participantCount,
        endTime: BigInt(row.endTime),
        unlockTime: BigInt(row.unlockTime),
        registeredAtTimestamp: BigInt(row.registeredAtTimestamp),
        omnichainIds: row.omnichainIds.map((chainId) => BigInt(chainId)),
        lastActivityAt: BigInt(row.lastActivityAt),
      };
    };
    const pageOne = [
      decoded({
        chainId: CHAIN_A,
        verseId: 60n,
        ts: 1_700_001_000n,
        normal: 1n * E18,
        holders: 1,
        landed: [CHAIN_A],
      }),
      decoded({
        chainId: CHAIN_A,
        verseId: 61n,
        ts: 1_700_001_100n,
        normal: 2n * E18,
        holders: 2,
        landed: [CHAIN_A],
      }),
    ];
    const pageTwo = [
      decoded({
        chainId: CHAIN_A,
        verseId: 62n,
        ts: 1_700_001_200n,
        normal: 3n * E18,
        holders: 3,
        landed: [CHAIN_A],
      }),
    ];
    let release: () => void = () => {};
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const reader: GraphReader = {
      async *fetchChangedVerses(chainId) {
        if (chainId !== CHAIN_A) return;
        yield { verses: pageOne, headBlock: 900n };
        await gate;
        yield { verses: pageTwo, headBlock: 901n };
      },
      async fetchVersesByIds() {
        return { verses: [], headBlock: 0n };
      },
    };
    const running = runStructureLane({ ...world.deps, reader });
    try {
      // Page 1 is durable and the bookmark moved while page 2 is still gated.
      await waitFor(async () => {
        const { rows } = await pool.query<{
          last_activity_ts: string;
          last_activity_verse: string | null;
        }>(
          'SELECT last_activity_ts::text AS last_activity_ts, last_activity_verse::text AS last_activity_verse FROM sync_state WHERE chain_id = $1',
          [CHAIN_A],
        );
        return rows[0]?.last_activity_ts === '1700001100' && rows[0]?.last_activity_verse === '61';
      });
      expect(await metricsRow(pool, 60n, CHAIN_A)).toBeDefined();
      expect(await metricsRow(pool, 62n, CHAIN_A)).toBeUndefined();
      release();
      const result = await running;
      expect(result).toEqual({ scanned: 3, written: 3 });
      const { rows } = await pool.query<{ last_activity_ts: string }>(
        'SELECT last_activity_ts::text AS last_activity_ts FROM sync_state WHERE chain_id = $1',
        [CHAIN_A],
      );
      expect(rows[0]?.last_activity_ts).toBe('1700001200');
    } finally {
      release();
      await running.catch(() => {});
      await world.pool.end();
    }
  });

  it('updates stage on change but never overwrites the other identity columns', async () => {
    const verse = fakeVerse({
      chainId: CHAIN_A,
      verseId: 10n,
      ts: 1_700_000_100n,
      uAsset: UUSD,
      stage: 'genesis',
      flash: true,
      registeredAt: 1_699_999_000n,
      landed: [CHAIN_A],
      normal: 5n * E18,
    });
    const world = await setupWorld([verse]);
    world.rpc.memecoinOf.set('10', MEMECOIN_V7);
    world.rpc.supplyOf.set(MEMECOIN_V7, 42n * E18);
    try {
      await world.run();

      // The Graph now disagrees on every identity field except verse identity.
      verse.uAsset = UETH;
      verse.stage = 'locked';
      verse.flashGenesis = false;
      verse.registeredAtTimestamp = '1699000000';
      verse.omnichainIds = [String(CHAIN_A), String(CHAIN_B)];
      verse.lastActivityAt = '1700000200';
      await world.run();

      expect(await metricsRow(pool, 10n, CHAIN_A)).toMatchObject({
        stage: 'locked', // stage tracks the lifecycle
        raise_asset: 'UUSD', // first-seen verse identity kept
        flash_genesis: true,
        // the request list is not a landed source: the changed omnichain list
        // does not grow the stored set (row presence only).
        landed_chain_ids: [CHAIN_A],
        local_supply: (42n * E18).toString(), // locked transition read once
      });
      expect(epochOf((await metricsRow(pool, 10n, CHAIN_A))?.created_at ?? null)).toBe(
        1_699_999_000,
      );
    } finally {
      await world.pool.end();
    }
  });

  it('replaying a tie-group tail is idempotent (restart mid tie group)', async () => {
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 30n,
        ts: 1_700_000_777n,
        normal: 30n * E18,
        holders: 3,
        landed: [CHAIN_A],
      }),
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 31n,
        ts: 1_700_000_777n,
        normal: 31n * E18,
        holders: 4,
        landed: [CHAIN_A],
      }),
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 32n,
        ts: 1_700_000_777n,
        normal: 32n * E18,
        holders: 5,
        landed: [CHAIN_A],
      }),
    ]);
    try {
      await world.run();
      const before = await metricsRow(pool, 31n, CHAIN_A);

      // Restart inside the tie group: the watermark sits at verse 31.
      await pool.query('UPDATE sync_state SET last_activity_verse = $1 WHERE chain_id = $2', [
        '31',
        CHAIN_A,
      ]);
      const result = await world.run();
      expect(result.scanned).toBe(3); // the lookback window replays the whole tie group

      const after = await metricsRow(pool, 31n, CHAIN_A);
      expect(after?.genesis_raised).toBe(before?.genesis_raised);
      expect(after?.size_uasset).toBe(before?.size_uasset);
      expect(after?.omni_raised).toBe(before?.omni_raised);
      expect(after?.omni_holders).toBe(before?.omni_holders);
      expect(after?.omni_complete).toBe(before?.omni_complete);
      // re-enqueueing a row is a no-op: one row per (chain, verse, lane)
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '30', lane: 'price', attempts: 0, last_error: null },
        { chain_id: CHAIN_A, verse_id: '31', lane: 'price', attempts: 0, last_error: null },
        { chain_id: CHAIN_A, verse_id: '32', lane: 'price', attempts: 0, last_error: null },
        { chain_id: CHAIN_A, verse_id: '30', lane: 'treasury', attempts: 0, last_error: null },
        { chain_id: CHAIN_A, verse_id: '31', lane: 'treasury', attempts: 0, last_error: null },
        { chain_id: CHAIN_A, verse_id: '32', lane: 'treasury', attempts: 0, last_error: null },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('merges structure reads into one SELECT and skips no-change batch writes and dirty(price) enqueue', async () => {
    const verses = [
      fakeVerse({ chainId: CHAIN_A, verseId: 70n, ts: 1_700_000_100n, normal: 10n * E18 }),
      fakeVerse({ chainId: CHAIN_A, verseId: 71n, ts: 1_700_000_100n, normal: 20n * E18 }),
      fakeVerse({ chainId: CHAIN_A, verseId: 72n, ts: 1_700_000_100n, normal: 30n * E18 }),
    ];
    const world = await setupWorld(verses);
    setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
    for (const id of ['70', '71', '72']) {
      world.rpc.memecoinOf.set(id, MEMECOIN_V7);
    }
    world.rpc.supplyOf.set(MEMECOIN_V7, 50n * E18);

    try {
      await pool.query(
        `INSERT INTO sync_state (chain_id, last_activity_ts, last_activity_verse,
                                 scanned_through_ts, scanned_through_block, updated_at)
         VALUES ($1::int, 1700000100, 72, 1700000100, 777, now())`,
        [CHAIN_A],
      );
      expect(await world.run()).toEqual({ scanned: 3, written: 3 });
      await pool.query("UPDATE verse_metrics SET updated_at = '2025-01-01T00:00:00Z'");
      await pool.query("UPDATE verse_totals SET updated_at = '2025-01-01T00:00:00Z'");
      await pool.query('DELETE FROM dirty');
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         VALUES ($1, 70, 'price', 5, now() + interval '1 hour')`,
        [CHAIN_A],
      );
      await pool.query(
        `UPDATE verse_totals SET landed_chain_ids = ARRAY[$1::int, $2::int], omni_complete = false
         WHERE verse_id = '71'`,
        [CHAIN_B, CHAIN_A],
      );
      await pool.query("UPDATE verse_totals SET updated_at = '2025-01-01T00:00:00Z'");

      let legSelects = 0;
      let verseRowCount = 0;
      let totalsRowCount = 0;
      const countingPool = new Proxy(world.pool, {
        get(target, prop, receiver) {
          if (prop === 'query') {
            return async (text: unknown, params?: unknown) => {
              const sql =
                typeof text === 'string' ? text : String((text as { text?: string }).text ?? '');
              const result = await target.query(text as never, params as never);
              if (/FROM verse_metrics\b/i.test(sql) && /^\s*SELECT\b/i.test(sql)) {
                legSelects += 1;
              } else if (/INSERT INTO verse_metrics/i.test(sql)) {
                verseRowCount += result.rowCount ?? 0;
              } else if (/INSERT INTO verse_totals/i.test(sql)) {
                totalsRowCount += result.rowCount ?? 0;
              }
              return result;
            };
          }
          const value = Reflect.get(target, prop, receiver);
          return typeof value === 'function' ? value.bind(target) : value;
        },
      });

      // Unmapped uAsset stays ignored once raise_asset holds a symbol, and null
      // threshold yields NULL progress_sort; neither triggers a rewrite.
      verses[2]!.uAsset = UETH;
      const replay = await runStructureLane({ ...world.deps, pool: countingPool });

      expect(replay).toEqual({ scanned: 3, written: 3 });
      expect(legSelects).toBe(1);
      expect(verseRowCount).toBe(0);
      expect(totalsRowCount).toBe(0);

      const changed = await pool.query<{ vm: string; vt: string }>(
        `SELECT
           (SELECT count(*)::text FROM verse_metrics WHERE updated_at > '2025-01-01T00:00:00Z') AS vm,
           (SELECT count(*)::text FROM verse_totals WHERE updated_at > '2025-01-01T00:00:00Z') AS vt`,
      );
      expect(changed.rows[0]).toEqual({ vm: '0', vt: '0' });
      // Exhausted dirty(price) stays parked when structure wrote no row change.
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '70', lane: 'price', attempts: 5, last_error: null },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('skips no-change single-verse writes and enqueues dirty(price) when either table changes', async () => {
    const verses = [
      fakeVerse({ chainId: CHAIN_A, verseId: 80n, ts: 1_700_000_100n, normal: 10n * E18 }),
    ];
    const world = await setupWorld(verses);
    setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
    world.rpc.memecoinOf.set('80', MEMECOIN_V7);
    world.rpc.supplyOf.set(MEMECOIN_V7, 50n * E18);

    try {
      await pool.query(
        `INSERT INTO sync_state (chain_id, last_activity_ts, last_activity_verse,
                                 scanned_through_ts, scanned_through_block, updated_at)
         VALUES ($1::int, 1700000100, 80, 1700000100, 777, now())`,
        [CHAIN_A],
      );
      expect(await world.run()).toEqual({ scanned: 1, written: 1 });
      await pool.query("UPDATE verse_metrics SET updated_at = '2025-01-01T00:00:00Z'");
      await pool.query("UPDATE verse_totals SET updated_at = '2025-01-01T00:00:00Z'");
      await pool.query('DELETE FROM dirty');
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         VALUES ($1, 80, 'price', 5, now() + interval '1 hour')`,
        [CHAIN_A],
      );

      // No-change single-verse replay writes nothing and leaves dirty(price) parked.
      expect(await world.run()).toEqual({ scanned: 1, written: 1 });
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '80', lane: 'price', attempts: 5, last_error: null },
      ]);
      expect(
        (
          await pool.query<{ vm: string; vt: string }>(
            `SELECT
               (SELECT count(*)::text FROM verse_metrics WHERE updated_at > '2025-01-01T00:00:00Z') AS vm,
               (SELECT count(*)::text FROM verse_totals WHERE updated_at > '2025-01-01T00:00:00Z') AS vt`,
          )
        ).rows[0],
      ).toEqual({ vm: '0', vt: '0' });

      // Single-verse verse_totals-only change (raise_asset resolved from address)
      // enqueues dirty(price) without rewriting verse_metrics.
      await pool.query('DELETE FROM dirty');
      await pool.query(`UPDATE verse_totals SET raise_asset = $1 WHERE verse_id = '80'`, [UUSD]);
      await pool.query("UPDATE verse_totals SET updated_at = '2025-01-01T00:00:00Z'");
      expect(await world.run()).toEqual({ scanned: 1, written: 1 });
      expect(
        (
          await pool.query<{ vm: string; vt: string }>(
            `SELECT
               (SELECT count(*)::text FROM verse_metrics WHERE updated_at > '2025-01-01T00:00:00Z') AS vm,
               (SELECT count(*)::text FROM verse_totals WHERE updated_at > '2025-01-01T00:00:00Z') AS vt`,
          )
        ).rows[0],
      ).toEqual({ vm: '0', vt: '1' });
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '80', lane: 'price', attempts: 0, last_error: null },
      ]);

      // Mixed batch: 80 unchanged, 81 verse_metrics-only change (ends_at),
      // 82 verse_totals-only change (raise_asset resolved from address).
      verses.push(
        fakeVerse({ chainId: CHAIN_A, verseId: 81n, ts: 1_700_000_100n, normal: 10n * E18 }),
        fakeVerse({ chainId: CHAIN_A, verseId: 82n, ts: 1_700_000_100n, normal: 10n * E18 }),
      );
      await world.run();
      await pool.query("UPDATE verse_metrics SET updated_at = '2025-01-01T00:00:00Z'");
      await pool.query("UPDATE verse_totals SET updated_at = '2025-01-01T00:00:00Z'");
      await pool.query('DELETE FROM dirty');
      await pool.query(`UPDATE verse_totals SET raise_asset = $1 WHERE verse_id = '82'`, [UUSD]);
      await pool.query("UPDATE verse_totals SET updated_at = '2025-01-01T00:00:00Z'");
      verses[1]!.endTime = (BigInt(verses[1]!.endTime) + 60n).toString();

      expect(await world.run()).toEqual({ scanned: 3, written: 3 });
      const vmUpdated = await pool.query<{ verse_id: string }>(
        `SELECT verse_id::text AS verse_id FROM verse_metrics
         WHERE updated_at > '2025-01-01T00:00:00Z' ORDER BY verse_id`,
      );
      const vtUpdated = await pool.query<{ verse_id: string }>(
        `SELECT verse_id::text AS verse_id FROM verse_totals
         WHERE updated_at > '2025-01-01T00:00:00Z' ORDER BY verse_id`,
      );
      expect(vmUpdated.rows.map((row) => row.verse_id)).toEqual(['81']);
      expect(vtUpdated.rows.map((row) => row.verse_id)).toEqual(['82']);
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '81', lane: 'price', attempts: 0, last_error: null },
        { chain_id: CHAIN_A, verse_id: '82', lane: 'price', attempts: 0, last_error: null },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('uses advanceProgress when available and falls back when omitted', async () => {
    const verse = fakeVerse({
      chainId: CHAIN_A,
      verseId: 91n,
      ts: 1_700_000_500n,
      normal: 10n * E18,
    });
    const world = await setupWorld([verse]);
    try {
      const progressCalls: Array<[number, bigint, bigint, bigint, bigint]> = [];
      const legacyCalls: string[] = [];
      const base = world.deps.watermark;
      await runStructureLane({
        ...world.deps,
        watermark: {
          readWatermark: (chainId) => base.readWatermark(chainId),
          advanceWatermark: async (chainId, ts, verseId) => {
            legacyCalls.push('advanceWatermark');
            return base.advanceWatermark(chainId, ts, verseId);
          },
          advanceScanned: async (chainId, ts, block) => {
            legacyCalls.push('advanceScanned');
            return base.advanceScanned(chainId, ts, block);
          },
          advanceProgress: async (chainId, ts, verseId, scannedTs, block) => {
            progressCalls.push([chainId, ts, verseId, scannedTs, block]);
            await base.advanceProgress!(chainId, ts, verseId, scannedTs, block);
          },
        },
      });
      expect(progressCalls).toEqual([[CHAIN_A, 1_700_000_500n, 91n, 1_700_000_500n, 777n]]);
      expect(legacyCalls).toEqual([]);

      await pool.query('TRUNCATE sync_state');
      await runStructureLane({
        ...world.deps,
        watermark: {
          readWatermark: (chainId) => base.readWatermark(chainId),
          advanceWatermark: async (chainId, ts, verseId) => {
            legacyCalls.push('advanceWatermark');
            return base.advanceWatermark(chainId, ts, verseId);
          },
          advanceScanned: async (chainId, ts, block) => {
            legacyCalls.push('advanceScanned');
            return base.advanceScanned(chainId, ts, block);
          },
        },
      });
      expect(legacyCalls).toEqual(['advanceWatermark', 'advanceScanned']);
      const { rows } = await pool.query<{
        last_activity_ts: string;
        last_activity_verse: string | null;
        scanned_through_ts: string;
        scanned_through_block: string;
      }>(
        `SELECT last_activity_ts::text, last_activity_verse::text,
                scanned_through_ts::text, scanned_through_block::text
         FROM sync_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(rows[0]).toEqual({
        last_activity_ts: '1700000500',
        last_activity_verse: '91',
        scanned_through_ts: '1700000500',
        scanned_through_block: '777',
      });
    } finally {
      await world.pool.end();
    }
  });
  it('updates omni_as_of without enqueueing dirty(price) on unchanged verses', async () => {
    const verses = Array.from({ length: 10 }, (_, index) =>
      fakeVerse({
        chainId: CHAIN_A,
        verseId: BigInt(101 + index),
        ts: 1_700_000_100n,
        normal: 10n * E18,
        holders: 3,
      }),
    );
    const world = await setupWorld(verses);
    setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
    for (let index = 0; index < 10; index += 1) {
      world.rpc.memecoinOf.set(String(101 + index), MEMECOIN_V7);
    }
    world.rpc.supplyOf.set(MEMECOIN_V7, 50n * E18);

    try {
      await world.run();
      await world.run();
      await pool.query("UPDATE verse_metrics SET updated_at = '2025-01-01T00:00:00Z'");
      await pool.query("UPDATE verse_totals SET updated_at = '2025-01-01T00:00:00Z'");
      await pool.query('DELETE FROM dirty');
      await pool.query('UPDATE sync_state SET last_activity_ts = 1700000200 WHERE chain_id = $1', [
        CHAIN_A,
      ]);
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         VALUES ($1, 101, 'price', 5, now() + interval '1 hour')`,
        [CHAIN_A],
      );

      let enqueueOrReviveCalls = 0;
      const baseDirty = world.deps.dirty;
      const replay = await runStructureLane({
        ...world.deps,
        dirty: {
          ...baseDirty,
          async enqueueOrReviveDirty(refs) {
            enqueueOrReviveCalls += refs.length;
            await baseDirty.enqueueOrReviveDirty?.(refs);
          },
        },
      });

      expect(replay).toEqual({ scanned: 10, written: 10 });
      expect(enqueueOrReviveCalls).toBe(0);
      const counts = await pool.query<{ vm: string; vt: string; as_of_200: string }>(
        `SELECT
           (SELECT count(*)::text FROM verse_metrics WHERE updated_at > '2025-01-01T00:00:00Z') AS vm,
           (SELECT count(*)::text FROM verse_totals WHERE updated_at > '2025-01-01T00:00:00Z') AS vt,
           (SELECT count(*)::text FROM verse_totals WHERE EXTRACT(EPOCH FROM omni_as_of)::bigint = 1700000200) AS as_of_200`,
      );
      expect(counts.rows[0]).toEqual({ vm: '0', vt: '10', as_of_200: '10' });
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '101', lane: 'price', attempts: 5, last_error: null },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('enqueues dirty(price) on verse_totals insert, raise_asset change, and landed_chain_ids expansion, but skips omni-only updates', async () => {
    const verses = [
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 120n,
        ts: 1_700_000_100n,
        normal: 10n * E18,
        holders: 3,
      }),
    ];
    const world = await setupWorld(verses);
    setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
    world.rpc.memecoinOf.set('120', MEMECOIN_V7);
    world.rpc.supplyOf.set(MEMECOIN_V7, 50n * E18);

    try {
      await world.run();
      await world.run();

      // omni_holders / size_uasset-only rewrite on verse_totals skips dirty(price).
      await pool.query('DELETE FROM dirty');
      await pool.query(
        "UPDATE verse_totals SET size_uasset = 0, omni_holders = 999, updated_at = '2025-01-01T00:00:00Z' WHERE verse_id = '120'",
      );
      await pool.query("UPDATE verse_metrics SET updated_at = '2025-01-01T00:00:00Z'");
      await world.run();
      expect(await dirtyRows(pool)).toEqual([]);
      expect(await metricsRow(pool, 120n, CHAIN_A)).toMatchObject({
        size_uasset: (10n * E18).toString(),
        omni_holders: 3,
      });

      // Missing verse_totals row (verse_metrics unchanged) inserts totals and enqueues dirty(price).
      await pool.query('DELETE FROM dirty');
      await pool.query("DELETE FROM verse_totals WHERE verse_id = '120'");
      await pool.query("UPDATE verse_metrics SET updated_at = '2025-01-01T00:00:00Z'");
      await world.run();
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '120', lane: 'price', attempts: 0, last_error: null },
      ]);

      // Expanding landed_chain_ids via a sibling row enqueues dirty(price) without rewriting CHAIN_A verse_metrics.
      await pool.query('DELETE FROM dirty');
      await pool.query("UPDATE verse_metrics SET updated_at = '2025-01-01T00:00:00Z'");
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage, genesis_raised, leverage_interest, local_holders)
         VALUES ('120', $1, 'genesis', 0, 0, 2)`,
        [CHAIN_B],
      );
      await world.run();
      expect(await metricsRow(pool, 120n, CHAIN_A)).toMatchObject({
        landed_chain_ids: [CHAIN_B, CHAIN_A],
      });
      const vmChanged = await pool.query<{ count: string }>(
        `SELECT count(*)::text AS count FROM verse_metrics
         WHERE chain_id = $1 AND updated_at > '2025-01-01T00:00:00Z'`,
        [CHAIN_A],
      );
      expect(vmChanged.rows[0]?.count).toBe('0');
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '120', lane: 'price', attempts: 0, last_error: null },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('rolls back verse_totals and verse_metrics atomically when dirty(price) enqueue fails, then enqueues on retry', async () => {
    const verses = [
      fakeVerse({ chainId: CHAIN_A, verseId: 130n, ts: 1_700_000_100n, normal: 10n * E18 }),
    ];
    const world = await setupWorld(verses);
    setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
    world.rpc.memecoinOf.set('130', MEMECOIN_V7);
    world.rpc.supplyOf.set(MEMECOIN_V7, 50n * E18);

    try {
      await world.run();
      await pool.query('DELETE FROM dirty');
      await pool.query(`UPDATE verse_totals SET raise_asset = $1 WHERE verse_id = '130'`, [UUSD]);
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         VALUES ($1, 130, 'structure', 0, now())`,
        [CHAIN_A],
      );
      await pool.query(`
        CREATE OR REPLACE FUNCTION fail_price_dirty_trigger() RETURNS trigger AS $$
        BEGIN
          IF NEW.lane = 'price' THEN
            RAISE EXCEPTION 'injected dirty(price) failure';
          END IF;
          RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
        CREATE TRIGGER fail_price_dirty
        BEFORE INSERT OR UPDATE ON dirty
        FOR EACH ROW EXECUTE FUNCTION fail_price_dirty_trigger();
      `);

      // Case 1: verse_totals-only change rolls back atomically; dirty(structure) stays queued.
      await world.run();
      expect(await metricsRow(pool, 130n, CHAIN_A)).toMatchObject({ raise_asset: UUSD });
      expect(await dirtyRows(pool)).toEqual([
        {
          chain_id: CHAIN_A,
          verse_id: '130',
          lane: 'structure',
          attempts: 1,
          last_error: expect.stringContaining('injected dirty(price) failure'),
        },
      ]);

      await pool.query('DROP TRIGGER fail_price_dirty ON dirty');
      await pool.query("UPDATE dirty SET next_attempt_at = now() WHERE lane = 'structure'");
      await world.run();
      expect(await metricsRow(pool, 130n, CHAIN_A)).toMatchObject({ raise_asset: 'UUSD' });
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '130', lane: 'price', attempts: 0, last_error: null },
      ]);

      // Case 2: verse_metrics-only change rolls back atomically; dirty(structure) retries cleanly.
      await pool.query('DELETE FROM dirty');
      const nextEnd = (BigInt(verses[0]!.endTime) + 120n).toString();
      const prevEnd = verses[0]!.endTime;
      verses[0]!.endTime = nextEnd;
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         VALUES ($1, 130, 'structure', 0, now())`,
        [CHAIN_A],
      );
      await pool.query(`
        CREATE TRIGGER fail_price_dirty
        BEFORE INSERT OR UPDATE ON dirty
        FOR EACH ROW EXECUTE FUNCTION fail_price_dirty_trigger();
      `);

      await world.run();
      expect(epochOf((await metricsRow(pool, 130n, CHAIN_A))?.ends_at ?? null)).toBe(
        Number(prevEnd),
      );
      expect(await dirtyRows(pool)).toEqual([
        {
          chain_id: CHAIN_A,
          verse_id: '130',
          lane: 'structure',
          attempts: 1,
          last_error: expect.stringContaining('injected dirty(price) failure'),
        },
      ]);

      await pool.query('DROP TRIGGER fail_price_dirty ON dirty');
      await pool.query("UPDATE dirty SET next_attempt_at = now() WHERE lane = 'structure'");
      await world.run();
      expect(epochOf((await metricsRow(pool, 130n, CHAIN_A))?.ends_at ?? null)).toBe(
        Number(nextEnd),
      );
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '130', lane: 'price', attempts: 0, last_error: null },
      ]);
    } finally {
      await pool.query('DROP TRIGGER IF EXISTS fail_price_dirty ON dirty');
      await pool.query('DROP FUNCTION IF EXISTS fail_price_dirty_trigger()');
      await world.pool.end();
    }
  });

  it('uses the round-start sync timestamp for the scan window without reading the watermark again', async () => {
    const row = fakeVerse({
      chainId: CHAIN_A,
      verseId: 71n,
      ts: 1_700_001_000n,
      normal: 1n * E18,
      holders: 2,
    });
    const verse: VerseRow = {
      id: row.id,
      chainId: row.chainId,
      verseId: BigInt(row.verseId),
      uAsset: row.uAsset,
      stage: row.stage,
      flashGenesis: row.flashGenesis,
      genesisRaised: BigInt(row.totalGenesisFunds),
      leverageInterest: BigInt(row.totalLeveragedInterest),
      creditInterest: BigInt(row.totalCreditInterest),
      leveragedDebt: BigInt(row.totalLeveragedDebt),
      preorderRaised: BigInt(row.totalPreorderFunds),
      participantCount: row.participantCount,
      endTime: BigInt(row.endTime),
      unlockTime: BigInt(row.unlockTime),
      registeredAtTimestamp: BigInt(row.registeredAtTimestamp),
      omnichainIds: row.omnichainIds.map((chainId) => BigInt(chainId)),
      lastActivityAt: BigInt(row.lastActivityAt),
    };
    const world = await setupWorld([row]);
    try {
      await pool.query(
        `INSERT INTO sync_state
           (chain_id, last_activity_ts, scanned_through_ts, scanned_through_block, updated_at)
         VALUES ($1, 1700001500, 0, 0, now())
         ON CONFLICT (chain_id) DO UPDATE SET last_activity_ts = EXCLUDED.last_activity_ts`,
        [CHAIN_A],
      );
      const sinceCalls: Array<{ chainId: number; since: bigint }> = [];
      const reader: GraphReader = {
        async *fetchChangedVerses(chainId, since) {
          sinceCalls.push({ chainId, since });
          yield { verses: [verse], headBlock: 900n };
        },
        async fetchVersesByIds() {
          return { verses: [], headBlock: 0n };
        },
      };
      let readWatermarkCalls = 0;
      const baseWatermark = world.deps.watermark;
      await runStructureLane({
        ...world.deps,
        reader,
        watermark: {
          ...baseWatermark,
          readWatermark: async (chainId) => {
            readWatermarkCalls += 1;
            return baseWatermark.readWatermark(chainId);
          },
        },
      });
      expect(sinceCalls).toContainEqual({ chainId: CHAIN_A, since: 1_700_000_900n });
      expect(
        sinceCalls.filter((call) => call.chainId !== CHAIN_A).every((call) => call.since === 0n),
      ).toBe(true);
      expect(readWatermarkCalls).toBe(0);
    } finally {
      await world.pool.end();
    }
  });
});

afterEach(async () => {
  await Promise.all(openServers.splice(0).map((server) => server.close()));
});
