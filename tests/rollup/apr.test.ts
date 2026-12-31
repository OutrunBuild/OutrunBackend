import { createServer } from 'node:http';
import { Pool } from 'pg';
import { pino } from 'pino';
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { loadConfig } from '../../src/config.ts';
import { createRollupGraphReader, type RollupGraphReader } from '../../src/lanes/rollup.ts';
import { createAprWriter } from '../../src/lanes/rollup/apr.ts';
import {
  CHAIN_A,
  CHAIN_B,
  NOW,
  MINUTE,
  HOUR,
  DAY,
  E18,
  VAULT_1,
  VAULT_2,
  VAULT_3,
  VAULT_4,
  databaseUrl,
  FakeRollupGraph,
  openServers,
  setupWorld,
  metricRow,
  seedVerse,
  vaulted,
  vaultRow,
} from '../helpers/rollup-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('rollup lane: APR', () => {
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

  it('aborts the round on an unreachable pool during an APR write', async () => {
    const world = await setupWorld();
    try {
      await seedVerse(world.pool, { verseId: 21n, chainId: CHAIN_A, landed: [CHAIN_A] });
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 21n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
        }),
      );
      const original = world.pool.query.bind(world.pool);
      let aprWrites = 0;
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        if (String(text).includes('SET staking_apr =')) {
          aprWrites += 1;
          return Promise.reject(
            Object.assign(new Error('Connection terminated unexpectedly'), { code: 'ECONNRESET' }),
          );
        }
        return original(text as never, params as never);
      }) as typeof world.pool.query);

      await expect(world.run()).rejects.toThrow('Connection terminated unexpectedly');
      // The first APR row write aborts the round; the per-vault degrade path
      // would otherwise turn the outage into one failed query per vault.
      expect(aprWrites).toBe(1);
    } finally {
      await world.pool.end();
    }
  });

  it('writes an APR page in 100-row batches instead of one statement per vault', async () => {
    const world = await setupWorld();
    try {
      const vaultCount = 250;
      for (let index = 0; index < vaultCount; index += 1) {
        const verseId = BigInt(1_000 + index);
        const vault = `0x${(index + 1).toString(16).padStart(40, '0')}`;
        await seedVerse(world.pool, { verseId, chainId: CHAIN_A, landed: [CHAIN_A] });
        world.graphA.vaultedVerses.push(vaulted(CHAIN_A, verseId, vault));
        world.graphA.vaults.push(
          vaultRow({
            chainId: CHAIN_A,
            vault,
            deployedAt: NOW - 30n * DAY,
            lastRateAt: NOW,
          }),
        );
      }
      const original = world.pool.query.bind(world.pool);
      let batchStatements = 0;
      let singleStatements = 0;
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        const sql = String(text);
        if (sql.includes('SET staking_apr = v.apr')) batchStatements += 1;
        else if (sql.includes('SET staking_apr = $2::numeric')) singleStatements += 1;
        return original(text as never, params as never);
      }) as typeof world.pool.query);

      const result = await world.run();

      expect(result.written).toBe(vaultCount);
      // 250 rows through three statements; no per-vault round trips.
      expect(batchStatements).toBe(3);
      expect(singleStatements).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('writes APR from the Vault row with the three states: young vault null, flat window 0, computed ratio', async () => {
    const world = await setupWorld();
    try {
      await seedVerse(pool, { verseId: 11n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await seedVerse(pool, { verseId: 12n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await seedVerse(pool, { verseId: 13n, chainId: CHAIN_A, landed: [CHAIN_A, CHAIN_B] });
      await seedVerse(pool, { verseId: 13n, chainId: CHAIN_B, landed: [CHAIN_A, CHAIN_B] });
      await seedVerse(pool, { verseId: 14n, chainId: CHAIN_A, landed: [CHAIN_A], apr: '1.500000' });

      world.graphA.vaultedVerses.push(
        vaulted(CHAIN_A, 11n, VAULT_1),
        vaulted(CHAIN_A, 12n, VAULT_2),
        vaulted(CHAIN_A, 13n, VAULT_3),
        vaulted(CHAIN_A, 14n, VAULT_4),
      );
      // Verse 11: deployed 3 days ago — the 7-day window has not opened.
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 3n * DAY,
          lastRateAt: NOW - 3n * DAY,
        }),
      );
      // Verse 12: the rate did not move inside the window — a real zero.
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_2,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: 1_050n * 10n ** 15n,
        }),
      );
      // Verse 13: +5% over 7 days -> 0.05 x 365 / 7 = 2.607142 (ratio, 6dp).
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_3,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        }),
      );
      // Verse 14: the last accrual is older than the whole window — a real zero.
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_4,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW - 10n * DAY,
        }),
      );

      const result = await world.run();
      // Verse 11 records only its accrual anchor (APR stays NULL).
      expect(result).toMatchObject({ scanned: 4, written: 4 });
      expect((await metricRow(pool, 11n, CHAIN_A))?.staking_apr).toBeNull();
      expect((await metricRow(pool, 12n, CHAIN_A))?.staking_apr).toBe('0.000000');
      expect((await metricRow(pool, 13n, CHAIN_A))?.staking_apr).toBe('2.607142');
      expect((await metricRow(pool, 13n, CHAIN_B))?.staking_apr).toBe('2.607142');
      // Two landed rows share one verse-level APR row.
      const { rows: totalsRows } = await pool.query<{ count: string }>(
        `SELECT count(*)::text AS count FROM verse_totals WHERE verse_id = '13'`,
      );
      expect(totalsRows[0]?.count).toBe('1');
      expect((await metricRow(pool, 14n, CHAIN_A))?.staking_apr).toBe('0.000000');
      const { rows: anchors } = await pool.query<{ last_rate_at: string | null }>(
        `SELECT last_rate_at::text AS last_rate_at FROM verse_totals WHERE verse_id = '13'`,
      );
      expect(anchors[0]?.last_rate_at).toBe(NOW.toString());
    } finally {
      await world.pool.end();
    }
  });

  it('reads only vaults whose lastRateAt moved after the first sweep', async () => {
    const world = await setupWorld();
    try {
      await seedVerse(pool, { verseId: 31n, chainId: CHAIN_A, landed: [CHAIN_A] });
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 31n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
        }),
      );
      // 1,500 settled vaults that did not accrue recently: they belong to the
      // first sweep (two Graph pages), not to the hourly change set. A full
      // walk would need two pages here and fail the count below.
      for (let i = 0; i < 1_500; i += 1) {
        const vault = `0x${(0x1000 + i).toString(16).padStart(40, '0')}`;
        world.graphA.vaults.push(
          vaultRow({
            chainId: CHAIN_A,
            vault,
            deployedAt: NOW - 60n * DAY,
            lastRateAt: NOW - 30n * DAY,
          }),
        );
      }

      await world.run(); // first round: the sweep walks every vault once
      for (const graph of [world.graphA, world.graphB, world.graphC]) graph.requests.length = 0;

      world.clock.now = NOW + HOUR;
      const changed = world.graphA.vaults.find((row) => row.vault === VAULT_1.toLowerCase());
      changed!.lastRateAt = (NOW + HOUR).toString();
      changed!.lastRate = (1_100n * 10n ** 15n).toString();

      const result = await world.run();
      const vaultQueries = world.graphA.requests.filter((request) =>
        request.query.includes('vaults('),
      );
      // One page for the single changed vault, not two pages for the settled set.
      expect(vaultQueries).toHaveLength(1);
      // The request must be the watermark-filtered one, not an unconditional walk.
      expect(vaultQueries[0]?.variables.since).not.toBeUndefined();
      // VAULT_1 was already mapped in round 1 on this reader instance, so round 2 hits the cache.
      expect(
        world.graphA.requests.filter((request) => request.query.includes('yieldVault_in')),
      ).toHaveLength(0);
      // One probe per chain per round is the floor; it does not grow with the
      // 1,500 settled vaults. B/C have nothing changed, so their probe is empty.
      expect(
        world.graphB.requests.filter((request) => request.query.includes('vaults(')),
      ).toHaveLength(1);
      expect(
        world.graphC.requests.filter((request) => request.query.includes('vaults(')),
      ).toHaveLength(1);
      expect(result.scanned).toBe(1);
      // +10% over the 7d window -> 0.10 x 365 / 7 = 5.214285 (truncated, 6dp).
      expect((await metricRow(pool, 31n, CHAIN_A))?.staking_apr).toBe('5.214285');
    } finally {
      await world.pool.end();
    }
  });

  it('caps the changed-vault walk at 50 pages and resumes from the last processed rate', async () => {
    const world = await setupWorld();
    try {
      await seedVerse(pool, { verseId: 81n, chainId: CHAIN_A, landed: [CHAIN_A] });
      const pageSize = 1000;
      const rateBase = NOW - 1_000n;
      const changedRequests: Array<{ chainId: number; afterId: string }> = [];
      const fakeReader: RollupGraphReader = {
        async fetchHourBuckets() {
          return [];
        },
        async fetchVaultsChangedPage(chainId, _sinceSec, afterId) {
          if (chainId !== CHAIN_A) {
            return { rows: [], headTimestamp: NOW, hasIndexingErrors: false };
          }
          const pageIndex = changedRequests.length;
          changedRequests.push({ chainId, afterId });
          const lastRateAt = rateBase + BigInt(pageIndex);
          const rows = Array.from({ length: pageSize }, (_, index) => ({
            id: `421614-81-${String(pageIndex).padStart(3, '0')}-${String(index).padStart(4, '0')}`,
            vault: VAULT_1,
            deployedAt: NOW - 30n * DAY,
            lastRate: 2n * E18,
            lastRateAt,
            startRate7d: E18,
          }));
          return { rows, headTimestamp: NOW, hasIndexingErrors: false };
        },
        async fetchVaultsPage() {
          return { rows: [], headTimestamp: NOW, hasIndexingErrors: false };
        },
        async fetchVerseIdsByVault(_chainId, vaults) {
          return new Map(vaults.map((vault) => [vault.toLowerCase(), 81n]));
        },
      };
      world.deps.reader = fakeReader;

      await world.run();

      // The 51st page is not requested: the round stops at the page budget.
      expect(changedRequests).toHaveLength(50);
      const { rows } = await pool.query<{ changed_through: string | null }>(
        `SELECT changed_through::text AS changed_through FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      // The watermark is the last processed rate, not the first page's head;
      // the next round re-reads from there with overlap.
      expect(rows[0]?.changed_through).toBe((rateBase + 49n).toString());
    } finally {
      await world.pool.end();
    }
  });

  it('keeps an accrual that appears only after the indexer head catches up', async () => {
    const world = await setupWorld();
    try {
      await seedVerse(pool, { verseId: 61n, chainId: CHAIN_A, landed: [CHAIN_A] });
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 61n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW - 20n * MINUTE,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        }),
      );
      // The indexer head is 30 minutes behind: the accrual 20 minutes ago is not
      // visible yet, so the first round cannot read it. The head arrives as a
      // BigInt string here, exercising both wire shapes.
      world.graphA.headTimestamp = NOW - 30n * MINUTE;
      world.graphA.headTimestampAsString = true;
      await world.run();
      expect((await metricRow(pool, 61n, CHAIN_A))?.staking_apr).toBeNull();
      const { rows } = await pool.query<{ changed_through: string | null }>(
        `SELECT changed_through::text AS changed_through FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(rows[0]?.changed_through).toBe((NOW - 30n * MINUTE).toString());

      // Next round: the indexer caught up. The watermark is the previous indexed
      // head, so the query still reaches back before the missed accrual.
      world.clock.now = NOW + HOUR;
      world.graphA.headTimestamp = NOW + HOUR;
      world.graphA.headTimestampAsString = false;
      await world.run();
      expect((await metricRow(pool, 61n, CHAIN_A))?.staking_apr).toBe('2.607142');
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the watermark when the response carries no head', async () => {
    const world = await setupWorld();
    try {
      world.graphA.headTimestamp = null;
      await seedVerse(pool, { verseId: 71n, chainId: CHAIN_A, landed: [CHAIN_A] });
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 71n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        }),
      );
      await world.run();
      expect((await metricRow(pool, 71n, CHAIN_A))?.staking_apr).toBe('2.607142');
      // A missing head cannot prove coverage: the watermark must stay at the
      // initial value so the next round re-reads the same window.
      const { rows } = await pool.query<{ changed_through: string | null }>(
        `SELECT changed_through::text AS changed_through FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(rows[0]?.changed_through).toBe((NOW - 10n * MINUTE).toString());
    } finally {
      await world.pool.end();
    }
  });

  it('does not skip a later-visible accrual after a null-head round', async () => {
    const world = await setupWorld();
    try {
      world.graphA.headTimestamp = NOW;
      await world.run(); // complete the sweep at the real head NOW
      await seedVerse(pool, { verseId: 161n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '161'`,
        [(NOW - 10n * DAY).toString()],
      );

      // Round 2: no `_meta` head. The watermark must not advance to the wall
      // clock, or round 3 would start after an accrual that only becomes
      // visible once the indexer catches up.
      world.clock.now = NOW + HOUR;
      world.graphA.headTimestamp = null;
      await world.run();
      const { rows: afterNull } = await pool.query<{ changed_through: string | null }>(
        `SELECT changed_through::text AS changed_through FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(afterNull[0]?.changed_through).toBe(NOW.toString());

      // The accrual lands after the null-head round; round 3 must still see it.
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 161n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 60n * DAY,
          lastRateAt: NOW + 30n * MINUTE,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        }),
      );
      world.clock.now = NOW + 2n * HOUR;
      world.graphA.headTimestamp = NOW + 2n * HOUR;
      const result = await world.run();
      expect(result.written).toBe(1);
      expect((await metricRow(pool, 161n, CHAIN_A))?.staking_apr).toBe('2.607142');
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the sweep cursor and skips decay when a sweep page mapping read fails', async () => {
    const world = await setupWorld();
    try {
      world.graphA.headTimestamp = null;
      // One old vault: the change probe is empty, so only the sweep reads it.
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_2,
          deployedAt: NOW - 60n * DAY,
          lastRateAt: NOW - 30n * DAY,
        }),
      );
      await seedVerse(pool, { verseId: 81n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '81'`,
        [(NOW - 10n * DAY).toString()],
      );

      world.graphA.failVerseMap = true;
      const failed = await world.run();
      expect(failed.written).toBe(0);
      expect((await metricRow(pool, 81n, CHAIN_A))?.staking_apr).toBe('1.500000');
      const state = () =>
        pool
          .query<{ sweep_cursor: string | null; swept_at: string | null }>(
            `SELECT sweep_cursor, swept_at::text AS swept_at
             FROM rollup_apr_state WHERE chain_id = $1`,
            [CHAIN_A],
          )
          .then(({ rows }) => rows[0]);
      // '' marks a started sweep whose first page failed; it resumes next round.
      expect((await state())?.sweep_cursor).toBe('');
      expect((await state())?.swept_at).toBeNull();

      world.graphA.failVerseMap = false;
      world.graphA.headTimestamp = NOW; // a real sweep can now prove the head
      const healed = await world.run();
      expect(healed.written).toBe(1); // the decay applies once the sweep can read
      expect((await metricRow(pool, 81n, CHAIN_A))?.staking_apr).toBe('0.000000');
      expect((await state())?.swept_at).not.toBeNull();
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the stored APR when the indexed head is stale, then decays once it is fresh', async () => {
    const world = await setupWorld();
    try {
      await seedVerse(pool, { verseId: 121n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '121'`,
        [(NOW - 10n * DAY).toString()],
      );
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 121n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 60n * DAY,
          lastRateAt: NOW - 10n * DAY,
        }),
      );
      // The indexer is two hours behind: "no newer accrual" cannot be proved.
      world.graphA.headTimestamp = NOW - 2n * HOUR;
      const stale = await world.run();
      expect(stale.written).toBe(0);
      expect((await metricRow(pool, 121n, CHAIN_A))?.staking_apr).toBe('1.500000');
      const { rows: staleState } = await pool.query<{
        swept_head: string | null;
        sweep_cursor: string | null;
      }>(
        `SELECT swept_head::text AS swept_head, sweep_cursor
         FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(staleState[0]?.swept_head).toBeNull();
      // A stale short page must reset the cursor so the next round re-sweeps.
      expect(staleState[0]?.sweep_cursor).toBeNull();

      // Once the indexer catches up, the sweep proves the window and the same
      // row is allowed to decay.
      world.graphA.headTimestamp = NOW;
      world.clock.now = NOW + 30n * MINUTE;
      const fresh = await world.run();
      expect(fresh.written).toBe(1);
      expect((await metricRow(pool, 121n, CHAIN_A))?.staking_apr).toBe('0.000000');
      const { rows: freshState } = await pool.query<{ swept_head: string | null }>(
        `SELECT swept_head::text AS swept_head FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(freshState[0]?.swept_head).toBe(NOW.toString());
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the stored APR while the subgraph reports indexing errors, then decays once clear', async () => {
    const world = await setupWorld();
    try {
      await seedVerse(pool, { verseId: 131n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '131'`,
        [(NOW - 10n * DAY).toString()],
      );
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 131n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 60n * DAY,
          lastRateAt: NOW - 10n * DAY,
        }),
      );
      world.graphA.hasIndexingErrors = true;
      const errored = await world.run();
      expect(errored.written).toBe(0);
      expect((await metricRow(pool, 131n, CHAIN_A))?.staking_apr).toBe('1.500000');
      const { rows: erroredState } = await pool.query<{
        swept_head: string | null;
        changed_through: string | null;
      }>(
        `SELECT swept_head::text AS swept_head, changed_through::text AS changed_through
         FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(erroredState[0]?.swept_head).toBeNull();
      // The indexing-error page must not advance the watermark: the next round
      // has to re-read the same window.
      expect(erroredState[0]?.changed_through).toBe((NOW - 10n * MINUTE).toString());

      world.graphA.hasIndexingErrors = false;
      const healed = await world.run();
      expect(healed.written).toBe(1);
      expect((await metricRow(pool, 131n, CHAIN_A))?.staking_apr).toBe('0.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the decay open across a fresh incremental round after the weekly sweep', async () => {
    const world = await setupWorld();
    try {
      world.graphA.headTimestamp = NOW;
      await world.run(); // first sweep completes at the real head NOW
      await seedVerse(pool, { verseId: 141n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '141'`,
        [(NOW - 10n * DAY).toString()],
      );

      // Two hours later the head is fresh again while the weekly sweep is not
      // due. The completed-sweep proof comes from an earlier round; the current
      // freshness comes from this incremental round, so the quiet row must still decay.
      world.clock.now = NOW + 2n * HOUR;
      world.graphA.headTimestamp = NOW + 2n * HOUR;
      const result = await world.run();
      expect(result.written).toBe(1);
      expect((await metricRow(pool, 141n, CHAIN_A))?.staking_apr).toBe('0.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('marks the chain degraded when the incremental head is stale', async () => {
    const world = await setupWorld();
    try {
      world.graphA.headTimestamp = NOW;
      await world.run(); // first sweep completes at the real head NOW
      await seedVerse(pool, { verseId: 151n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '151'`,
        [(NOW - 10n * DAY).toString()],
      );

      // The head does not move and the weekly sweep is not due: the lane cannot
      // prove the current source is fresh, so the decay must stay closed and the
      // round must count as degraded for the per-chain failure counter.
      world.clock.now = NOW + 2n * HOUR;
      const result = await world.run();
      expect(result.written).toBe(0);
      expect((await metricRow(pool, 151n, CHAIN_A))?.staking_apr).toBe('1.500000');
      const { rows } = await pool.query<{ failures: number }>(
        `SELECT failures FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(rows[0]?.failures).toBe(1);
    } finally {
      await world.pool.end();
    }
  });

  it('forces a fresh sweep when the stored state has no sweep head', async () => {
    const world = await setupWorld();
    try {
      world.graphA.headTimestamp = NOW;
      await world.run(); // completed sweep at NOW
      await pool.query(`UPDATE rollup_apr_state SET swept_head = NULL WHERE chain_id = $1`, [
        CHAIN_A,
      ]);
      await seedVerse(pool, { verseId: 171n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '171'`,
        [(NOW - 10n * DAY).toString()],
      );
      const result = await world.run();
      expect(result.written).toBe(1);
      expect((await metricRow(pool, 171n, CHAIN_A))?.staking_apr).toBe('0.000000');
      const { rows } = await pool.query<{ swept_head: string | null }>(
        `SELECT swept_head::text AS swept_head FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(rows[0]?.swept_head).toBe(NOW.toString());
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the decay closed while a re-sweep is in flight without a sweep head', async () => {
    const world = await setupWorld();
    world.deps.sweepPagesPerRound = 1;
    world.deps.bootstrapPagesPerRound = 1;
    try {
      world.graphA.headTimestamp = NOW;
      await world.run(); // completed empty sweep at NOW
      await pool.query(`UPDATE rollup_apr_state SET swept_head = NULL WHERE chain_id = $1`, [
        CHAIN_A,
      ]);
      for (let i = 0; i < 1_500; i += 1) {
        const vault = `0x${(0x1000 + i).toString(16).padStart(40, '0')}`;
        world.graphA.vaults.push(
          vaultRow({
            chainId: CHAIN_A,
            vault,
            deployedAt: NOW - 60n * DAY,
            lastRateAt: NOW - 30n * DAY,
          }),
        );
      }
      await seedVerse(pool, { verseId: 181n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '181'`,
        [(NOW - 10n * DAY).toString()],
      );
      const result = await world.run();
      expect(result.written).toBe(0);
      expect((await metricRow(pool, 181n, CHAIN_A))?.staking_apr).toBe('1.500000');
      const { rows } = await pool.query<{
        swept_head: string | null;
        sweep_cursor: string | null;
      }>(
        `SELECT swept_head::text AS swept_head, sweep_cursor
         FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(rows[0]?.swept_head).toBeNull();
      expect(rows[0]?.sweep_cursor).not.toBeNull();
    } finally {
      await world.pool.end();
    }
  });

  it('decays per chain: a degraded chain keeps its value, a fresh one decays', async () => {
    const world = await setupWorld();
    try {
      await world.run(); // both chains complete the empty sweep: swept_at fresh, failures 0
      await seedVerse(pool, { verseId: 91n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await seedVerse(pool, { verseId: 92n, chainId: CHAIN_B, landed: [CHAIN_B] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '91'`,
        [(NOW - 10n * DAY).toString()],
      );
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 84532
         WHERE verse_id = '92'`,
        [(NOW - 10n * DAY).toString()],
      );

      world.graphA.failVaultReads = true; // chain A's anchors are not proved fresh
      const degraded = await world.run();
      expect(degraded.written).toBe(1); // chain B's row decays, chain A's does not
      expect((await metricRow(pool, 92n, CHAIN_B))?.staking_apr).toBe('0.000000');
      expect((await metricRow(pool, 91n, CHAIN_A))?.staking_apr).toBe('1.500000');

      world.graphA.failVaultReads = false;
      const healed = await world.run();
      expect(healed.written).toBe(1);
      expect((await metricRow(pool, 91n, CHAIN_A))?.staking_apr).toBe('0.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('reports a health error only after repeated degraded rounds', async () => {
    const world = await setupWorld();
    try {
      world.graphA.failVaultReads = true;
      await world.run(); // failures 1
      await world.run(); // failures 2
      await expect(world.run()).rejects.toThrow('degraded for 3 consecutive rounds'); // failures 3

      world.graphA.failVaultReads = false;
      const healed = await world.run();
      const { rows } = await pool.query<{ failures: number }>(
        `SELECT failures FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(rows[0]?.failures).toBe(0);
      expect(healed.written).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('hands a missing verse_totals row to the structure lane and retries the write', async () => {
    const world = await setupWorld();
    try {
      await world.run(); // sweep complete, watermark stored, chain clean
      await seedVerse(pool, { verseId: 101n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(`DELETE FROM verse_totals WHERE verse_id = '101'`);
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 101n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        }),
      );
      for (const graph of [world.graphA, world.graphB, world.graphC]) graph.requests.length = 0;

      const first = await world.run();
      expect(first.written).toBe(0);
      const { rows: queued } = await pool.query<{ verse_id: string }>(
        `SELECT verse_id::text AS verse_id FROM dirty WHERE lane = 'structure' AND chain_id = 421614`,
      );
      expect(queued.map((row) => row.verse_id)).toEqual(['101']);
      // The watermark rewound onto the missed accrual instead of stepping over it.
      const { rows: state } = await pool.query<{ changed_through: string | null }>(
        `SELECT changed_through::text AS changed_through FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(state[0]?.changed_through).toBe((NOW - 1n).toString());

      // The structure lane's repair: the totals row exists again and the queue
      // entry is settled (the structure lane clears it; simulated here).
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids)
         VALUES ('101', 'UUSD', false, ARRAY[421614]::int[])`,
      );
      await pool.query(`DELETE FROM dirty WHERE lane = 'structure' AND verse_id = '101'`);

      const second = await world.run();
      expect(second.written).toBe(1);
      expect((await metricRow(pool, 101n, CHAIN_A))?.staking_apr).toBe('2.607142');
    } finally {
      await world.pool.end();
    }
  });

  it('checks missing verse_totals rows inside the batch CTE without pacing dirty inserts', async () => {
    const world = await setupWorld();
    try {
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids, staking_apr, last_rate_at, apr_chain_id)
         SELECT g::numeric, 'UUSD', false, ARRAY[421614]::int[], 2.607142, $1::bigint, 421614
         FROM generate_series(10001, 11000) AS g`,
        [NOW.toString()],
      );
      const vaults = Array.from({ length: 1_000 }, (_, index) => {
        const id = 10_001 + index;
        return {
          id: `${CHAIN_A}-${id}`,
          vault: `0x${id.toString(16).padStart(40, '0')}`,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        };
      });
      const mapping = new Map(vaults.map((row, index) => [row.vault, BigInt(10_001 + index)]));
      const sqls: string[] = [];
      const origQuery = world.pool.query.bind(world.pool);
      const spyPool = {
        query: (text: string, params?: unknown[]) => {
          sqls.push(String(text));
          return origQuery(text as never, params as never);
        },
      } as unknown as Pool;
      let paceRows = 0;
      const warns: Array<{ obj: unknown; msg: string | undefined }> = [];
      const log = pino({ enabled: false });
      log.warn = ((obj: unknown, msg?: string) => {
        warns.push({ obj, msg });
      }) as typeof log.warn;
      const makeWriter = () =>
        createAprWriter({
          deps: {
            pool: spyPool,
            config: world.deps.config,
            reader: {
              fetchHourBuckets: async () => [],
              fetchVaultsChangedPage: async () => ({
                rows: [],
                headTimestamp: NOW,
                hasIndexingErrors: false,
              }),
              fetchVaultsPage: async () => ({
                rows: [],
                headTimestamp: NOW,
                hasIndexingErrors: false,
              }),
              fetchVerseIdsByVault: async () => mapping,
            },
          },
          log,
          now: NOW,
          pacer: {
            pace: async (rows: number) => {
              paceRows += rows;
            },
          },
          resolvedApr: new Set(),
          aprTouched: new Set(),
          writtenVerses: new Set(),
          decayExcludedChains: [],
        });

      const unchanged = await makeWriter()(CHAIN_A, vaults, true);
      expect(unchanged.ok).toBe(true);
      expect(unchanged.noWrite).toHaveLength(1_000);
      expect(unchanged.missingQueued).toBe(0);
      expect(unchanged.minUnsettleAnchor).toBe(NOW);
      expect(sqls).toHaveLength(10);
      expect(sqls.filter((sql) => sql.trimStart().startsWith('INSERT INTO dirty'))).toHaveLength(0);
      expect(paceRows).toBe(0);
      expect(warns).toHaveLength(0);

      await pool.query(`DELETE FROM verse_totals WHERE verse_id IN ('10050', '10950')`);
      await pool.query(`UPDATE verse_totals SET staking_apr = 1.000000 WHERE verse_id = '10123'`);
      sqls.length = 0;
      paceRows = 0;
      warns.length = 0;

      const withMissing = await makeWriter()(CHAIN_A, vaults, true);
      expect(withMissing.ok).toBe(true);
      expect(withMissing.noWrite).toHaveLength(999);
      expect(withMissing.missingQueued).toBe(2);
      expect(sqls).toHaveLength(10);
      expect(sqls.filter((sql) => sql.trimStart().startsWith('INSERT INTO dirty'))).toHaveLength(0);
      expect(paceRows).toBe(1);
      expect(warns).toEqual([
        {
          obj: { chainId: CHAIN_A, count: 2 },
          msg: 'rollup lane queued missing verse_totals rows for the structure lane',
        },
      ]);
      const { rows: dirtyRows } = await pool.query<{ verse_id: string }>(
        `SELECT verse_id::text AS verse_id FROM dirty WHERE lane = 'structure' AND chain_id = $1 ORDER BY verse_id ASC`,
        [CHAIN_A],
      );
      expect(dirtyRows.map((row) => row.verse_id)).toEqual(['10050', '10950']);

      sqls.length = 0;
      paceRows = 0;
      warns.length = 0;
      const replay = await makeWriter()(CHAIN_A, vaults, true);
      expect(replay.ok).toBe(true);
      expect(replay.missingQueued).toBe(0);
      expect(sqls).toHaveLength(10);
      expect(paceRows).toBe(0);
      expect(warns).toHaveLength(0);
    } finally {
      await world.pool.end();
    }
  });

  it('enqueues missing rows and paces only updated rows during per-row fallback', async () => {
    const world = await setupWorld();
    try {
      await seedVerse(pool, { verseId: 12_001n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await seedVerse(pool, { verseId: 12_002n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await seedVerse(pool, { verseId: 12_003n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals SET staking_apr = 1.000000, last_rate_at = $1::bigint, apr_chain_id = $2 WHERE verse_id = '12001'`,
        [NOW.toString(), CHAIN_A],
      );
      await pool.query(
        `UPDATE verse_totals SET staking_apr = 2.607142, last_rate_at = $1::bigint, apr_chain_id = $2 WHERE verse_id = '12002'`,
        [NOW.toString(), CHAIN_A],
      );
      await pool.query(
        `UPDATE verse_totals SET staking_apr = 1.500000, last_rate_at = $1::bigint, apr_chain_id = $2 WHERE verse_id = '12003'`,
        [(NOW - 10n * DAY).toString(), CHAIN_A],
      );
      const vaults = [
        {
          id: '12001',
          vault: VAULT_1,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        },
        {
          id: '12002',
          vault: VAULT_2,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        },
        {
          id: '12003',
          vault: VAULT_3,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: E18,
          startRate7d: 1n,
        },
        {
          id: '12004',
          vault: VAULT_4,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        },
      ];
      const mapping = new Map([
        [VAULT_1, 12_001n],
        [VAULT_2, 12_002n],
        [VAULT_3, 12_003n],
        [VAULT_4, 12_004n],
      ]);
      const sqls: string[] = [];
      const origQuery = world.pool.query.bind(world.pool);
      const spyPool = {
        query: (text: string, params?: unknown[]) => {
          sqls.push(String(text));
          return origQuery(text as never, params as never);
        },
      } as unknown as Pool;
      let paceCalls = 0;
      let paceRows = 0;
      const warns: Array<{ obj: unknown; msg: string | undefined }> = [];
      const log = pino({ enabled: false });
      log.warn = ((obj: unknown, msg?: string) => {
        warns.push({ obj, msg });
      }) as typeof log.warn;
      const writeAprPage = createAprWriter({
        deps: {
          pool: spyPool,
          config: world.deps.config,
          reader: {
            fetchHourBuckets: async () => [],
            fetchVaultsChangedPage: async () => ({
              rows: [],
              headTimestamp: NOW,
              hasIndexingErrors: false,
            }),
            fetchVaultsPage: async () => ({
              rows: [],
              headTimestamp: NOW,
              hasIndexingErrors: false,
            }),
            fetchVerseIdsByVault: async () => mapping,
          },
        },
        log,
        now: NOW,
        pacer: {
          pace: async (rows: number) => {
            paceCalls += 1;
            paceRows += rows;
          },
        },
        resolvedApr: new Set(),
        aprTouched: new Set(),
        writtenVerses: new Set(),
        decayExcludedChains: [],
      });

      const outcome = await writeAprPage(CHAIN_A, vaults, true);
      expect(outcome.ok).toBe(false);
      expect(outcome.missingQueued).toBe(1);
      expect(outcome.noWrite).toEqual([12_002n, 12_004n]);
      expect(paceCalls).toBe(1);
      expect(paceRows).toBe(1);
      expect(sqls.filter((sql) => sql.trimStart().startsWith('INSERT INTO dirty'))).toHaveLength(0);
      expect(
        warns.filter((entry) => entry.msg?.includes('queued missing verse_totals rows')),
      ).toEqual([
        {
          obj: { chainId: CHAIN_A, count: 1 },
          msg: 'rollup lane queued missing verse_totals rows for the structure lane',
        },
      ]);
      expect((await metricRow(pool, 12_001n, CHAIN_A))?.staking_apr).toBe('2.607142');
      expect((await metricRow(pool, 12_002n, CHAIN_A))?.staking_apr).toBe('2.607142');
      const { rows: degraded } = await pool.query<{ last_rate_at: string | null }>(
        `SELECT last_rate_at::text AS last_rate_at FROM verse_totals WHERE verse_id = '12003'`,
      );
      expect(degraded[0]?.last_rate_at).toBeNull();
      const { rows: dirtyRows } = await pool.query<{ verse_id: string }>(
        `SELECT verse_id::text AS verse_id FROM dirty WHERE lane = 'structure' AND chain_id = $1`,
        [CHAIN_A],
      );
      expect(dirtyRows.map((row) => row.verse_id)).toEqual(['12004']);
    } finally {
      await world.pool.end();
    }
  });

  it('holds the sweep cursor when a sweep page queues a missing row, then advances on conflict replay', async () => {
    const world = await setupWorld();
    try {
      world.graphA.headTimestamp = NOW;
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 13_001n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 60n * DAY,
          lastRateAt: NOW - 30n * DAY,
        }),
      );
      await world.run();
      const { rows: dirtyRows } = await pool.query<{ verse_id: string }>(
        `SELECT verse_id::text AS verse_id FROM dirty WHERE lane = 'structure' AND chain_id = $1`,
        [CHAIN_A],
      );
      expect(dirtyRows.map((row) => row.verse_id)).toEqual(['13001']);
      const { rows: firstState } = await pool.query<{
        sweep_cursor: string | null;
        swept_at: string | null;
      }>(
        `SELECT sweep_cursor, swept_at::text AS swept_at FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(firstState[0]?.sweep_cursor).toBe('');
      expect(firstState[0]?.swept_at).toBeNull();

      await world.run();
      const { rows: secondState } = await pool.query<{
        sweep_cursor: string | null;
        swept_at: string | null;
      }>(
        `SELECT sweep_cursor, swept_at::text AS swept_at FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(secondState[0]?.sweep_cursor).toBeNull();
      expect(secondState[0]?.swept_at).toBe(NOW.toString());
    } finally {
      await world.pool.end();
    }
  });

  it('degrades a failed APR row and rewinds to retry it next round', async () => {
    const world = await setupWorld();
    try {
      await world.run();
      await seedVerse(pool, { verseId: 111n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '111'`,
        [(NOW - 10n * DAY).toString()],
      );
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 111n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        }),
      );
      world.deps.hooks = { failVerseWrite: (verseId) => verseId === 111n };
      for (const graph of [world.graphA, world.graphB, world.graphC]) graph.requests.length = 0;

      const failed = await world.run();
      expect(failed.written).toBe(0);
      // The stale anchor is degraded (NULL), so the decay cannot turn it into a
      // fabricated 0 while the write is being retried.
      const { rows: anchor } = await pool.query<{ last_rate_at: string | null }>(
        `SELECT last_rate_at::text AS last_rate_at FROM verse_totals WHERE verse_id = '111'`,
      );
      expect(anchor[0]?.last_rate_at).toBeNull();
      const { rows: state } = await pool.query<{ changed_through: string | null }>(
        `SELECT changed_through::text AS changed_through FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(state[0]?.changed_through).toBe((NOW - 1n).toString());

      world.deps.hooks = {};
      const healed = await world.run();
      expect(healed.written).toBe(1);
      expect((await metricRow(pool, 111n, CHAIN_A))?.staking_apr).toBe('2.607142');
      const { rows: anchor2 } = await pool.query<{ last_rate_at: string | null }>(
        `SELECT last_rate_at::text AS last_rate_at FROM verse_totals WHERE verse_id = '111'`,
      );
      expect(anchor2[0]?.last_rate_at).toBe(NOW.toString());
    } finally {
      await world.pool.end();
    }
  });

  it('decays a quiet APR to zero with a local UPDATE after the sweep is complete', async () => {
    const world = await setupWorld();
    try {
      await world.run(); // complete the empty first sweep and store the watermark
      await seedVerse(pool, { verseId: 41n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '41'`,
        [(NOW - 10n * DAY).toString()],
      );
      for (const graph of [world.graphA, world.graphB, world.graphC]) graph.requests.length = 0;

      const result = await world.run();
      // One empty watermark probe, not a vault walk: the decay itself is local.
      const probes = world.graphA.requests.filter((request) => request.query.includes('vaults('));
      expect(probes).toHaveLength(1);
      expect(probes[0]?.variables.since).not.toBeUndefined();
      expect(
        world.graphA.requests.filter((request) => request.query.includes('yieldVault_in')),
      ).toHaveLength(0);
      expect(result.written).toBe(1);
      expect((await metricRow(pool, 41n, CHAIN_A))?.staking_apr).toBe('0.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('resumes the backlog sweep from its cursor and restarts it weekly', async () => {
    const world = await setupWorld();
    world.deps.sweepPagesPerRound = 1;
    world.deps.bootstrapPagesPerRound = 1;
    try {
      // Two Graph pages: 1,000 + 500 vaults with no verse mapping.
      for (let i = 0; i < 1_500; i += 1) {
        const vault = `0x${(0x1000 + i).toString(16).padStart(40, '0')}`;
        world.graphA.vaults.push(
          vaultRow({
            chainId: CHAIN_A,
            vault,
            deployedAt: NOW - 60n * DAY,
            lastRateAt: NOW - 30n * DAY,
          }),
        );
      }
      const state = () =>
        pool
          .query<{ sweep_cursor: string | null; swept_at: string | null }>(
            `SELECT sweep_cursor, swept_at::text AS swept_at
             FROM rollup_apr_state WHERE chain_id = $1`,
            [CHAIN_A],
          )
          .then(({ rows }) => rows[0]);

      await world.run(); // first page only; the cursor must survive the round
      expect((await state())?.sweep_cursor).not.toBeNull();
      expect((await state())?.swept_at).toBeNull();

      await world.run(); // second page completes the sweep
      expect((await state())?.sweep_cursor).toBeNull();
      expect((await state())?.swept_at).toBe(NOW.toString());

      // A completed sweep is redone after the weekly interval.
      world.deps.sweepPagesPerRound = 50;
      world.clock.now = NOW + 7n * DAY + HOUR;
      await world.run();
      expect((await state())?.sweep_cursor).toBeNull();
      expect((await state())?.swept_at).toBe((NOW + 7n * DAY + HOUR).toString());
    } finally {
      await world.pool.end();
    }
  });

  it('decays in bounded batches so one round cannot exceed the statement timeout', async () => {
    const world = await setupWorld();
    world.deps.decayBatchRows = 100;
    try {
      await world.run(); // complete the empty sweep and store the watermark
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, staking_apr, last_rate_at, apr_chain_id)
         SELECT g, 'UUSD', 1.5, $1::bigint, 421614 FROM generate_series(2001, 2250) AS g`,
        [(NOW - 10n * DAY).toString()],
      );

      const result = await world.run();
      // 250 rows with a 100-row batch: one batch in the loop would leave 150.
      expect(result.written).toBe(250);
      const { rows } = await pool.query<{ n: string }>(
        `SELECT count(*)::text AS n FROM verse_totals WHERE staking_apr = 0`,
      );
      expect(rows[0]?.n).toBe('250');
    } finally {
      await world.pool.end();
    }
  });

  it('skips the decay for a chain whose APR state read fails', async () => {
    const world = await setupWorld();
    try {
      await world.run(); // complete the empty sweep and store the watermark
      await seedVerse(pool, { verseId: 55n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await pool.query(
        `UPDATE verse_totals
         SET staking_apr = 1.5, last_rate_at = $1::bigint, apr_chain_id = 421614
         WHERE verse_id = '55'`,
        [(NOW - 10n * DAY).toString()],
      );

      const realPool = world.pool;
      let failBatchRead = true;
      let failStateRead = true;
      const flakyPool = {
        query: (text: string, params?: unknown[]) => {
          if (text.includes('FROM rollup_apr_state')) {
            if (failBatchRead && Array.isArray(params?.[0])) {
              failBatchRead = false;
              throw new Error('state batch read failed (test)');
            }
            if (failStateRead && params?.[0] === CHAIN_A) {
              failStateRead = false;
              throw new Error('state read failed (test)');
            }
          }
          return realPool.query(text, params as unknown[]);
        },
      } as unknown as Pool;
      world.deps.pool = flakyPool;

      const result = await world.run();
      // No state row proof for chain A this round: its row must keep the stored
      // APR instead of decaying to 0. The other chains still run normally.
      expect(result.written).toBe(0);
      expect((await metricRow(pool, 55n, CHAIN_A))?.staking_apr).toBe('1.500000');
    } finally {
      await world.pool.end();
    }
  });

  it('surfaces a lane error when every chain APR read fails', async () => {
    const world = await setupWorld();
    try {
      world.graphA.failVaultReads = true;
      world.graphB.failVaultReads = true;
      world.graphC.failVaultReads = true;
      await expect(world.run()).rejects.toThrow('APR read failed on every chain');
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the first chain that resolves a vault when two chains map the same vault', async () => {
    const world = await setupWorld();
    try {
      await seedVerse(world.pool, {
        verseId: 13n,
        chainId: CHAIN_A,
        landed: [CHAIN_A, CHAIN_B],
        apr: '0',
      });
      await seedVerse(world.pool, {
        verseId: 13n,
        chainId: CHAIN_B,
        landed: [CHAIN_A, CHAIN_B],
        apr: '0',
      });

      // config.chains is ascending, so chain B is resolved first: +5% over 7
      // days -> 2.607142.
      world.graphB.vaultedVerses.push(vaulted(CHAIN_B, 13n, VAULT_3));
      world.graphB.vaults.push(
        vaultRow({
          chainId: CHAIN_B,
          vault: VAULT_3,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        }),
      );
      // Chain A: +10% over 7 days -> 5.214285; must not overwrite chain B.
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 13n, VAULT_3));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_3,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_100n * 10n ** 15n,
          startRate7d: E18,
        }),
      );

      await world.run();

      expect((await metricRow(world.pool, 13n, CHAIN_A))?.staking_apr).toBe('2.607142');
      expect((await metricRow(world.pool, 13n, CHAIN_B))?.staking_apr).toBe('2.607142');
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the watermark when its UPDATE fails and still completes the round', async () => {
    const world = await setupWorld();
    const originalQuery = world.pool.query.bind(world.pool);
    const failingPool = world.pool as Pool & { query: typeof originalQuery };
    failingPool.query = ((text: string, params?: unknown[]) => {
      if (typeof text === 'string' && text.includes('SET changed_through')) {
        return Promise.reject(new Error('injected watermark failure'));
      }
      return originalQuery(text, params);
    }) as typeof originalQuery;

    try {
      world.deps.pool = failingPool;
      await seedVerse(world.pool, { verseId: 41n, chainId: CHAIN_A, landed: [CHAIN_A] });
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 41n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        }),
      );

      await expect(world.run()).resolves.toBeDefined();
      const { rows } = await originalQuery(
        `SELECT changed_through::text AS changed_through FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      // The state-row INSERT installed the initial watermark and the failed
      // UPDATE was swallowed: no advance to `now`, and the round completed.
      expect(rows[0]?.changed_through).toBe((NOW - 10n * MINUTE).toString());
    } finally {
      await world.pool.end();
    }
  });

  it('reads a cold-start APR state once and skips state writes when nothing changed', async () => {
    const world = await setupWorld();
    let phase = 1;
    const stateReads: number[] = [];
    const stateBatchReads: number[] = [];
    const stateInserts: string[] = [];
    const mergedUpdates: { phase: number; rowCount: number | null }[] = [];
    const original = world.pool.query.bind(world.pool);
    vi.spyOn(world.pool, 'query').mockImplementation((async (text: string, params?: unknown[]) => {
      const result = await original(text as never, params as never);
      const sql = String(text);
      if (sql.includes('FROM rollup_apr_state')) {
        if (sql.includes('WHERE chain_id = ANY')) stateBatchReads.push(phase);
        else stateReads.push(phase);
      }
      if (sql.includes('INSERT INTO rollup_apr_state')) stateInserts.push(sql);
      if (sql.includes('SET changed_through = COALESCE')) {
        mergedUpdates.push({ phase, rowCount: result.rowCount ?? null });
      }
      return result;
    }) as typeof world.pool.query);
    try {
      await world.run();
      expect(stateBatchReads.filter((entry) => entry === 1)).toHaveLength(1);
      expect(stateReads).toHaveLength(0);
      expect(stateInserts).toHaveLength(3);
      expect(stateInserts.every((sql) => sql.includes('RETURNING chain_id'))).toBe(true);
      expect(
        mergedUpdates.filter((entry) => entry.phase === 1 && entry.rowCount === 1),
      ).toHaveLength(3);

      phase = 2;
      const before = await pool.query<{ chain_id: number; xmin: string; ctid: string }>(
        'SELECT chain_id, xmin::text AS xmin, ctid::text AS ctid FROM rollup_apr_state ORDER BY chain_id',
      );
      await world.run();
      const after = await pool.query<{ chain_id: number; xmin: string; ctid: string }>(
        'SELECT chain_id, xmin::text AS xmin, ctid::text AS ctid FROM rollup_apr_state ORDER BY chain_id',
      );
      expect(after.rows).toEqual(before.rows);
      expect(
        mergedUpdates.filter((entry) => entry.phase === 2 && entry.rowCount === 0),
      ).toHaveLength(3);
    } finally {
      await world.pool.end();
    }
  });

  it('merges changed_through and failures into one guarded UPDATE per chain', async () => {
    const world = await setupWorld();
    try {
      world.graphA.headTimestamp = NOW;
      await world.run();
      world.clock.now = NOW + 60n;
      world.graphA.headTimestamp = NOW + 60n;
      const updates: number[] = [];
      const original = world.pool.query.bind(world.pool);
      vi.spyOn(world.pool, 'query').mockImplementation((async (
        text: string,
        params?: unknown[],
      ) => {
        const result = await original(text as never, params as never);
        if (String(text).includes('SET changed_through = COALESCE')) {
          updates.push(result.rowCount ?? 0);
        }
        return result;
      }) as typeof world.pool.query);
      await world.run();
      expect(updates).toEqual([1, 1, 1]);
      const { rows } = await pool.query<{ changed_through: string }>(
        `SELECT changed_through::text AS changed_through FROM rollup_apr_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(rows[0]?.changed_through).toBe((NOW + 60n).toString());
    } finally {
      await world.pool.end();
    }
  });

  it('skips applyAprDecay when no chain can pass the decay gate, unless an unconfigured state row can', async () => {
    const world = await setupWorld();
    const dueSql: string[] = [];
    const original = world.pool.query.bind(world.pool);
    vi.spyOn(world.pool, 'query').mockImplementation((async (text: string, params?: unknown[]) => {
      if (String(text).includes('WITH due AS')) dueSql.push(String(text));
      return original(text as never, params as never);
    }) as typeof world.pool.query);
    try {
      world.graphA.failVaultReads = true;
      world.graphB.failVaultReads = true;
      world.graphC.failVaultReads = true;
      await expect(world.run()).rejects.toThrow('APR read failed on every chain');
      expect(dueSql).toHaveLength(0);

      await pool.query(
        `INSERT INTO rollup_apr_state (chain_id, failures, swept_at, swept_head)
         VALUES (999999, 0, $1, $1)`,
        [NOW.toString()],
      );
      await expect(world.run()).rejects.toThrow('APR read failed on every chain');
      expect(dueSql).toHaveLength(1);
    } finally {
      await pool.query('DELETE FROM rollup_apr_state WHERE chain_id = 999999');
      await world.pool.end();
    }
  });
});

describe('rollup graph reader: yieldVault -> verseId cache', () => {
  async function startReaderPair() {
    const graphA = await FakeRollupGraph.start();
    const graphB = await FakeRollupGraph.start();
    openServers.push(graphA, graphB);
    const config = loadConfig({
      DATABASE_URL: 'postgres:///unused',
      RECOMPUTE_TOKEN: 'test-token',
      SUBGRAPH_URL_421614: graphA.url,
      SUBGRAPH_URL_84532: graphB.url,
      SUBGRAPH_URL_11155111: graphB.url,
    });
    return { graphA, graphB, config };
  }

  const mapRequests = (graph: FakeRollupGraph) =>
    graph.requests.filter((request) => request.query.includes('yieldVault_in'));

  it('deduplicates batches, skips Graph on full hit, and queries only misses on partial hit', async () => {
    const { graphA, config } = await startReaderPair();
    graphA.vaultedVerses.push(vaulted(CHAIN_A, 11n, VAULT_1), vaulted(CHAIN_A, 12n, VAULT_2));
    const reader = createRollupGraphReader(config);

    const first = await reader.fetchVerseIdsByVault(CHAIN_A, [
      VAULT_1,
      VAULT_1.toUpperCase(),
      VAULT_2,
      VAULT_3,
    ]);
    expect(first.get(VAULT_1)).toBe(11n);
    expect(first.get(VAULT_2)).toBe(12n);
    expect(first.has(VAULT_3)).toBe(false);
    expect(mapRequests(graphA)).toHaveLength(1);
    expect(mapRequests(graphA)[0]?.variables.vaults).toEqual([VAULT_1, VAULT_2, VAULT_3]);

    first.set(VAULT_1, 999n);
    graphA.requests.length = 0;

    const fullHit = await reader.fetchVerseIdsByVault(CHAIN_A, [VAULT_1.toUpperCase(), VAULT_2]);
    expect(fullHit.get(VAULT_1)).toBe(11n);
    expect(fullHit.get(VAULT_2)).toBe(12n);
    expect(mapRequests(graphA)).toHaveLength(0);

    graphA.vaultedVerses.push(vaulted(CHAIN_A, 14n, VAULT_4));
    const partial = await reader.fetchVerseIdsByVault(CHAIN_A, [
      VAULT_1,
      VAULT_2,
      VAULT_3,
      VAULT_4,
      VAULT_4.toUpperCase(),
    ]);
    expect(partial.get(VAULT_1)).toBe(11n);
    expect(partial.get(VAULT_2)).toBe(12n);
    expect(partial.get(VAULT_4)).toBe(14n);
    expect(partial.has(VAULT_3)).toBe(false);
    expect(mapRequests(graphA)).toHaveLength(1);
    expect(mapRequests(graphA)[0]?.variables.vaults).toEqual([VAULT_3, VAULT_4]);
  });

  it('does not negative-cache unmapped vaults or failed reads', async () => {
    const { graphA, config } = await startReaderPair();
    const reader = createRollupGraphReader(config);

    const initialMiss = await reader.fetchVerseIdsByVault(CHAIN_A, [VAULT_1]);
    expect(initialMiss.size).toBe(0);
    expect(mapRequests(graphA)).toHaveLength(1);

    graphA.vaultedVerses.push(vaulted(CHAIN_A, 21n, VAULT_1));
    const resolvedAfterMiss = await reader.fetchVerseIdsByVault(CHAIN_A, [VAULT_1]);
    expect(resolvedAfterMiss.get(VAULT_1)).toBe(21n);
    expect(mapRequests(graphA)).toHaveLength(2);

    graphA.failVerseMap = true;
    await expect(reader.fetchVerseIdsByVault(CHAIN_A, [VAULT_2])).rejects.toThrow();
    graphA.failVerseMap = false;
    graphA.vaultedVerses.push(vaulted(CHAIN_A, 22n, VAULT_2));
    const resolvedAfterError = await reader.fetchVerseIdsByVault(CHAIN_A, [VAULT_2]);
    expect(resolvedAfterError.get(VAULT_2)).toBe(22n);
    expect(mapRequests(graphA)).toHaveLength(4);
  });

  it('isolates cached mappings across chains and reader instances', async () => {
    const { graphA, graphB, config } = await startReaderPair();
    graphA.vaultedVerses.push(vaulted(CHAIN_A, 31n, VAULT_1));
    graphB.vaultedVerses.push(vaulted(CHAIN_B, 32n, VAULT_1));

    const reader = createRollupGraphReader(config);
    const onChainA = await reader.fetchVerseIdsByVault(CHAIN_A, [VAULT_1]);
    const onChainB = await reader.fetchVerseIdsByVault(CHAIN_B, [VAULT_1]);
    expect(onChainA.get(VAULT_1)).toBe(31n);
    expect(onChainB.get(VAULT_1)).toBe(32n);
    expect(mapRequests(graphA)).toHaveLength(1);
    expect(mapRequests(graphB)).toHaveLength(1);

    const restartedReader = createRollupGraphReader(config);
    const afterRestart = await restartedReader.fetchVerseIdsByVault(CHAIN_A, [VAULT_1]);
    expect(afterRestart.get(VAULT_1)).toBe(31n);
    expect(mapRequests(graphA)).toHaveLength(2);
  });

  it('deduplicates duplicate vault addresses before chunking inside createAprWriter', async () => {
    const { config } = await startReaderPair();
    const calls: string[][] = [];
    const spyReader: RollupGraphReader = {
      async fetchHourBuckets() {
        return [];
      },
      async fetchVaultsChangedPage() {
        return { rows: [], headTimestamp: null, hasIndexingErrors: false };
      },
      async fetchVaultsPage() {
        return { rows: [], headTimestamp: null, hasIndexingErrors: false };
      },
      async fetchVerseIdsByVault(_chainId, vaults) {
        calls.push([...vaults]);
        return new Map();
      },
    };
    const writeAprPage = createAprWriter({
      deps: { pool: {} as Pool, config, reader: spyReader },
      log: pino({ enabled: false }),
      now: NOW,
      pacer: { pace: async () => {} },
      resolvedApr: new Set(),
      aprTouched: new Set(),
      writtenVerses: new Set(),
      decayExcludedChains: [],
    });
    const dupVaults = Array.from({ length: 1_000 }, (_, index) => ({
      id: `${index}`,
      vault: index % 2 === 0 ? VAULT_1 : VAULT_1.toUpperCase(),
      deployedAt: NOW - 30n * DAY,
      lastRate: E18,
      lastRateAt: NOW,
      startRate7d: E18,
    }));

    await writeAprPage(CHAIN_A, dupVaults, true);

    expect(calls).toEqual([[VAULT_1]]);
  });

  it('merges concurrent cold-start lookups on the same chain into one cache map', async () => {
    const { graphA, config } = await startReaderPair();
    graphA.vaultedVerses.push(vaulted(CHAIN_A, 41n, VAULT_1), vaulted(CHAIN_A, 42n, VAULT_2));
    const reader = createRollupGraphReader(config);

    const [first, second] = await Promise.all([
      reader.fetchVerseIdsByVault(CHAIN_A, [VAULT_1]),
      reader.fetchVerseIdsByVault(CHAIN_A, [VAULT_2]),
    ]);
    expect(first.get(VAULT_1)).toBe(41n);
    expect(second.get(VAULT_2)).toBe(42n);
    expect(mapRequests(graphA)).toHaveLength(2);

    graphA.requests.length = 0;
    const combined = await reader.fetchVerseIdsByVault(CHAIN_A, [VAULT_1, VAULT_2]);
    expect(combined.get(VAULT_1)).toBe(41n);
    expect(combined.get(VAULT_2)).toBe(42n);
    expect(mapRequests(graphA)).toHaveLength(0);
  });

  it('ignores null yieldVault rows and unrequested vaults from the response', async () => {
    const requests: string[][] = [];
    let respondWith = (requested: string[]) => [
      { verseId: '51', yieldVault: null as string | null },
      { verseId: '52', yieldVault: VAULT_2 as string | null },
      ...(requested.includes(VAULT_1)
        ? [{ verseId: '53', yieldVault: VAULT_1 as string | null }]
        : []),
    ];
    const server = createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on('data', (chunk: Buffer) => chunks.push(chunk));
      req.on('end', () => {
        const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as {
          variables: { vaults: string[] };
        };
        requests.push(body.variables.vaults);
        res.setHeader('content-type', 'application/json');
        res.end(JSON.stringify({ data: { verses: respondWith(body.variables.vaults) } }));
      });
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const address = server.address();
    if (address === null || typeof address === 'string') {
      throw new Error('fake graph server did not return an ephemeral port');
    }
    openServers.push({
      close: () =>
        new Promise<void>((resolve, reject) =>
          server.close((error) => (error === undefined ? resolve() : reject(error))),
        ),
    });
    const url = `http://127.0.0.1:${address.port}/graphql`;
    const config = loadConfig({
      DATABASE_URL: 'postgres:///unused',
      RECOMPUTE_TOKEN: 'test-token',
      SUBGRAPH_URL_421614: url,
      SUBGRAPH_URL_84532: url,
      SUBGRAPH_URL_11155111: url,
    });
    const reader = createRollupGraphReader(config);

    const first = await reader.fetchVerseIdsByVault(CHAIN_A, [VAULT_3]);
    expect(first.size).toBe(0);
    expect(requests).toEqual([[VAULT_3]]);

    respondWith = () => [{ verseId: '52', yieldVault: VAULT_2 }];
    const unrequestedLater = await reader.fetchVerseIdsByVault(CHAIN_A, [VAULT_2]);
    expect(unrequestedLater.get(VAULT_2)).toBe(52n);
    expect(requests).toEqual([[VAULT_3], [VAULT_2]]);

    respondWith = () => [{ verseId: '51', yieldVault: VAULT_3 }];
    const nullLater = await reader.fetchVerseIdsByVault(CHAIN_A, [VAULT_3]);
    expect(nullLater.get(VAULT_3)).toBe(51n);
    expect(requests).toEqual([[VAULT_3], [VAULT_2], [VAULT_3]]);
  });
});

afterEach(async () => {
  await Promise.all(openServers.splice(0).map((server) => server.close()));
});
