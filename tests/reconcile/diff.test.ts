import { Pool } from 'pg';
import { beforeAll, describe, expect, it } from 'vitest';
import { type DirtyRef } from '../../src/ingest/dirty.ts';
import { RECONCILE_STALE_MS } from '../../src/lanes/reconcile.ts';
import {
  CHAIN_A,
  CHAIN_B,
  CHAIN_C,
  UUSD,
  E18,
  DAY_MS,
  databaseUrl,
  verse,
  insertFromVerse,
  markUpdated,
  storedRow,
  dirtyRows,
  reconcileNote,
  setupWorld,
} from '../helpers/reconcile-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('reconcile lane: diff', () => {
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

  it('queues a structural mismatch instead of writing it, and labels dormant rows', async () => {
    const graphRow = verse({ chainId: CHAIN_A, verseId: 8n, normal: 50n * E18 });
    const world = await setupWorld([graphRow], { omniLimit: 0 });
    try {
      // Stored structure is wrong (holder count) and the row has been dormant > 7 days.
      await insertFromVerse(pool, graphRow, { holders: 999 });
      await markUpdated(pool, CHAIN_A, 8n, RECONCILE_STALE_MS + DAY_MS);

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 1 });

      // The lane does not write the structure column itself.
      expect((await storedRow(pool, CHAIN_A, 8n))?.local_holders).toBe(999);
      expect(await dirtyRows(pool)).toContainEqual({
        chain_id: CHAIN_A,
        verse_id: '8',
        lane: 'structure',
      });

      const note = await reconcileNote(pool);
      expect(note?.mismatched).toBe(1);
      // dormantCandidates is the informational updated_at label; selection is rotation.
      expect(note?.dormantCandidates).toBe(1);
      expect(note?.sampled).toBe(1);
      expect(note?.mismatches).toEqual([
        { chainId: CHAIN_A, verseId: '8', fields: ['local_holders'], dormant: true },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('counts a fresh sampled mismatch and queues dirty(structure)', async () => {
    const graphRow = verse({ chainId: CHAIN_A, verseId: 9n, normal: 10n * E18 });
    const world = await setupWorld([graphRow], { omniLimit: 0 });
    try {
      await insertFromVerse(pool, graphRow, { holders: 999 });

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 1 });
      expect((await storedRow(pool, CHAIN_A, 9n))?.local_holders).toBe(999);
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '9', lane: 'structure' },
      ]);
      const note = await reconcileNote(pool);
      expect(note?.mismatched).toBe(1);
      expect(note?.dormantCandidates).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('revives a dead dirty(structure) row when a mismatch is detected', async () => {
    const graphRow = verse({ chainId: CHAIN_A, verseId: 42n, normal: 10n * E18 });
    const world = await setupWorld([graphRow], { omniLimit: 0 });
    try {
      await insertFromVerse(pool, graphRow, { holders: 999 });
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         VALUES ($1, 42, 'structure', 5, now() + interval '1 hour')`,
        [CHAIN_A],
      );

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 1 });

      const rows = await pool.query<{ attempts: number; due: boolean }>(
        `SELECT attempts, next_attempt_at <= now() AS due FROM dirty
         WHERE chain_id = $1 AND verse_id = '42' AND lane = 'structure'`,
        [CHAIN_A],
      );
      expect(rows.rows[0]).toEqual({ attempts: 0, due: true });
    } finally {
      await world.pool.end();
    }
  });

  it('flags a stored NULL leveraged principal and queues it', async () => {
    const graphRow = verse({
      chainId: CHAIN_A,
      verseId: 10n,
      normal: 10n * E18,
      leverage: 4n * E18,
    });
    const world = await setupWorld([graphRow], { omniLimit: 0 });
    try {
      await insertFromVerse(pool, graphRow, { debt: null });

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 1 });
      // The lane never writes the structure column itself; the structure lane's
      // re-read fills it and the next rotation stops flagging the row.
      expect((await storedRow(pool, CHAIN_A, 10n))?.leverage_debt).toBeNull();
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '10', lane: 'structure' },
      ]);
      const note = await reconcileNote(pool);
      expect(note?.mismatches).toEqual([
        { chainId: CHAIN_A, verseId: '10', fields: ['leverage_debt'], dormant: false },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('flags a stored stage that does not match the Graph, and only that field', async () => {
    const graphRow = verse({ chainId: CHAIN_A, verseId: 12n, normal: 10n * E18, stage: 'locked' });
    const world = await setupWorld([graphRow], { omniLimit: 0 });
    try {
      // The stage-diff arm never fired on this row: it still says genesis.
      await insertFromVerse(pool, graphRow, { stage: 'genesis' });

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 1 });
      // The lane never writes the stage itself: the structure lane's re-read does.
      expect((await storedRow(pool, CHAIN_A, 12n))?.stage).toBe('genesis');
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '12', lane: 'structure' },
      ]);
      const note = await reconcileNote(pool);
      expect(note?.mismatches).toEqual([
        { chainId: CHAIN_A, verseId: '12', fields: ['stage'], dormant: false },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('flags a sampled row without a supply, whatever its stage, and queues it for the structure read', async () => {
    const graphRow = verse({ chainId: CHAIN_A, verseId: 11n, normal: 10n * E18 });
    const world = await setupWorld([graphRow], { omniLimit: 0 });
    try {
      // A genesis row whose supply read never landed.
      await insertFromVerse(pool, graphRow, { localSupply: null });

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 1 });
      // The lane never writes the supply itself: the structure lane reads it.
      expect((await storedRow(pool, CHAIN_A, 11n))?.local_supply).toBeNull();
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '11', lane: 'structure' },
      ]);
      const note = await reconcileNote(pool);
      expect(note?.mismatches).toEqual([
        { chainId: CHAIN_A, verseId: '11', fields: ['local_supply'], dormant: false },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('does not diff landed_chain_ids, which is insert-only identity', async () => {
    // The structure lane writes landed_chain_ids once at first sight, and no
    // lane owns refreshing it. Diffing it would queue the same verse every
    // rotation without any writer able to converge.
    const graphRow = verse({
      chainId: CHAIN_A,
      verseId: 42n,
      normal: 10n * E18,
      holders: 3,
      landed: [CHAIN_A, CHAIN_B],
    });
    const world = await setupWorld([graphRow], { omniLimit: 0 });
    try {
      await insertFromVerse(pool, graphRow, { landed: [CHAIN_A] });

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 0 });
      expect(await dirtyRows(pool)).toEqual([]);
      const note = await reconcileNote(pool);
      expect(note?.mismatches).toEqual([]);
    } finally {
      await world.pool.end();
    }
  });

  it('heals an address-shaped raise_asset but not other first-sight identity columns', async () => {
    // created_at/flash_genesis are written once at first sight and
    // their differences are rebuild concerns. raise_asset is the one
    // exception: a stored row can still hold the raw
    // address, so the structure lane's conflict arm is allowed to restore the
    // symbol and the diff queues exactly that field.
    const graphRow = verse({
      chainId: CHAIN_A,
      verseId: 43n,
      normal: 10n * E18,
      holders: 3,
    });
    const world = await setupWorld([graphRow], { omniLimit: 0 });
    try {
      await insertFromVerse(pool, graphRow, {
        raiseAsset: UUSD.toLowerCase(), // config-gap address form
        flashGenesis: !graphRow.flashGenesis,
        createdAt: Number(graphRow.registeredAtTimestamp) - 86_400,
      });

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 1 });
      const dirty = await dirtyRows(pool);
      expect(dirty).toEqual([{ chain_id: CHAIN_A, verse_id: '43', lane: 'structure' }]);
      const note = await reconcileNote(pool);
      expect(note?.mismatches).toEqual([
        { chainId: CHAIN_A, verseId: '43', fields: ['raise_asset'], dormant: false },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('compares progress_sort when a threshold exists (address -> symbol mapping)', async () => {
    const wrong = verse({ chainId: CHAIN_A, verseId: 40n, normal: 10n * E18 });
    const right = verse({ chainId: CHAIN_A, verseId: 41n, normal: 10n * E18 });
    // 10e18 against a 20e18 threshold = 50.000000.
    const world = await setupWorld([wrong, right], { omniLimit: 0 });
    try {
      world.ports.thresholds.set(CHAIN_A, new Map([[UUSD.toLowerCase(), 20n * E18]]));
      await insertFromVerse(pool, wrong, { progress: '40.000000' });
      await insertFromVerse(pool, right, { progress: '50.000000' });

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 1 });
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '40', lane: 'structure' },
      ]);
      const note = await reconcileNote(pool);
      expect(note?.mismatches).toEqual([
        { chainId: CHAIN_A, verseId: '40', fields: ['progress_sort'], dormant: false },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('flags a stored credit_interest that does not match the Graph and queues the row', async () => {
    const graphRow = verse({
      chainId: CHAIN_A,
      verseId: 42n,
      normal: 10n * E18,
      leverage: 4n * E18,
      credit: 1n * E18,
    });
    const world = await setupWorld([graphRow], { omniLimit: 0 });
    try {
      await insertFromVerse(pool, graphRow, { credit: 0n });

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 1 });
      expect((await storedRow(pool, CHAIN_A, 42n))?.credit_interest).toBe('0');
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '42', lane: 'structure' },
      ]);
      const note = await reconcileNote(pool);
      expect(note?.mismatches).toEqual([
        { chainId: CHAIN_A, verseId: '42', fields: ['credit_interest'], dormant: false },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('derives landed_chain_ids from stored rows and their union only, not the registration request set', async () => {
    // A brand-new verse whose registration requested A and B, but only A has
    // landed: the stored landed set is just A, never the request set.
    const fresh = verse({
      chainId: CHAIN_A,
      verseId: 50n,
      normal: 10n * E18,
      landed: [CHAIN_A, CHAIN_B],
    });
    // A stored row on A whose totals already carry a ghost chain (C) with no
    // row of its own: re-running keeps the stored ghost via that row's totals
    // and marks the verse incomplete, and never adds the request-set B.
    const ghost = verse({
      chainId: CHAIN_A,
      verseId: 51n,
      normal: 10n * E18,
      landed: [CHAIN_A, CHAIN_B],
    });
    const world = await setupWorld([fresh, ghost], { omniLimit: 0 });
    try {
      await insertFromVerse(pool, fresh);
      await insertFromVerse(pool, ghost);
      await pool.query(
        `UPDATE verse_totals SET landed_chain_ids = ARRAY[$1, $2]::int[]
         WHERE verse_id = '51'`,
        [CHAIN_A, CHAIN_C],
      );
      await insertFromVerse(pool, ghost);

      const rows = await pool.query<{
        verse_id: string;
        landed_chain_ids: number[];
        omni_complete: boolean;
      }>(
        `SELECT verse_id::text, landed_chain_ids, omni_complete
         FROM verse_totals WHERE verse_id IN ('50', '51') ORDER BY verse_id`,
      );
      expect(rows.rows).toEqual([
        { verse_id: '50', landed_chain_ids: [CHAIN_A], omni_complete: true },
        { verse_id: '51', landed_chain_ids: [CHAIN_A, CHAIN_C], omni_complete: false },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('leaves a matching window untouched and reports a zero diff', async () => {
    const graphRow = verse({
      chainId: CHAIN_A,
      verseId: 14n,
      stage: 'genesis',
      normal: 3n * E18,
      holders: 4,
    });
    const world = await setupWorld([graphRow], { omniLimit: 0 });
    try {
      await insertFromVerse(pool, graphRow, {
        treasuryAssets: { UUSD: '2' },
        treasuryUsd: '2.000000',
      });
      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 0, partial: false, errors: 0 });
      expect(await dirtyRows(pool)).toEqual([]);
      const note = await reconcileNote(pool);
      expect(note?.mismatched).toBe(0);
      expect(note?.missing).toBe(0);
      expect(note?.chains.map((chain) => chain.chainId)).toEqual([CHAIN_B, CHAIN_A, CHAIN_C]);
    } finally {
      await world.pool.end();
    }
  });

  it('batches structural mismatches into one enqueueOrReviveDirty call', async () => {
    const firstMismatch = verse({ chainId: CHAIN_A, verseId: 60n, normal: 10n * E18 });
    const secondMismatch = verse({ chainId: CHAIN_A, verseId: 61n, normal: 10n * E18 });
    const healthy = verse({ chainId: CHAIN_A, verseId: 62n, normal: 10n * E18 });
    const batches: DirtyRef[][] = [];
    const world = await setupWorld([firstMismatch, secondMismatch, healthy], {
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
      await insertFromVerse(pool, firstMismatch, {
        holders: 999,
        treasuryAssets: { UUSD: '1' },
        treasuryUsd: '1.000000',
      });
      await insertFromVerse(pool, secondMismatch, {
        holders: 888,
        treasuryAssets: { UUSD: '1' },
        treasuryUsd: '1.000000',
      });
      await insertFromVerse(pool, healthy, {
        treasuryAssets: { UUSD: '1' },
        treasuryUsd: '1.000000',
      });
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         VALUES ($1, 61, 'structure', 5, now() + interval '1 hour')`,
        [CHAIN_A],
      );

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 2, partial: false, errors: 0 });
      expect(batches).toEqual([
        [
          { chainId: CHAIN_A, verseId: 60n, lane: 'structure' },
          { chainId: CHAIN_A, verseId: 61n, lane: 'structure' },
        ],
      ]);
      const revived = await pool.query<{ attempts: number; due: boolean }>(
        `SELECT attempts, next_attempt_at <= now() AS due FROM dirty
         WHERE chain_id = $1 AND verse_id = '61' AND lane = 'structure'`,
        [CHAIN_A],
      );
      expect(revived.rows[0]).toEqual({ attempts: 0, due: true });

      // Re-scanning an already-matching window must emit zero dirty writes.
      batches.length = 0;
      await pool.query(`DELETE FROM dirty`);
      await pool.query(
        `UPDATE verse_metrics SET local_holders = 0 WHERE chain_id = $1 AND verse_id IN ('60', '61')`,
        [CHAIN_A],
      );
      const clean = await world.run();
      expect(clean).toMatchObject({ fixed: 0, mismatched: 0, partial: false, errors: 0 });
      expect(batches).toEqual([]);
    } finally {
      await world.pool.end();
    }
  });

  it('holds the sample window when mismatch batch enqueue fails', async () => {
    const graphRows = [1n, 2n, 3n].map((verseId) =>
      verse({ chainId: CHAIN_A, verseId, normal: 10n * E18 }),
    );
    let failEnqueue = true;
    const world = await setupWorld(graphRows, {
      sampleSize: 2,
      omniLimit: 0,
      runIntervalMs: 0,
      wrapDirty: (dirty) => ({
        ...dirty,
        enqueueOrReviveDirty: async (refs: readonly DirtyRef[]) => {
          if (failEnqueue) throw new Error('synthetic mismatch batch enqueue failure');
          await dirty.enqueueOrReviveDirty?.(refs);
        },
      }),
    });
    try {
      for (const graphRow of graphRows) {
        await insertFromVerse(pool, graphRow, {
          holders: 999,
          treasuryAssets: { UUSD: '1' },
          treasuryUsd: '1.000000',
        });
      }

      const first = await world.run();
      expect(first).toMatchObject({ fixed: 0, mismatched: 2, partial: true, errors: 1 });
      expect(await dirtyRows(pool)).toEqual([]);
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('0');

      failEnqueue = false;
      const second = await world.run();
      expect(second).toMatchObject({ fixed: 0, mismatched: 2, partial: false, errors: 0 });
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '1', lane: 'structure' },
        { chain_id: CHAIN_A, verse_id: '2', lane: 'structure' },
      ]);
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('3');
    } finally {
      await world.pool.end();
    }
  });
});
