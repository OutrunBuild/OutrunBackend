import { Pool } from 'pg';
import { afterEach, beforeAll, describe, expect, it } from 'vitest';
import { STRUCTURE_LOOKBACK_SECONDS } from '../../src/lanes/structure.ts';
import { invalidateIndexerReadiness } from '../../src/lanes/structure/readiness.ts';
import {
  CHAIN_A,
  CHAIN_B,
  CHAIN_C,
  UUSD,
  LAUNCHER_A,
  LAUNCHER_B,
  MEMECOIN_V7,
  MEMECOIN_V9,
  E18,
  fakeVerse,
  databaseUrl,
  openServers,
  setupWorld,
  metricsRow,
  epochOf,
  dirtyRows,
  setThreshold,
} from '../helpers/structure-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('structure lane: omni totals', () => {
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

  it('omni sums come from stored sibling rows: only chain A changes', async () => {
    const world = await setupWorld(
      [
        fakeVerse({
          chainId: CHAIN_A,
          verseId: 7n,
          ts: 1_700_000_100n,
          normal: 100n * E18,
          leverage: 40n * E18,
          holders: 11,
          landed: [CHAIN_A, CHAIN_B],
        }),
      ],
      [
        fakeVerse({
          chainId: CHAIN_B,
          verseId: 7n,
          ts: 1_700_000_050n,
          normal: 50n * E18,
          leverage: 10n * E18,
          holders: 6,
          landed: [CHAIN_A, CHAIN_B],
        }),
      ],
    );
    setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
    setThreshold(world.rpc, LAUNCHER_B, UUSD, 20n * E18);
    try {
      // Round 1: both chains scanned; omni = 140 + 60 on both rows.
      await world.run();
      expect(await metricsRow(pool, 7n, CHAIN_A)).toMatchObject({
        omni_raised: (200n * E18).toString(),
        omni_holders: 17,
        omni_complete: true,
      });
      expect(await metricsRow(pool, 7n, CHAIN_B)).toMatchObject({
        omni_raised: (200n * E18).toString(),
        omni_holders: 17,
        omni_complete: true,
      });

      // Only chain A changes: legs bump and activity moves forward.
      const requestsBefore = {
        a: world.graphA.requests.length,
        b: world.graphB.requests.length,
      };
      world.graphA.rows[0]!.totalGenesisFunds = (110n * E18).toString();
      world.graphA.rows[0]!.lastActivityAt = '1700000200';

      const result2 = await world.run();
      // A's changed verse plus B's unchanged verse replayed inside the lookback window
      expect(result2).toEqual({ scanned: 2, written: 2 });

      // omni_raised = A new (110 + 40) + B stored old (50 + 10), on both landed rows
      expect(await metricsRow(pool, 7n, CHAIN_A)).toMatchObject({
        genesis_raised: (110n * E18).toString(),
        // verse-level size is the all-chain sum = A (110+40) + B (50+10).
        size_uasset: (210n * E18).toString(),
        omni_raised: (210n * E18).toString(),
        omni_holders: 17,
        omni_complete: true,
      });
      const rowB = await metricsRow(pool, 7n, CHAIN_B);
      expect(rowB).toMatchObject({
        // B's local columns untouched — single-writer, changed chain writes its own row only
        genesis_raised: (50n * E18).toString(),
        omni_raised: (210n * E18).toString(),
        omni_holders: 17,
        omni_complete: true,
      });
      // omni_as_of = min watermark across landed chains (A advanced, B stayed)
      expect(epochOf(rowB?.omni_as_of ?? null)).toBe(1_700_000_050);
      // Two landed rows, one verse-level identity/omni row.
      const { rows: totalsRows } = await pool.query<{ count: string }>(
        `SELECT count(*)::text AS count FROM verse_totals WHERE verse_id = '7'`,
      );
      expect(totalsRows[0]?.count).toBe('1');

      // The resume cursor is the lookback window: since = bookmark − 10 min.
      const roundTwoScan = world.graphA.requests
        .slice(requestsBefore.a)
        .find((request) => request.query.includes('lastActivityAt_gte'));
      expect(roundTwoScan?.variables).toEqual({
        since: (1_700_000_100n - STRUCTURE_LOOKBACK_SECONDS).toString(),
        first: 1000,
      });

      // No Graph sibling-chain reads anywhere: omni came from the database.
      for (const request of [...world.graphA.requests, ...world.graphB.requests]) {
        expect(request.query).not.toContain('verseId_in');
      }
      // B round 2: the one-hour readiness cache skips the probe, so only the
      // scan page re-walking its unchanged verse in the window is requested.
      expect(world.graphB.requests.length - requestsBefore.b).toBe(1);

      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_B, verse_id: '7', lane: 'price', attempts: 0, last_error: null },
        { chain_id: CHAIN_A, verse_id: '7', lane: 'price', attempts: 0, last_error: null },
        // First-sight treasury requests from round 1 are still queued (this
        // test never runs the treasury drain).
        { chain_id: CHAIN_B, verse_id: '7', lane: 'treasury', attempts: 0, last_error: null },
        { chain_id: CHAIN_A, verse_id: '7', lane: 'treasury', attempts: 0, last_error: null },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it("keeps the skipped chain's stored legs in the omni sums and marks the as-of stale", async () => {
    const world = await setupWorld(
      [
        fakeVerse({
          chainId: CHAIN_A,
          verseId: 7n,
          ts: 1_700_000_050n,
          normal: 100n * E18,
          leverage: 40n * E18,
          holders: 11,
          landed: [CHAIN_A, CHAIN_B],
        }),
      ],
      [
        fakeVerse({
          chainId: CHAIN_B,
          verseId: 7n,
          ts: 1_700_000_100n,
          normal: 50n * E18,
          leverage: 10n * E18,
          holders: 6,
          landed: [CHAIN_A, CHAIN_B],
        }),
      ],
    );
    setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
    setThreshold(world.rpc, LAUNCHER_B, UUSD, 20n * E18);
    try {
      // Round 1: both ready; omni = 140 + 60.
      await world.run();
      expect(await metricsRow(pool, 7n, CHAIN_A)).toMatchObject({
        genesis_raised: (100n * E18).toString(),
        omni_raised: (200n * E18).toString(),
      });

      // Round 2: chain A's indexer is down; chain B changed.
      world.graphA.mode = 'probe-error';
      // Round 1 cached a successful probe; a real schema regression fails the
      // lane's Graph reads and invalidates it, so force the same invalidation.
      invalidateIndexerReadiness(world.graphA.url);
      world.graphB.rows[0] = fakeVerse({
        chainId: CHAIN_B,
        verseId: 7n,
        ts: 1_700_000_300n,
        normal: 70n * E18,
        leverage: 10n * E18,
        holders: 6,
        landed: [CHAIN_A, CHAIN_B],
      });
      const result = await world.run();
      expect(result.notReady?.map((chain) => chain.chainId)).toEqual([CHAIN_A]);
      expect(result.written).toBeGreaterThan(0);

      // B's own legs advanced; the omni sums still count A's stored legs, so the
      // published total is never a silent partial.
      const rowB = await metricsRow(pool, 7n, CHAIN_B);
      expect(rowB).toMatchObject({
        size_uasset: (220n * E18).toString(),
        omni_raised: (220n * E18).toString(),
        omni_holders: 17,
        omni_complete: true,
      });
      // as-of names the oldest participating watermark: A's, frozen at round 1.
      expect(epochOf(rowB?.omni_as_of ?? null)).toBe(1_700_000_050);

      // A's local columns and watermark are untouched by the skipped round; the
      // verse-level totals moved because B's write republished them.
      expect(await metricsRow(pool, 7n, CHAIN_A)).toMatchObject({
        genesis_raised: (100n * E18).toString(),
        leverage_interest: (40n * E18).toString(),
        omni_raised: (220n * E18).toString(),
      });
      const { rows: syncA } = await pool.query<{ last_activity_ts: string }>(
        'SELECT last_activity_ts::text AS last_activity_ts FROM sync_state WHERE chain_id = $1',
        [CHAIN_A],
      );
      expect(syncA[0]?.last_activity_ts).toBe('1700000050');
    } finally {
      await world.pool.end();
    }
  });

  it('omni_supply publishes per landed subset, keeps the last complete sum, re-aggregates on heal', async () => {
    const world = await setupWorld(
      [
        fakeVerse({
          chainId: CHAIN_A,
          verseId: 22n,
          ts: 1_700_000_400n,
          stage: 'locked',
          normal: 100n * E18,
          leverage: 40n * E18,
          holders: 11,
          landed: [CHAIN_A, CHAIN_B],
        }),
      ],
      [],
    );
    world.rpc.memecoinOf.set('22', MEMECOIN_V9);
    world.rpc.supplyOf.set(MEMECOIN_V9, 300n * E18);
    try {
      // Round 1: only chain A holds a row. The landed subset {A} is complete,
      // so its supply publishes as the verse sum (live-rung subset semantics).
      await world.run();
      expect(await metricsRow(pool, 22n, CHAIN_A)).toMatchObject({
        local_supply: (300n * E18).toString(),
        omni_raised: (140n * E18).toString(),
        omni_supply: (300n * E18).toString(),
      });

      // Round 2: chain B lands at locked but its supply read fails. The
      // landed set grows and omni_raised picks B's legs up; the supply sum is
      // one input short, so the last complete sum survives — never a partial.
      world.rpc.supplyOf.set(MEMECOIN_V9, 'FAIL');
      world.graphB.rows.push(
        fakeVerse({
          chainId: CHAIN_B,
          verseId: 22n,
          ts: 1_700_000_500n,
          stage: 'locked',
          normal: 50n * E18,
          leverage: 10n * E18,
          holders: 6,
          landed: [CHAIN_A, CHAIN_B],
        }),
      );
      await world.run();
      expect(await metricsRow(pool, 22n, CHAIN_A)).toMatchObject({
        omni_raised: (200n * E18).toString(),
        omni_supply: (300n * E18).toString(), // kept: B's supply never landed
      });
      expect(await metricsRow(pool, 22n, CHAIN_B)).toMatchObject({
        local_supply: null,
        omni_raised: (200n * E18).toString(),
        omni_supply: (300n * E18).toString(),
      });

      // Round 3: B's supply read recovers (its null supply stays in the
      // retry set) — the sum re-aggregates over both landed chains.
      world.rpc.supplyOf.set(MEMECOIN_V9, 300n * E18);
      await world.run();
      expect(await metricsRow(pool, 22n, CHAIN_A)).toMatchObject({
        omni_supply: (600n * E18).toString(),
      });
      expect(await metricsRow(pool, 22n, CHAIN_B)).toMatchObject({
        local_supply: (300n * E18).toString(),
        omni_supply: (600n * E18).toString(),
      });
    } finally {
      await world.pool.end();
    }
  });

  it('omni_supply sums mixed-stage chains: a genesis sibling adds its own supply', async () => {
    const world = await setupWorld(
      [
        fakeVerse({
          chainId: CHAIN_A,
          verseId: 24n,
          ts: 1_700_000_400n,
          stage: 'locked',
          normal: 100n * E18,
          holders: 11,
          landed: [CHAIN_A, CHAIN_B],
        }),
      ],
      [
        fakeVerse({
          chainId: CHAIN_B,
          verseId: 24n,
          ts: 1_700_000_500n,
          stage: 'genesis',
          normal: 50n * E18,
          holders: 6,
          landed: [CHAIN_A, CHAIN_B],
        }),
      ],
    );
    // A locked: its pool minted 300. B still in genesis: nothing minted there, only
    // what OFT moved in (5). The fake keys supplies by memecoin, so each chain's
    // launcher resolves the verse to its own token.
    world.rpc.memecoinByLauncher.set(`${LAUNCHER_A}:24`, MEMECOIN_V9);
    world.rpc.supplyOf.set(MEMECOIN_V9, 300n * E18);
    world.rpc.memecoinByLauncher.set(`${LAUNCHER_B}:24`, MEMECOIN_V7);
    world.rpc.supplyOf.set(MEMECOIN_V7, 5n * E18);
    try {
      await world.run();
      expect(await metricsRow(pool, 24n, CHAIN_A)).toMatchObject({
        local_supply: (300n * E18).toString(),
        omni_supply: (305n * E18).toString(),
      });
      expect(await metricsRow(pool, 24n, CHAIN_B)).toMatchObject({
        stage: 'genesis',
        local_supply: (5n * E18).toString(),
        omni_supply: (305n * E18).toString(),
      });
    } finally {
      await world.pool.end();
    }
  });

  it('derives the landed set from stored rows, not the request list', async () => {
    // B is in the registration request set but its delivery never landed: B
    // has no Graph entity and never gains a row. The request id must not
    // enter the landed set — a verse is not blocked from omni by a chain
    // that will never land (failed delivery; retry past endTime reverts
    // RegistrationExpired forever).
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 8n,
        ts: 1_700_000_100n,
        normal: 10n * E18,
        leverage: 4n * E18,
        holders: 5,
        landed: [CHAIN_A, CHAIN_B], // request set: B was requested, never landed
      }),
    ]);
    try {
      await world.run();
      expect(await metricsRow(pool, 8n, CHAIN_A)).toMatchObject({
        size_uasset: (14n * E18).toString(),
        landed_chain_ids: [CHAIN_A],
        omni_raised: (14n * E18).toString(),
        omni_holders: 5,
        omni_complete: true,
      });
    } finally {
      await world.pool.end();
    }
  });

  it('publishes omni over the landed subset when the request set names a chain that never lands', async () => {
    // Request ⊃ landed: A and B both hold the verse, C's delivery failed and
    // no retry can succeed past endTime. The omni sums cover exactly the
    // landed chains; C never enters verse_totals.landed_chain_ids.
    const world = await setupWorld(
      [
        fakeVerse({
          chainId: CHAIN_A,
          verseId: 52n,
          ts: 1_700_000_200n,
          normal: 10n * E18,
          leverage: 2n * E18,
          holders: 4,
          landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        }),
      ],
      [
        fakeVerse({
          chainId: CHAIN_B,
          verseId: 52n,
          ts: 1_700_000_250n,
          normal: 5n * E18,
          leverage: 3n * E18,
          holders: 6,
          landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        }),
      ],
    );
    try {
      await world.run();
      // A legs (10+2) + B legs (5+3); holders 4 + 6 — over the landed subset.
      for (const chainId of [CHAIN_A, CHAIN_B]) {
        expect(await metricsRow(pool, 52n, chainId)).toMatchObject({
          landed_chain_ids: [CHAIN_B, CHAIN_A], // ascending, as written
          omni_raised: (20n * E18).toString(),
          omni_holders: 10,
          omni_complete: true,
        });
      }
    } finally {
      await world.pool.end();
    }
  });

  it('publishes the readable-chain sum as incomplete when the stored landed set names a chain with no row', async () => {
    const verse = fakeVerse({
      chainId: CHAIN_A,
      verseId: 9n,
      ts: 1_700_000_100n,
      normal: 10n * E18,
      leverage: 2n * E18,
      holders: 4,
      landed: [CHAIN_A],
    });
    const world = await setupWorld([verse]);
    try {
      await world.run();
      expect(await metricsRow(pool, 9n, CHAIN_A)).toMatchObject({
        omni_raised: (12n * E18).toString(),
        omni_complete: true,
      });

      // The legs grow and the stored set names B, whose row never arrived:
      // B contributes nothing; the readable chains' sum is published, never a
      // null and never a kept stale value.
      verse.totalGenesisFunds = (30n * E18).toString();
      verse.lastActivityAt = '1700000300';
      await pool.query(
        `UPDATE verse_totals SET landed_chain_ids = ARRAY[$1::int, $2::int]
         WHERE verse_id = '9'`,
        [CHAIN_A, CHAIN_B],
      );
      await world.run();

      expect(await metricsRow(pool, 9n, CHAIN_A)).toMatchObject({
        size_uasset: (32n * E18).toString(),
        omni_raised: (32n * E18).toString(),
        omni_holders: 4,
        omni_complete: false, // B stays unreadable: the reconcile omni queue keeps retrying
      });
    } finally {
      await world.pool.end();
    }
  });

  it('unions sibling landed sets so a stale row cannot publish a partial omni sum', async () => {
    // Chain B's Graph row still reports landed=[B] (its insert-time list), but
    // A's stored row already knows the verse also landed on B. Using only the
    // current row's set would mark B's own legs complete and leave A stale.
    const world = await setupWorld(
      [],
      [
        fakeVerse({
          chainId: CHAIN_B,
          verseId: 50n,
          ts: 1_700_000_900n,
          normal: 5n * E18,
          holders: 3,
          landed: [CHAIN_B],
        }),
      ],
    );
    try {
      await pool.query(
        `INSERT INTO verse_metrics (
           verse_id, chain_id, stage, genesis_raised, leverage_interest, local_holders)
         VALUES ('50', $1, 'genesis', $2::numeric, 0, 7)`,
        [CHAIN_A, (10n * E18).toString()],
      );
      await pool.query(
        `INSERT INTO verse_totals (
           verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset, omni_complete)
         VALUES ('50', 'UUSD', false, ARRAY[$1::int, $2::int], $3::numeric, false)`,
        [CHAIN_A, CHAIN_B, (10n * E18).toString()],
      );

      await world.run();

      // A legs 10 + B legs 5; holders 7 + 3 — on BOTH rows, written verse-wide.
      for (const chainId of [CHAIN_A, CHAIN_B]) {
        expect(await metricsRow(pool, 50n, chainId)).toMatchObject({
          omni_raised: (15n * E18).toString(),
          omni_holders: 10,
          omni_complete: true,
        });
      }
    } finally {
      await world.pool.end();
    }
  });

  it('publishes the readable chains and stays incomplete when a sibling holder count is missing', async () => {
    const world = await setupWorld(
      [],
      [
        fakeVerse({
          chainId: CHAIN_B,
          verseId: 51n,
          ts: 1_700_000_950n,
          normal: 5n * E18,
          holders: 4,
          landed: [CHAIN_A, CHAIN_B],
        }),
      ],
    );
    try {
      // A NULL local_holders makes the chain unreadable: it contributes
      // nothing to the published sum and keeps omni_complete false.
      await pool.query(
        `INSERT INTO verse_metrics (
           verse_id, chain_id, stage, genesis_raised, leverage_interest, local_holders)
         VALUES ('51', $1, 'genesis', $2::numeric, 0, NULL)`,
        [CHAIN_A, (10n * E18).toString()],
      );
      await pool.query(
        `INSERT INTO verse_totals (
           verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset, omni_complete)
         VALUES ('51', 'UUSD', false, ARRAY[$1::int, $2::int], $3::numeric, false)`,
        [CHAIN_A, CHAIN_B, (10n * E18).toString()],
      );

      await world.run();

      for (const chainId of [CHAIN_A, CHAIN_B]) {
        expect(await metricsRow(pool, 51n, chainId)).toMatchObject({
          // A legs 10 + B legs 5; holders 4 (B only — A's NULL drops out)
          omni_raised: (15n * E18).toString(),
          omni_holders: 4,
          omni_complete: false,
        });
      }
    } finally {
      await world.pool.end();
    }
  });

  it('publishes the readable-chain omni when the stored set names a chain with no row', async () => {
    // The stored set names a chain with no row: the readable chains' sum is
    // published, never a null whole value.
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 53n,
        ts: 1_700_000_300n,
        normal: 10n * E18,
        holders: 5,
        landed: [CHAIN_A],
      }),
    ]);
    try {
      // An existing sibling row on B imports the poisoned stored set
      // {B, C}; C holds no row and never lands.
      await pool.query(
        `INSERT INTO verse_metrics (
           verse_id, chain_id, stage, genesis_raised, leverage_interest, local_holders)
         VALUES ('53', $1, 'genesis', $2::numeric, 0, 3)`,
        [CHAIN_B, (4n * E18).toString()],
      );
      await pool.query(
        `INSERT INTO verse_totals (
           verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset, omni_complete)
         VALUES ('53', 'UUSD', false, ARRAY[$1::int, $2::int], $3::numeric, false)`,
        [CHAIN_B, CHAIN_C, (14n * E18).toString()],
      );

      await world.run();

      expect(await metricsRow(pool, 53n, CHAIN_A)).toMatchObject({
        landed_chain_ids: [CHAIN_B, CHAIN_A, CHAIN_C], // stored superset kept until the rebuild
        omni_raised: (14n * E18).toString(), // A legs 10 + B legs 4
        omni_holders: 8, // 5 + 3 — C (rowless) contributes nothing
        omni_complete: false,
      });
    } finally {
      await world.pool.end();
    }
  });
});

afterEach(async () => {
  await Promise.all(openServers.splice(0).map((server) => server.close()));
});
