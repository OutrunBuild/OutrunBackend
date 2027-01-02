import { Pool } from 'pg';
import { beforeAll, describe, expect, it, vi } from 'vitest';
import { TREASURY_EVENTS_LANE_ID } from '../../src/health.ts';
import type { DirtyRef } from '../../src/ingest/dirty.ts';
import type { TreasuryEventCursors } from '../../src/ingest/graph.ts';
import { createTreasuryLane, TREASURY_EVENT_EPOCH } from '../../src/lanes/treasury.ts';
import {
  CHAIN_A,
  CHAIN_B,
  CHAIN_C,
  silentLogger,
  databaseUrl,
  createFakePorts,
  subsetWhitelist,
} from '../helpers/treasury-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('treasury lane: governance events', () => {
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
  it('polls the governance feed from the head, upserts dirty rows and persists per-feed seq cursors', async () => {
    const head = { block: 1_000n, deployment: 'QmTestDeployment' };
    const calls: Array<{ chainId: number; cursors: TreasuryEventCursors }> = [];
    const enqueued: DirtyRef[] = [];
    const next: TreasuryEventCursors = {
      deployments: 1_000_000_000n,
      activities: 1_000_000_001n,
      claims: 1_000_000_002n,
    };
    const lane = createTreasuryLane({
      pool,
      whitelist: subsetWhitelist,
      balances: createFakePorts().reader,
      governors: createFakePorts().governors,
      prices: () => ({}),
      events: {
        reader: {
          async fetchTreasuryHead() {
            return head;
          },
          async fetchTreasuryEvents(chainId, cursors) {
            calls.push({ chainId, cursors });
            return { verseIds: [7n, 8n], cursors: next, events: 3 };
          },
        },
        chains: [CHAIN_B],
      },
      dirty: {
        async enqueueOrReviveDirty(refs) {
          enqueued.push(...refs);
        },
        async enqueueDirty(chainId, verseId, laneName) {
          enqueued.push({ chainId, verseId, lane: laneName });
        },
      },
      logger: silentLogger,
    });

    expect(await lane.pollEvents()).toEqual({
      queued: 2,
      chains: 1,
      errors: 0,
      errorChains: [],
    });
    const expected: DirtyRef[] = [
      { chainId: CHAIN_B, verseId: 7n, lane: 'treasury' },
      { chainId: CHAIN_B, verseId: 8n, lane: 'treasury' },
    ];
    expect(enqueued).toEqual(expected);

    const { rows } = await pool.query<{ note: string | null }>(
      'SELECT note FROM service_heartbeat WHERE id = $1',
      [TREASURY_EVENTS_LANE_ID],
    );
    expect(JSON.parse(rows[0]?.note ?? '{}')).toMatchObject({
      epoch: TREASURY_EVENT_EPOCH,
      errorChains: [],
      cursor: {
        [CHAIN_B]: {
          deployment: 'QmTestDeployment',
          deployments: '1000000000',
          activities: '1000000001',
          claims: '1000000002',
        },
      },
    });

    // First tick starts at the head block (seq = block × 1e6 - 1); the next
    // tick resumes from the per-feed cursors just persisted.
    await lane.pollEvents();
    expect(calls[0]?.cursors).toEqual({
      deployments: 999_999_999n,
      activities: 999_999_999n,
      claims: 999_999_999n,
    });
    expect(calls[1]?.cursors).toEqual(next);
  });

  it('ignores a cursor row from an older feed epoch or another deployment', async () => {
    await pool.query(
      `INSERT INTO service_heartbeat (id, beat_at, note)
       VALUES ($1, now(), $2)
       ON CONFLICT (id) DO UPDATE SET note = EXCLUDED.note`,
      [
        TREASURY_EVENTS_LANE_ID,
        JSON.stringify({
          epoch: TREASURY_EVENT_EPOCH - 1,
          cursor: {
            [CHAIN_B]: {
              deployment: 'QmOld',
              deployments: '5',
              activities: '5',
              claims: '5',
            },
          },
        }),
      ],
    );
    const calls: TreasuryEventCursors[] = [];
    const lane = createTreasuryLane({
      pool,
      whitelist: subsetWhitelist,
      balances: createFakePorts().reader,
      governors: createFakePorts().governors,
      prices: () => ({}),
      events: {
        reader: {
          async fetchTreasuryHead() {
            return { block: 1_000n, deployment: 'QmTestDeployment' };
          },
          async fetchTreasuryEvents(_chainId, prior) {
            calls.push(prior);
            return { verseIds: [], cursors: prior, events: 0 };
          },
        },
        chains: [CHAIN_B],
      },
      dirty: {
        async enqueueOrReviveDirty() {},
        async enqueueDirty() {},
      },
      logger: silentLogger,
    });

    await lane.pollEvents();
    // A newer epoch means a new/changed feed handler: its older events need a
    // backfill, and the stale cursor must not be trusted; start at the head.
    expect(calls[0]).toEqual({
      deployments: 999_999_999n,
      activities: 999_999_999n,
      claims: 999_999_999n,
    });
  });

  it('resets the cursor when the subgraph deployment id changes', async () => {
    await pool.query(
      `INSERT INTO service_heartbeat (id, beat_at, note)
       VALUES ($1, now(), $2)
       ON CONFLICT (id) DO UPDATE SET note = EXCLUDED.note`,
      [
        TREASURY_EVENTS_LANE_ID,
        JSON.stringify({
          epoch: TREASURY_EVENT_EPOCH,
          cursor: {
            [CHAIN_B]: {
              deployment: 'QmOldDeployment',
              deployments: '7000',
              activities: '7000',
              claims: '7000',
            },
          },
        }),
      ],
    );
    const calls: TreasuryEventCursors[] = [];
    const lane = createTreasuryLane({
      pool,
      whitelist: subsetWhitelist,
      balances: createFakePorts().reader,
      governors: createFakePorts().governors,
      prices: () => ({}),
      events: {
        reader: {
          async fetchTreasuryHead() {
            return { block: 2_000n, deployment: 'QmNewDeployment' };
          },
          async fetchTreasuryEvents(_chainId, prior) {
            calls.push(prior);
            return { verseIds: [], cursors: prior, events: 0 };
          },
        },
        chains: [CHAIN_B],
      },
      dirty: {
        async enqueueOrReviveDirty() {},
        async enqueueDirty() {},
      },
      logger: silentLogger,
    });

    await lane.pollEvents();
    // A reindex/graft changes the deployment id; the old seq belongs to rows
    // that may have a different ordering, so start from the new head.
    expect(calls[0]).toEqual({
      deployments: 1_999_999_999n,
      activities: 1_999_999_999n,
      claims: 1_999_999_999n,
    });
  });

  it('reports every configured chain as failed when the event cursor cannot be read', async () => {
    const querySpy = vi.spyOn(pool, 'query').mockRejectedValueOnce(new Error('db unavailable'));
    const lane = createTreasuryLane({
      pool,
      whitelist: subsetWhitelist,
      balances: createFakePorts().reader,
      governors: createFakePorts().governors,
      prices: () => ({}),
      events: {
        reader: {
          async fetchTreasuryHead() {
            throw new Error('must not read the feed');
          },
          async fetchTreasuryEvents() {
            throw new Error('must not read the feed');
          },
        },
        chains: [CHAIN_A, CHAIN_C],
      },
      dirty: {
        async enqueueOrReviveDirty() {},
        async enqueueDirty() {},
      },
      logger: silentLogger,
    });

    const result = await lane.pollEvents();
    expect(querySpy).toHaveBeenCalledTimes(1);
    expect(result).toEqual({
      queued: 0,
      chains: 2,
      errors: 2,
      errorChains: [CHAIN_A, CHAIN_C],
    });
  });

  it('uses one combined feed request in steady state and refetches after a deployment change', async () => {
    await pool.query('DELETE FROM service_heartbeat WHERE id = $1', [TREASURY_EVENTS_LANE_ID]);
    let deployment = 'QmTestDeployment';
    const calls = { head: 0, events: 0, combined: 0 };
    const enqueued: DirtyRef[] = [];
    const lane = createTreasuryLane({
      pool,
      whitelist: subsetWhitelist,
      balances: createFakePorts().reader,
      governors: createFakePorts().governors,
      prices: () => ({}),
      events: {
        reader: {
          async fetchTreasuryHead() {
            calls.head += 1;
            return { block: 1_000n, deployment };
          },
          async fetchTreasuryEvents(_chainId, prior) {
            calls.events += 1;
            return { verseIds: [], cursors: prior, events: 0 };
          },
          async fetchTreasuryFeed(_chainId, prior) {
            calls.combined += 1;
            if (deployment === 'QmTestDeployment') {
              return {
                head: { block: 1_000n, deployment },
                page: {
                  verseIds: [11n],
                  cursors: { ...prior, deployments: prior.deployments + 1n },
                  events: 1,
                },
              };
            }
            return {
              head: { block: 2_000n, deployment },
              page: { verseIds: [], cursors: prior, events: 0 },
            };
          },
        },
        chains: [CHAIN_A],
      },
      dirty: {
        async enqueueOrReviveDirty(refs) {
          enqueued.push(...refs);
        },
        async enqueueDirty(chainId, verseId, laneName) {
          enqueued.push({ chainId, verseId, lane: laneName });
        },
      },
      logger: silentLogger,
    });

    // First poll has no cursor: it reads the head, then starts the feeds at head.
    await lane.pollEvents();
    expect(calls).toEqual({ head: 1, events: 1, combined: 0 });

    // Steady state: one request returns the head and all three pages.
    await lane.pollEvents();
    expect(calls).toEqual({ head: 1, events: 1, combined: 1 });
    expect(enqueued).toEqual([{ chainId: CHAIN_A, verseId: 11n, lane: 'treasury' }]);

    // Deployment change: the combined page is discarded, the cursor resets to
    // the new head and the feed is fetched once from that head.
    deployment = 'QmNewDeployment';
    await lane.pollEvents();
    expect(calls).toEqual({ head: 1, events: 2, combined: 2 });

    const { rows } = await pool.query<{ note: string | null }>(
      'SELECT note FROM service_heartbeat WHERE id = $1',
      [TREASURY_EVENTS_LANE_ID],
    );
    expect(JSON.parse(rows[0]?.note ?? '{}')).toMatchObject({
      cursor: {
        [CHAIN_A]: {
          deployment: 'QmNewDeployment',
          deployments: '1999999999',
          activities: '1999999999',
          claims: '1999999999',
        },
      },
    });
  });

  it('keeps the cursor when the feed read fails and never enqueues', async () => {
    const lane = createTreasuryLane({
      pool,
      whitelist: subsetWhitelist,
      balances: createFakePorts().reader,
      governors: createFakePorts().governors,
      prices: () => ({}),
      events: {
        reader: {
          async fetchTreasuryHead() {
            throw new Error('subgraph down');
          },
          async fetchTreasuryEvents() {
            throw new Error('must not read');
          },
        },
        chains: [CHAIN_B],
      },
      dirty: {
        async enqueueOrReviveDirty() {
          throw new Error('must not upsert');
        },
        async enqueueDirty() {
          throw new Error('must not enqueue');
        },
      },
      logger: silentLogger,
    });

    expect(await lane.pollEvents()).toEqual({
      queued: 0,
      chains: 1,
      errors: 1,
      errorChains: [CHAIN_B],
    });
    const { rows } = await pool.query<{ note: string | null }>(
      'SELECT note FROM service_heartbeat WHERE id = $1',
      [TREASURY_EVENTS_LANE_ID],
    );
    // A failed chain's cursor stays absent: the next poll re-fetches from head.
    expect(JSON.parse(rows[0]?.note ?? '{}')).toMatchObject({
      cursor: {},
      errorChains: [CHAIN_B],
    });
  });
});
