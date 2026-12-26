// Backfill contract: a resumable load that
//   1. walks from its OWN cursor (sync_state.backfill_cursor), not the live
//      structure bookmark — the worker starts first and is already at head;
//   2. resumes without duplicating rows and never lets a stale snapshot
//      overwrite a row a live lane wrote later (the version is the DB clock
//      read before the page arrives);
//   3. never advances past a partially consumed page (a limit run cannot skip
//      a row whose lastActivityAt is smaller than the last written row's);
//   4. backfills treasury balances too, queues dirty(treasury) on failure and
//      keeps backfill_done closed until the retry succeeds;
//   5. flips sync_state.backfill_done only when the walk finishes cleanly.
// Graph is a fake reader and RPC a fake balance port; Postgres is real.
import { fileURLToPath } from 'node:url';

import { pino } from 'pino';
import { Pool } from 'pg';
import { runner } from 'node-pg-migrate';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import type { Address } from 'viem';

import { backfill, parseBackfillArgs, type BackfillDeps } from '../src/backfill.ts';
import { loadConfig } from '../src/config.ts';
import { createDirtyStore } from '../src/ingest/dirty.ts';
import type { GraphReader, VersePage, VerseRow } from '../src/ingest/graph.ts';
import type { StructureLanePorts } from '../src/lanes/structure.ts';
import type { TreasuryBalanceReader, TreasuryGovernorReader } from '../src/lanes/treasury.ts';
import type { TreasuryPriceSnapshot } from '../src/metrics/treasury-assets.ts';
import { readFileSync } from 'node:fs';

const CHAIN_A = 421614;
const CHAIN_B = 84532;
// Follow config/chains.json (loadConfig reads the same file) so fixtures never drift from it.
const UUSD = (
  JSON.parse(readFileSync(new URL('../config/chains.json', import.meta.url), 'utf8')) as {
    chains: Record<string, { treasuryWhitelist: { symbol: string; address: string }[] }>;
  }
).chains[String(CHAIN_A)].treasuryWhitelist.find((t) => t.symbol === 'UUSD')!.address;
const GOVERNOR = '0x00000000000000000000000000000000000000e0' as Address;
const E18 = 10n ** 18n;
const silentLogger = pino({ enabled: false });
const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

function verseRow(
  chainId: number,
  verseId: bigint,
  ts: bigint,
  overrides: Partial<VerseRow> = {},
): VerseRow {
  return {
    id: `${chainId}-${verseId.toString()}`,
    chainId,
    verseId,
    uAsset: UUSD,
    stage: 'genesis',
    flashGenesis: false,
    genesisRaised: E18,
    leverageInterest: 0n,
    creditInterest: 0n,
    leveragedDebt: 0n,
    preorderRaised: 0n,
    participantCount: 3,
    endTime: ts + 1_000n,
    unlockTime: ts + 2_000n,
    registeredAtTimestamp: ts - 100n,
    omnichainIds: [BigInt(chainId)],
    lastActivityAt: ts,
    ...overrides,
  };
}

type PageRequest = { since: bigint; afterId: string };

/**
 * Faithful (lastActivityAt asc, id asc) keyset paging, one fake page size.
 * `onPage` fires while the page is being fetched (before it is yielded), which
 * is exactly the window the snapshot-version test needs to simulate.
 */
class FakeReader implements GraphReader {
  readonly rows: VerseRow[];
  readonly pageSize: number;
  readonly requests: PageRequest[] = [];
  onPage: ((index: number) => Promise<void>) | null = null;

  constructor(rows: VerseRow[], pageSize: number) {
    this.rows = rows;
    this.pageSize = pageSize;
  }

  async *fetchChangedVerses(
    chainId: number,
    since: bigint,
    afterId: string,
  ): AsyncGenerator<VersePage, void, unknown> {
    this.requests.push({ since, afterId });
    const matching = this.rows
      .filter(
        (row) =>
          row.chainId === chainId &&
          (row.lastActivityAt > since || (row.lastActivityAt === since && row.id > afterId)),
      )
      .sort((a, b) =>
        a.lastActivityAt !== b.lastActivityAt
          ? a.lastActivityAt < b.lastActivityAt
            ? -1
            : 1
          : a.id < b.id
            ? -1
            : a.id > b.id
              ? 1
              : 0,
      );
    let index = 0;
    for (let offset = 0; offset < matching.length; offset += this.pageSize) {
      if (this.onPage !== null) await this.onPage(index);
      yield { verses: matching.slice(offset, offset + this.pageSize), headBlock: 900n };
      index += 1;
    }
  }

  async fetchVersesByIds(chainId: number, verseIds: readonly bigint[]): Promise<VersePage> {
    return {
      verses: this.rows.filter(
        (row) => row.chainId === chainId && verseIds.some((id) => id === row.verseId),
      ),
      headBlock: 900n,
    };
  }
}

type FakeTreasury = {
  multicalls: number;
  governorLookups: number;
  fail: boolean;
  /** Fires during the balance read: the window an event can invalidate. */
  onRead?: () => Promise<void>;
  balances: TreasuryBalanceReader;
  governors: TreasuryGovernorReader;
  prices: () => TreasuryPriceSnapshot;
};

function createFakeTreasury(governed: ReadonlySet<string>): FakeTreasury {
  const treasury: FakeTreasury = {
    multicalls: 0,
    governorLookups: 0,
    fail: false,
    balances: {
      async readBalances(_chainId, _holder, tokens) {
        treasury.multicalls += 1;
        if (treasury.onRead !== undefined) await treasury.onRead();
        const out = new Map<string, bigint | null>();
        for (const token of tokens) {
          out.set(
            token.address.toLowerCase(),
            treasury.fail ? null : token.symbol === 'UUSD' ? 5n * E18 : 0n,
          );
        }
        return out;
      },
    },
    governors: {
      async resolveGovernor(_chainId, verseId) {
        treasury.governorLookups += 1;
        return governed.has(verseId.toString()) ? GOVERNOR : null;
      },
      async resolveGovernors(_chainId, verseIds) {
        const out = new Map<string, Address | null>();
        for (const verseId of verseIds) {
          treasury.governorLookups += 1;
          out.set(verseId.toString(), governed.has(verseId.toString()) ? GOVERNOR : null);
        }
        return { resolved: out, failed: 0 };
      },
    },
    prices: () => ({}),
  };
  return treasury;
}

/** Per-address decimals() answers; absent = 18 (the normal whitelist case). */
const decimalsByAddress = new Map<string, number>();

const ports: StructureLanePorts = {
  async readThresholds() {
    // Thresholds arrive keyed by uAsset ADDRESS (the RPC call's input).
    return new Map([[UUSD.toLowerCase(), 2n * E18]]);
  },
  async readTotalSupplies(_chainId, verseIds) {
    const out = new Map<string, bigint | null>();
    for (const verseId of verseIds) out.set(verseId.toString(), 10n * E18);
    return out;
  },
  async readUAssetDecimals(_chainId, assets) {
    return new Map(
      assets.map((asset) => [
        asset.toLowerCase(),
        decimalsByAddress.get(asset.toLowerCase()) ?? 18,
      ]),
    );
  },
};

describe.skipIf(!databaseUrl)('backfill', () => {
  let pool: Pool;
  let config: ReturnType<typeof loadConfig>;

  beforeAll(async () => {
    pool = new Pool({ connectionString: databaseUrl });
    // Built here, not at module load: loadConfig rejects an empty URL, which would
    // fail the whole file before the suite's skip could take effect.
    config = loadConfig({
      DATABASE_URL: databaseUrl,
      RECOMPUTE_TOKEN: 'backfill-test-token',
      SUBGRAPH_URL_421614: 'http://127.0.0.1:1/graphql',
      SUBGRAPH_URL_84532: 'http://127.0.0.1:1/graphql',
      SUBGRAPH_URL_11155111: 'http://127.0.0.1:1/graphql',
    });
    await runner({
      databaseUrl,
      dir: fileURLToPath(new URL('../migrations', import.meta.url)),
      direction: 'up',
      migrationsTable: 'pgmigrations',
      advisoryLockMode: 'wait',
      log: () => {},
    });
  });

  beforeEach(async () => {
    decimalsByAddress.clear();
    await pool.query(
      'TRUNCATE verse_metrics, verse_totals, sync_state, threshold_state, dirty, service_heartbeat',
    );
  });

  afterAll(async () => {
    await pool.end();
  });

  function baseDeps(reader: GraphReader, treasury: FakeTreasury): BackfillDeps {
    return {
      pool,
      config,
      chain: CHAIN_A,
      structure: {
        reader,
        dirty: createDirtyStore(pool),
        ports,
      },
      treasury: {
        balances: treasury.balances,
        governors: treasury.governors,
        prices: treasury.prices,
      },
      // Tests must not sleep: an effectively unbounded rate disables pacing.
      rate: 1_000_000,
      logger: silentLogger,
    };
  }

  it('resumes from its own cursor without duplicating rows and backfills treasury balances', async () => {
    const rows: VerseRow[] = [];
    for (let verseId = 1n; verseId <= 10n; verseId += 1n) {
      rows.push(verseRow(CHAIN_A, verseId, 1_000_000n + verseId * 1_000n));
    }
    // A different chain's rows must never be written by a --chain run.
    rows.push(verseRow(CHAIN_B, 1n, 1_000_000n + 11_000n, { id: `${CHAIN_B}-1` }));
    const reader = new FakeReader(rows, 3);
    const governed = new Set(rows.map((row) => row.verseId.toString()));
    const treasury = createFakeTreasury(governed);

    const first = await backfill({ ...baseDeps(reader, treasury), limit: 4 });
    expect(first.chains).toHaveLength(1);
    // --limit is a soft cap at page granularity: the run finishes the page it
    // started (3 rows here) instead of stopping mid-page and losing progress.
    expect(first.chains[0]).toMatchObject({
      chainId: CHAIN_A,
      scanned: 6,
      written: 6,
      skipped: 0,
      treasurySynced: 6,
      treasuryFailed: 0,
      done: false,
    });

    const partial = await pool.query<{ chain: string; rows: string }>(
      `SELECT count(*)::text AS rows, count(DISTINCT chain_id)::text AS chain FROM verse_metrics`,
    );
    expect(partial.rows[0]).toEqual({ rows: '6', chain: '1' });
    const state = await pool.query<{
      backfill_done: boolean;
      cursor_ts: string | null;
      cursor_id: string | null;
      cursor_id_ordered: boolean;
      walk_finished: boolean | null;
    }>(
      `SELECT backfill_done,
              backfill_cursor->>'lastActivityTs' AS cursor_ts,
              backfill_cursor->>'lastId' AS cursor_id,
              backfill_cursor->'idOrdered' = 'true'::jsonb AS cursor_id_ordered,
              backfill_cursor->'finished' = 'true'::jsonb AS walk_finished
       FROM sync_state WHERE chain_id = $1`,
      [CHAIN_A],
    );
    // The whole page was consumed, so the cursor advances to its last row and
    // keeps the Graph id needed to resume inside a timestamp group. The
    // idOrdered flag marks the id cursor as safe (the tie walk is id-ordered).
    expect(state.rows[0]).toEqual({
      backfill_done: false,
      cursor_ts: (1_000_000n + 6_000n).toString(),
      cursor_id: `${CHAIN_A}-6`,
      cursor_id_ordered: true,
      walk_finished: false,
    });

    // Structural columns and the treasury snapshot both landed.
    const stored = await pool.query<{
      raise_asset: string;
      progress: string;
      size: string;
      treasury_assets: Record<string, string>;
      treasury_usd: string;
    }>(
      `SELECT t.raise_asset, m.progress_sort::text AS progress, t.size_uasset::text AS size,
              t.treasury_assets, t.treasury_usd::text AS treasury_usd
       FROM verse_metrics m
       JOIN verse_totals t ON t.verse_id = m.verse_id
       WHERE m.chain_id = $1 ORDER BY m.verse_id LIMIT 1`,
      [CHAIN_A],
    );
    expect(stored.rows[0]?.raise_asset).toBe('UUSD'); // symbol domain, not the address
    expect(stored.rows[0]?.progress).toBe('50.000000'); // 1 / 2 UUSD
    expect(stored.rows[0]?.size).toBe(E18.toString());
    expect(stored.rows[0]?.treasury_assets).toEqual({ UUSD: (5n * E18).toString() });
    expect(stored.rows[0]?.treasury_usd).toBe('5.000000');
    expect(treasury.multicalls).toBe(6);

    // The price lane is nudged for rows outside the live window so market caps land later.
    const dirty = await pool.query<{ rows: string }>(
      `SELECT count(*)::text AS rows FROM dirty WHERE lane = 'price' AND chain_id = $1`,
      [CHAIN_A],
    );
    expect(dirty.rows[0]?.rows).toBe('6');

    // Second run: resumes after the stored Graph id (verse 6), finishes the
    // chain, and sets backfill_done.
    const second = await backfill(baseDeps(reader, treasury));
    expect(second.chains[0]).toMatchObject({
      chainId: CHAIN_A,
      scanned: 4, // verses 7..10
      written: 4,
      skipped: 0,
      treasurySynced: 4,
      done: true,
    });

    const total = await pool.query<{ rows: string; verses: string }>(
      `SELECT count(*)::text AS rows, count(DISTINCT verse_id)::text AS verses
       FROM verse_metrics WHERE chain_id = $1`,
      [CHAIN_A],
    );
    expect(total.rows[0]).toEqual({ rows: '10', verses: '10' });
    const other = await pool.query<{ rows: string }>(
      'SELECT count(*)::text AS rows FROM verse_metrics WHERE chain_id = $1',
      [CHAIN_B],
    );
    expect(other.rows[0]?.rows).toBe('0');
    const done = await pool.query<{ backfill_done: boolean }>(
      'SELECT backfill_done FROM sync_state WHERE chain_id = $1',
      [CHAIN_A],
    );
    expect(done.rows[0]?.backfill_done).toBe(true);
  });

  it('restarts a cursor without the id-ordered flag at its timestamp group instead of trusting lastId', async () => {
    const ts = 1_000_000n;
    const rows = [1n, 2n, 3n, 4n].map((verseId) => verseRow(CHAIN_A, verseId, ts));
    const reader = new FakeReader(rows, 10);
    const treasury = createFakeTreasury(new Set(rows.map((row) => row.verseId.toString())));
    // A cursor without the id-ordered flag has a valid-looking id but no proof
    // that every smaller id in its group was visited.
    await pool.query(
      `INSERT INTO sync_state
         (chain_id, backfill_done, last_activity_ts, scanned_through_ts,
          scanned_through_block, updated_at, backfill_cursor)
       VALUES ($1, false, 0, 0, 0, now(), $2::jsonb)`,
      [
        CHAIN_A,
        JSON.stringify({
          lastActivityTs: ts.toString(),
          verseId: '2',
          lastId: `${CHAIN_A}-2`,
          finished: false,
        }),
      ],
    );

    const result = await backfill(baseDeps(reader, treasury));

    expect(reader.requests[0]).toEqual({ since: ts, afterId: '' });
    expect(result.chains[0]).toMatchObject({ scanned: 4, written: 4, done: true });
  });

  it('bills the shared pacer per payload row version, not per verse', async () => {
    const rows = [1n, 2n, 3n].map((verseId) =>
      verseRow(CHAIN_A, verseId, 1_000_000n + verseId * 1_000n),
    );
    const reader = new FakeReader(rows, 3);
    const treasury = createFakeTreasury(new Set(rows.map((row) => row.verseId.toString())));
    // 3 verses × (verse_metrics upsert + verse_totals upsert + the treasury snapshot row)
    // = 9 row versions at 9 rows/s, billed once per verse (3 rows = 333ms). The
    // first verse is immediate; the next two hold the run ≈667ms; assert 600 for timer slack.
    const startedAt = performance.now(); // monotonic: a wall-clock step must not fake the elapsed time
    const result = await backfill({ ...baseDeps(reader, treasury), rate: 9 });
    const elapsed = performance.now() - startedAt;
    expect(result.chains[0]).toMatchObject({ scanned: 3, written: 3, treasurySynced: 3 });
    expect(elapsed).toBeGreaterThanOrEqual(600);
  });

  it('starts from its own cursor (0) even when the live structure bookmark is at head', async () => {
    const rows = [
      verseRow(CHAIN_A, 1n, 1_000_000n),
      verseRow(CHAIN_A, 2n, 1_001_000n),
      verseRow(CHAIN_A, 3n, 1_002_000n),
    ];
    const reader = new FakeReader(rows, 10);
    const treasury = createFakeTreasury(new Set(['1', '2', '3']));
    // A live worker has already scanned up to head.
    await pool.query(
      `INSERT INTO sync_state
         (chain_id, backfill_done, last_activity_ts, last_activity_verse,
          scanned_through_ts, scanned_through_block, updated_at)
       VALUES ($1, false, $2, '3', $2, 900, now())`,
      [CHAIN_A, '1002000'],
    );

    const result = await backfill(baseDeps(reader, treasury));

    expect(result.chains[0]).toMatchObject({ scanned: 3, written: 3, done: true });
    // The walk began at the chain's beginning, not at the live bookmark - 600s.
    expect(reader.requests[0]?.since).toBe(0n);
    const count = await pool.query<{ rows: string }>(
      'SELECT count(*)::text AS rows FROM verse_metrics WHERE chain_id = $1',
      [CHAIN_A],
    );
    expect(count.rows[0]?.rows).toBe('3');
    // The live bookmark is untouched by the backfill.
    const live = await pool.query<{ last_activity_ts: string; cursor_ts: string | null }>(
      `SELECT last_activity_ts::text AS last_activity_ts,
              backfill_cursor->>'lastActivityTs' AS cursor_ts
       FROM sync_state WHERE chain_id = $1`,
      [CHAIN_A],
    );
    expect(live.rows[0]).toEqual({
      last_activity_ts: '1002000',
      cursor_ts: '1002000',
    });
  });

  it('advances only after a whole page, so a limit run cannot skip a lower-id row', async () => {
    // The reader orders by (lastActivityAt, id): v9 is the oldest activity, but
    // writes are ordered by verse id. The page is consumed whole, so advancing
    // to its last row cannot drop v9.
    const rows = [
      verseRow(CHAIN_A, 9n, 1_000n),
      verseRow(CHAIN_A, 3n, 2_000n),
      verseRow(CHAIN_A, 5n, 9_000n),
    ];
    const reader = new FakeReader(rows, 10);
    const treasury = createFakeTreasury(new Set(['3', '5', '9']));

    const first = await backfill({ ...baseDeps(reader, treasury), limit: 1 });
    expect(first.chains[0]).toMatchObject({ scanned: 3, written: 3, done: false });
    const cursor = await pool.query<{
      cursor_ts: string | null;
      cursor_id: string | null;
      finished: boolean | null;
    }>(
      `SELECT backfill_cursor->>'lastActivityTs' AS cursor_ts,
              backfill_cursor->>'lastId' AS cursor_id,
              backfill_cursor->'finished' = 'true'::jsonb AS finished
       FROM sync_state WHERE chain_id = $1`,
      [CHAIN_A],
    );
    // The whole page is committed before the limit stops the run, and the
    // cursor carries the page's Graph id for a mid-group resume.
    expect(cursor.rows[0]).toEqual({
      cursor_ts: '9000',
      cursor_id: `${CHAIN_A}-5`,
      finished: false,
    });

    const second = await backfill(baseDeps(reader, treasury));
    expect(second.chains[0]).toMatchObject({ scanned: 0, done: true });
    const ids = await pool.query<{ verse_id: string }>(
      `SELECT verse_id::text AS verse_id FROM verse_metrics
       WHERE chain_id = $1 ORDER BY verse_id`,
      [CHAIN_A],
    );
    expect(ids.rows.map((row) => row.verse_id)).toEqual(['3', '5', '9']);
  });

  it('stores the leveraged principal and credit slice the indexer reports next to the interest', async () => {
    const rows = [
      verseRow(CHAIN_A, 12n, 1_000n, {
        leverageInterest: 4n * E18,
        creditInterest: 1n * E18,
        leveragedDebt: 40n * E18,
      }),
    ];
    const reader = new FakeReader(rows, 10);
    const treasury = createFakeTreasury(new Set(['12']));

    const result = await backfill(baseDeps(reader, treasury));
    expect(result.chains[0]).toMatchObject({ written: 1, done: true });
    const { rows: stored } = await pool.query<{
      leverage_interest: string;
      credit_interest: string;
      leverage_debt: string;
    }>(
      `SELECT leverage_interest::text AS leverage_interest,
              credit_interest::text AS credit_interest,
              leverage_debt::text AS leverage_debt
       FROM verse_metrics WHERE chain_id = $1 AND verse_id = '12'`,
      [CHAIN_A],
    );
    expect(stored[0]).toEqual({
      leverage_interest: (4n * E18).toString(),
      credit_interest: (1n * E18).toString(),
      leverage_debt: (40n * E18).toString(),
    });
  });

  it('never overwrites a row that a live lane wrote after the backfill snapshot', async () => {
    const rows = [verseRow(CHAIN_A, 1n, 1_000_000n)];
    const reader = new FakeReader(rows, 3);
    const treasury = createFakeTreasury(new Set(['1']));

    await pool.query(
      `INSERT INTO verse_metrics
         (verse_id, chain_id, stage, genesis_raised, updated_at)
       VALUES ($1::numeric, $2, 'genesis', 999000000000000000000, now() + interval '1 hour')`,
      ['1', CHAIN_A],
    );
    await pool.query(
      `INSERT INTO verse_totals
         (verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset, updated_at)
       VALUES ($1::numeric, 'UUSD', false, ARRAY[$2::int], 999000000000000000000, now() + interval '1 hour')`,
      ['1', CHAIN_A],
    );

    const result = await backfill(baseDeps(reader, treasury));
    expect(result.chains[0]).toMatchObject({
      scanned: 1,
      written: 0,
      skipped: 1,
      treasurySynced: 1,
      done: true,
    });

    const stored = await pool.query<{ genesis: string; size: string }>(
      `SELECT m.genesis_raised::text AS genesis, t.size_uasset::text AS size
       FROM verse_metrics m
       JOIN verse_totals t ON t.verse_id = m.verse_id
       WHERE m.verse_id = '1' AND m.chain_id = $1`,
      [CHAIN_A],
    );
    // The live row's metrics survived; only the live-read treasury landed.
    expect(stored.rows[0]).toEqual({
      genesis: '999000000000000000000',
      size: '999000000000000000000',
    });
    const treasuryRow = await pool.query<{ treasury_assets: Record<string, string> }>(
      `SELECT treasury_assets FROM verse_totals WHERE verse_id = '1'`,
    );
    expect(treasuryRow.rows[0]?.treasury_assets).toEqual({ UUSD: (5n * E18).toString() });
  });

  it('captures the snapshot version before the page read, so a write during the fetch survives', async () => {
    const rows = [verseRow(CHAIN_A, 1n, 1_000_000n)];
    const reader = new FakeReader(rows, 10);
    const treasury = createFakeTreasury(new Set(['1']));
    await pool.query(
      `INSERT INTO verse_metrics
         (verse_id, chain_id, stage, genesis_raised, updated_at)
       VALUES ('1', $1, 'genesis', 1000, now() - interval '1 day')`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO verse_totals
         (verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset, updated_at)
       VALUES ('1', 'UUSD', false, ARRAY[$1::int], 1000, now() - interval '1 day')`,
      [CHAIN_A],
    );
    // Simulate a live lane committing while the backfill's page is in flight.
    // It stamps the DB clock, which is strictly after the version captured
    // before the fetch — the earlier snapshot must lose.
    let fired = false;
    reader.onPage = async (index) => {
      if (index !== 0 || fired) return;
      fired = true;
      await pool.query(
        `UPDATE verse_metrics
         SET genesis_raised = 999000000000000000000,
             updated_at = now()
         WHERE verse_id = '1' AND chain_id = $1`,
        [CHAIN_A],
      );
      await pool.query(
        `UPDATE verse_totals
         SET size_uasset = 999000000000000000000,
             updated_at = now()
         WHERE verse_id = '1'`,
      );
      await new Promise((resolve) => setTimeout(resolve, 10));
    };

    const result = await backfill(baseDeps(reader, treasury));
    expect(result.chains[0]).toMatchObject({ scanned: 1, written: 0, skipped: 1, done: true });

    const stored = await pool.query<{ genesis: string }>(
      `SELECT genesis_raised::text AS genesis FROM verse_metrics
       WHERE verse_id = '1' AND chain_id = $1`,
      [CHAIN_A],
    );
    expect(stored.rows[0]?.genesis).toBe('999000000000000000000');
  });

  it('queues dirty(treasury), keeps the gate closed, and reopens it after a successful retry', async () => {
    const rows = [verseRow(CHAIN_A, 1n, 1_000_000n)];
    const reader = new FakeReader(rows, 10);
    const treasury = createFakeTreasury(new Set(['1']));
    treasury.fail = true;

    const first = await backfill(baseDeps(reader, treasury));
    expect(first.chains[0]).toMatchObject({
      scanned: 1,
      treasurySynced: 0,
      treasuryFailed: 1,
      done: false,
    });
    const dirty = await pool.query<{ lane: string }>(
      `SELECT lane FROM dirty WHERE chain_id = $1 ORDER BY lane`,
      [CHAIN_A],
    );
    expect(dirty.rows.map((row) => row.lane)).toContain('treasury');
    const before = await pool.query<{ backfill_done: boolean }>(
      'SELECT backfill_done FROM sync_state WHERE chain_id = $1',
      [CHAIN_A],
    );
    expect(before.rows[0]?.backfill_done).toBe(false);
    const walk = await pool.query<{ finished: boolean }>(
      `SELECT backfill_cursor->'finished' = 'true'::jsonb AS finished
       FROM sync_state WHERE chain_id = $1`,
      [CHAIN_A],
    );
    // The walk itself finished; only the retry keeps the gate closed, which is
    // what lets the worker's drain open it without a second CLI run.
    expect(walk.rows[0]?.finished).toBe(true);

    // The worker's dirty drain retries the queued verse; the walk itself is
    // already complete, so a second backfill run only re-evaluates the gate.
    treasury.fail = false;
    await pool.query(`DELETE FROM dirty WHERE chain_id = $1 AND lane = 'treasury'`, [CHAIN_A]);
    const second = await backfill(baseDeps(reader, treasury));
    expect(second.chains[0]).toMatchObject({ treasuryFailed: 0, done: true });
    const after = await pool.query<{ backfill_done: boolean }>(
      'SELECT backfill_done FROM sync_state WHERE chain_id = $1',
      [CHAIN_A],
    );
    expect(after.rows[0]?.backfill_done).toBe(true);
    const remaining = await pool.query<{ rows: string }>(
      `SELECT count(*)::text AS rows FROM dirty WHERE chain_id = $1 AND lane = 'treasury'`,
      [CHAIN_A],
    );
    expect(remaining.rows[0]?.rows).toBe('0');
  });

  it('does not let an exhausted treasury row pin the backfill gate', async () => {
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       VALUES ($1, 999, 'treasury', 5, now())`,
      [CHAIN_A],
    );
    const rows = [verseRow(CHAIN_A, 1n, 1_000_000n)];
    const reader = new FakeReader(rows, 10);
    const treasury = createFakeTreasury(new Set(['1']));

    const result = await backfill(baseDeps(reader, treasury));

    expect(result.chains[0]).toMatchObject({ treasuryFailed: 0, done: true });
    const stored = await pool.query<{ backfill_done: boolean }>(
      'SELECT backfill_done FROM sync_state WHERE chain_id = $1',
      [CHAIN_A],
    );
    expect(stored.rows[0]?.backfill_done).toBe(true);
    // The parked row stays for health/reconcile; it does not block the gate.
    const parked = await pool.query<{ attempts: number }>(
      `SELECT attempts FROM dirty WHERE chain_id = $1 AND verse_id = '999' AND lane = 'treasury'`,
      [CHAIN_A],
    );
    expect(parked.rows[0]?.attempts).toBe(5);
  });

  it('revives a parked retry row when a new backfill treasury read fails', async () => {
    // A fresh backfill attempt is new evidence: the parked row is reset to
    // attempts 0, so its retry (and this failure) keeps the gate closed until
    // the worker drains it or the new run exhausts the cap again.
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       VALUES ($1, '1', 'treasury', 5, now())`,
      [CHAIN_A],
    );
    const rows = [verseRow(CHAIN_A, 1n, 1_000_000n)];
    const reader = new FakeReader(rows, 10);
    const treasury = createFakeTreasury(new Set(['1']));
    treasury.fail = true;

    const result = await backfill(baseDeps(reader, treasury));

    expect(result.chains[0]).toMatchObject({ treasuryFailed: 1, done: false });
    const parked = await pool.query<{ attempts: number }>(
      `SELECT attempts FROM dirty WHERE chain_id = $1 AND verse_id = '1' AND lane = 'treasury'`,
      [CHAIN_A],
    );
    expect(parked.rows[0]?.attempts).toBe(0);
    const gate = await pool.query<{ backfill_done: boolean }>(
      'SELECT backfill_done FROM sync_state WHERE chain_id = $1',
      [CHAIN_A],
    );
    expect(gate.rows[0]?.backfill_done).toBe(false);
  });

  it('keeps a treasury retry invalidated while the balance read is in flight', async () => {
    const rows = [verseRow(CHAIN_A, 1n, 1_000_000n)];
    const reader = new FakeReader(rows, 10);
    const treasury = createFakeTreasury(new Set(['1']));
    const store = createDirtyStore(pool);
    // The governance feed enqueues this verse mid-read: the page snapshot
    // is older than it, so the settle must leave the row for the worker.
    treasury.onRead = async () => {
      await store.enqueueOrReviveDirty?.([{ chainId: CHAIN_A, verseId: 1n, lane: 'treasury' }]);
    };

    const result = await backfill(baseDeps(reader, treasury));

    expect(result.chains[0]).toMatchObject({ treasurySynced: 1, done: false });
    const remaining = await pool.query<{ rows: string }>(
      `SELECT count(*)::text AS rows FROM dirty WHERE chain_id = $1 AND lane = 'treasury'`,
      [CHAIN_A],
    );
    expect(remaining.rows[0]?.rows).toBe('1');
  });

  it('clears a stale completion marker before a resumed walk', async () => {
    // The marker describes the CURRENT walk. A run that dies before writing any
    // page must not leave a previous run's `finished: true` behind.
    await pool.query(
      `INSERT INTO sync_state
         (chain_id, backfill_done, last_activity_ts, last_activity_verse,
          scanned_through_ts, scanned_through_block, updated_at, backfill_cursor)
       VALUES ($1, false, 1000000, '1', 1000000, 900, now(),
               '{"lastActivityTs":"1000000","verseId":"1","finished":true}'::jsonb)`,
      [CHAIN_A],
    );
    const failing: GraphReader = {
      async *fetchChangedVerses() {
        throw new Error('synthetic graph failure');
      },
      async fetchVersesByIds() {
        return { verses: [], headBlock: 0n };
      },
    };

    await expect(backfill(baseDeps(failing, createFakeTreasury(new Set())))).rejects.toThrow(
      'synthetic graph failure',
    );

    const cursor = await pool.query<{ cleared: boolean | null }>(
      `SELECT backfill_cursor->'finished' = 'false'::jsonb AS cleared
       FROM sync_state WHERE chain_id = $1`,
      [CHAIN_A],
    );
    expect(cursor.rows[0]?.cleared).toBe(true);
  });

  it('reads totalSupply for a row first seen at unlocked', async () => {
    const rows = [verseRow(CHAIN_A, 6n, 1_000_000n, { stage: 'unlocked' })];
    const reader = new FakeReader(rows, 10);
    const treasury = createFakeTreasury(new Set(['6']));

    const result = await backfill(baseDeps(reader, treasury));
    expect(result.chains[0]).toMatchObject({ scanned: 1, written: 1, done: true });

    const stored = await pool.query<{ local_supply: string | null }>(
      `SELECT local_supply::text AS local_supply FROM verse_metrics
       WHERE verse_id = '6' AND chain_id = $1`,
      [CHAIN_A],
    );
    expect(stored.rows[0]?.local_supply).toBe((10n * E18).toString());
  });

  it('reads totalSupply for a genesis row too: the supply is not a post-lock-only input', async () => {
    // stage defaults to genesis: the memecoin exists from registration, so the row
    // carries its (possibly 0) supply from the start and feeds the verse-level sum.
    const rows = [verseRow(CHAIN_A, 13n, 1_000_000n)];
    const reader = new FakeReader(rows, 10);
    const treasury = createFakeTreasury(new Set(['13']));

    await backfill(baseDeps(reader, treasury));
    const stored = await pool.query<{ local_supply: string | null }>(
      `SELECT local_supply::text AS local_supply FROM verse_metrics
       WHERE verse_id = '13' AND chain_id = $1`,
      [CHAIN_A],
    );
    expect(stored.rows[0]?.local_supply).toBe((10n * E18).toString());
  });

  it('marks omni incomplete when the one-off decimals() sample is not 18', async () => {
    // The cross-chain leg sum assumes 18 decimals; a 6-decimal
    // uAsset must not let an already-stored complete aggregate survive backfill.
    decimalsByAddress.set(UUSD.toLowerCase(), 6);
    const rows = [verseRow(CHAIN_A, 8n, 1_000_000n)];
    const reader = new FakeReader(rows, 10);
    const treasury = createFakeTreasury(new Set(['8']));
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage, updated_at)
       VALUES ('8', $1, 'genesis', now() - interval '1 day')`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO verse_totals (
         verse_id, raise_asset, flash_genesis, landed_chain_ids, omni_complete, updated_at)
       VALUES ('8', 'UUSD', false, ARRAY[$1::int], true, now() - interval '1 day')`,
      [CHAIN_A],
    );

    const result = await backfill(baseDeps(reader, treasury));
    expect(result.chains[0]).toMatchObject({ written: 1 });

    const stored = await pool.query<{ omni_complete: boolean }>(
      `SELECT omni_complete FROM verse_totals WHERE verse_id = '8'`,
    );
    expect(stored.rows[0]?.omni_complete).toBe(false);
  });

  it('keeps omni complete when the decimals() sample is 18', async () => {
    const rows = [verseRow(CHAIN_A, 9n, 1_000_000n)];
    const reader = new FakeReader(rows, 10);
    const treasury = createFakeTreasury(new Set(['9']));
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage, updated_at)
       VALUES ('9', $1, 'genesis', now() - interval '1 day')`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO verse_totals (
         verse_id, raise_asset, flash_genesis, landed_chain_ids, omni_complete, updated_at)
       VALUES ('9', 'UUSD', false, ARRAY[$1::int], true, now() - interval '1 day')`,
      [CHAIN_A],
    );

    await backfill(baseDeps(reader, treasury));

    const stored = await pool.query<{ omni_complete: boolean }>(
      `SELECT omni_complete FROM verse_totals WHERE verse_id = '9'`,
    );
    expect(stored.rows[0]?.omni_complete).toBe(true);
  });
});

// Argument parsing needs no database, so it stays outside the database-gated suite.
describe('backfill CLI arguments', () => {
  it('parses the CLI flags', () => {
    expect(parseBackfillArgs(['--chain=84532', '--limit=5000', '--rate=250'])).toEqual({
      chain: 84532,
      limit: 5000,
      rate: 250,
    });
    expect(parseBackfillArgs([])).toEqual({});
    expect(() => parseBackfillArgs(['--chain=abc'])).toThrow(/--chain/);
    expect(() => parseBackfillArgs(['--limit=0'])).toThrow(/--limit/);
    expect(() => parseBackfillArgs(['--rate=-1'])).toThrow(/--rate/);
    expect(() => parseBackfillArgs(['--nope=1'])).toThrow(/unknown argument/);
    // A limit below one Graph page can never advance the resumable cursor.
    expect(() => parseBackfillArgs(['--limit=999'])).toThrow(/at least 1000/);
    expect(parseBackfillArgs(['--limit=1000'])).toEqual({ limit: 1000 });
  });
});
