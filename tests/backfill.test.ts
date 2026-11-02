// Backfill contract (spec §8.1 backfill row, §8.3 version guard, §15 treasury
// cost): a resumable historical load that
//   1. resumes from the shared sync_state checkpoint instead of restarting,
//   2. never duplicates a row (PK upsert) and never lets an OLD snapshot
//      overwrite a row a live lane wrote later (updated_at version guard),
//   3. backfills treasury balances too — otherwise "sort by treasury" cannot
//      work on historical data,
//   4. flips sync_state.backfill_done only when the chain's walk finishes.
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
import { createWatermarkStore } from '../src/ingest/watermark.ts';
import type { StructureLanePorts } from '../src/lanes/structure.ts';
import type { TreasuryBalanceReader, TreasuryGovernorReader } from '../src/lanes/treasury.ts';

const CHAIN_A = 421614;
const CHAIN_B = 84532;
const UUSD = '0x2f5aEebaD7A7273d48fC1418bFDf61a3B0966D44';
const GOVERNOR = '0x00000000000000000000000000000000000000e0' as Address;
const E18 = 10n ** 18n;
const silentLogger = pino({ enabled: false });
const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

const config = loadConfig({
  DATABASE_URL: databaseUrl,
  RECOMPUTE_TOKEN: 'backfill-test-token',
  SUBGRAPH_URL_421614: 'http://127.0.0.1:1/graphql',
  SUBGRAPH_URL_84532: 'http://127.0.0.1:1/graphql',
  SUBGRAPH_URL_11155111: 'http://127.0.0.1:1/graphql',
});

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

/** Faithful (lastActivityAt asc, id asc) keyset paging, one fake page size. */
class FakeReader implements GraphReader {
  readonly rows: VerseRow[];
  readonly pageSize: number;

  constructor(rows: VerseRow[], pageSize: number) {
    this.rows = rows;
    this.pageSize = pageSize;
  }

  async *fetchChangedVerses(
    chainId: number,
    since: bigint,
    afterId: string,
  ): AsyncGenerator<VersePage, void, unknown> {
    const matching = this.rows
      .filter(
        (row) => row.chainId === chainId && row.lastActivityAt >= since && row.id > afterId,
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
    for (let offset = 0; offset < matching.length; offset += this.pageSize) {
      yield { verses: matching.slice(offset, offset + this.pageSize), headBlock: 900n };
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
  balances: TreasuryBalanceReader;
  governors: TreasuryGovernorReader;
  prices: () => Record<number, never>;
};

function createFakeTreasury(governed: ReadonlySet<string>): FakeTreasury {
  const treasury: FakeTreasury = {
    multicalls: 0,
    governorLookups: 0,
    balances: {
      async readBalances(_chainId, _holder, tokens) {
        treasury.multicalls += 1;
        const out = new Map<string, bigint | null>();
        for (const token of tokens) {
          out.set(token.address.toLowerCase(), token.symbol === 'UUSD' ? 5n * E18 : 0n);
        }
        return out;
      },
    },
    governors: {
      async resolveGovernor(_chainId, verseId) {
        treasury.governorLookups += 1;
        return governed.has(verseId.toString()) ? GOVERNOR : null;
      },
    },
    prices: () => ({}),
  };
  return treasury;
}

const ports: StructureLanePorts = {
  async readThresholds() {
    // The threshold is the UUSD raise asset's minTotalFund: 2 UUSD.
    return new Map([[UUSD.toLowerCase(), 2n * E18]]);
  },
  async readTotalSupplies(_chainId, verseIds) {
    const out = new Map<string, bigint | null>();
    for (const verseId of verseIds) out.set(verseId.toString(), 10n * E18);
    return out;
  },
};

describe('backfill', () => {
  let pool: Pool;

  beforeAll(async () => {
    if (!databaseUrl) return;
    pool = new Pool({ connectionString: databaseUrl });
    await runner({
      databaseUrl,
      dir: fileURLToPath(new URL('../migrations', import.meta.url)),
      direction: 'up',
      migrationsTable: 'pgmigrations',
      log: () => {},
    });
  });

  beforeEach(async () => {
    if (!databaseUrl) return;
    await pool.query('TRUNCATE verse_metrics, sync_state, threshold_state, dirty, service_heartbeat');
  });

  afterAll(async () => {
    if (!databaseUrl) return;
    await pool.end();
  });

  function baseDeps(reader: GraphReader, treasury: FakeTreasury): BackfillDeps {
    return {
      pool,
      config,
      chain: CHAIN_A,
      structure: {
        reader,
        watermark: createWatermarkStore(pool),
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

  it('resumes from the checkpoint without duplicating rows and backfills treasury balances', async () => {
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
    expect(first.chains[0]).toMatchObject({
      chainId: CHAIN_A,
      scanned: 4,
      written: 4,
      skipped: 0,
      treasurySynced: 4,
      treasuryFailed: 0,
      done: false,
    });

    const partial = await pool.query<{ chain: string; rows: string }>(
      `SELECT count(*)::text AS rows, count(DISTINCT chain_id)::text AS chain FROM verse_metrics`,
    );
    expect(partial.rows[0]).toEqual({ rows: '4', chain: '1' });
    const state = await pool.query<{ backfill_done: boolean; last_activity_ts: string }>(
      'SELECT backfill_done, last_activity_ts::text AS last_activity_ts FROM sync_state WHERE chain_id = $1',
      [CHAIN_A],
    );
    expect(state.rows[0]).toEqual({
      backfill_done: false,
      last_activity_ts: (1_000_000n + 4_000n).toString(),
    });

    // Structural columns and the treasury snapshot both landed.
    const stored = await pool.query<{
      progress: string;
      size: string;
      treasury_assets: Record<string, string>;
      treasury_usd: string;
    }>(
      `SELECT progress_sort::text AS progress, size_uasset::text AS size,
              treasury_assets, treasury_usd::text AS treasury_usd
       FROM verse_metrics WHERE chain_id = $1 ORDER BY verse_id LIMIT 1`,
      [CHAIN_A],
    );
    expect(stored.rows[0]?.progress).toBe('50.000000'); // 1 / 2 UUSD
    expect(stored.rows[0]?.size).toBe(E18.toString());
    expect(stored.rows[0]?.treasury_assets).toEqual({ UUSD: (5n * E18).toString() });
    expect(stored.rows[0]?.treasury_usd).toBe('5.000000');
    expect(treasury.multicalls).toBe(4);

    // The price lane is nudged for historical rows so market caps land later.
    const dirty = await pool.query<{ rows: string }>(
      `SELECT count(*)::text AS rows FROM dirty WHERE lane = 'price' AND chain_id = $1`,
      [CHAIN_A],
    );
    expect(dirty.rows[0]?.rows).toBe('4');

    // Second run: resumes from the checkpoint (600s lookback re-reads the last
    // processed row only), finishes the chain, and sets backfill_done.
    const second = await backfill(baseDeps(reader, treasury));
    expect(second.chains[0]).toMatchObject({
      chainId: CHAIN_A,
      scanned: 7, // verses 4..10
      written: 7,
      skipped: 0,
      treasurySynced: 7,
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

  it('never overwrites a row that a live lane wrote after the backfill snapshot', async () => {
    const rows = [verseRow(CHAIN_A, 1n, 1_000_000n)];
    const reader = new FakeReader(rows, 3);
    const treasury = createFakeTreasury(new Set(['1']));

    await pool.query(
      `INSERT INTO verse_metrics
         (verse_id, chain_id, stage, raise_asset, flash_genesis, landed_chain_ids,
          genesis_raised, size_uasset, updated_at)
       VALUES ($1::numeric, $2, 'genesis', 'uusd', false, ARRAY[$2::int],
               999000000000000000000, 999000000000000000000, now() + interval '1 hour')`,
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
      `SELECT genesis_raised::text AS genesis, size_uasset::text AS size
       FROM verse_metrics WHERE verse_id = '1' AND chain_id = $1`,
      [CHAIN_A],
    );
    // The live row's metrics survived; only the live-read treasury landed.
    expect(stored.rows[0]).toEqual({
      genesis: '999000000000000000000',
      size: '999000000000000000000',
    });
    const treasuryRow = await pool.query<{ treasury_assets: Record<string, string> }>(
      `SELECT treasury_assets FROM verse_metrics WHERE verse_id = '1' AND chain_id = $1`,
      [CHAIN_A],
    );
    expect(treasuryRow.rows[0]?.treasury_assets).toEqual({ UUSD: (5n * E18).toString() });
  });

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
  });
});
