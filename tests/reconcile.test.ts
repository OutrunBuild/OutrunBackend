// Reconcile lane contract: real Postgres rows behind fake Graph/RPC/governor
// ports. The lane is the daily safety net: it verifies a rotating PK window of
// stored rows, checks for Graph rows the DB never received, re-reads every
// sealed row's on-chain totalSupply, and reports the diff. Structural
// mismatches are never written here — they become dirty(structure) rows so the
// structure lane stays the only writer of those columns.
//
// Rotation uses a persisted cursor rather than an updated_at sort: updated_at
// is a fleet-wide marker (treasury/price touch it), so sorting on it would
// re-select the same oldest rows forever. The persisted cursor advances every
// round and wraps, which the rotation test pins down on a small table.
import { createServer, type Server } from 'node:http';
import { Writable } from 'node:stream';
import { fileURLToPath } from 'node:url';

import { pino, type Logger } from 'pino';
import { Pool } from 'pg';
import { runner } from 'node-pg-migrate';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import type { Address } from 'viem';

import { loadConfig } from '../src/config.ts';
import { health, renderHealthReport } from '../src/health.ts';
import { createDirtyStore, type DirtyRef } from '../src/ingest/dirty.ts';
import type { GraphReader, VersePage, VerseRow } from '../src/ingest/graph.ts';
import type { HourBucket } from '../src/ingest/hour-buckets.ts';
import { beatHeartbeat, createWatermarkStore } from '../src/ingest/watermark.ts';
import type { PriceGraphReader } from '../src/lanes/price.ts';
import type { StructureLanePorts } from '../src/lanes/structure.ts';
import type { TreasuryGovernorReader } from '../src/lanes/treasury.ts';
import {
  DEFAULT_RECONCILE_COVERAGE_DAYS,
  DEFAULT_RECONCILE_SAMPLE_SIZE,
  RECONCILE_LANE_ID,
  RECONCILE_LANE_MS,
  RECONCILE_SAMPLE_HOLD_ROUNDS,
  RECONCILE_STALE_MS,
  RECONCILE_START_ID,
  ROTATION_SQL,
  SUPPLY_PAGE_SQL,
  reconcileSampleSize,
  runReconcile,
  type ReconcileDeps,
  type ReconcileResult,
} from '../src/lanes/reconcile.ts';
import { startWorker } from '../src/worker.ts';
import { readFileSync } from 'node:fs';

const CHAIN_A = 421614;
const CHAIN_B = 84532;
const CHAIN_C = 11155111;
// Follow config/chains.json (loadConfig reads the same file) so fixtures never drift from it.
const UUSD = (
  JSON.parse(readFileSync(new URL('../config/chains.json', import.meta.url), 'utf8')) as {
    chains: Record<string, { treasuryWhitelist: { symbol: string; address: string }[] }>;
  }
).chains[String(CHAIN_A)].treasuryWhitelist.find((t) => t.symbol === 'UUSD')!.address;
const GOVERNOR = '0x00000000000000000000000000000000000000e0' as Address;
const E18 = 10n ** 18n;
const DAY_MS = 24 * 60 * 60_000;
const silentLogger = pino({ enabled: false });
const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

// ---------------------------------------------------------------------------
// Fake Graph: the reconcile lane reads the change walk (missing rows) and
// batch-id lookups (rotation window comparison).
// ---------------------------------------------------------------------------

type RecordedBatch = { chainId: number; verseIds: string[] };

type FakeReader = {
  reader: GraphReader;
  batches: RecordedBatch[];
  /** Chains whose change walk was requested (one entry per page). */
  walks: number[];
};

function createFakeReader(
  rowsByChain: Map<number, VerseRow[]>,
  failChains: ReadonlySet<number> = new Set(),
): FakeReader {
  const batches: RecordedBatch[] = [];
  const walks: number[] = [];
  const reader: GraphReader = {
    async *fetchChangedVerses(
      chainId: number,
      since: bigint,
      afterId: string,
    ): AsyncGenerator<VersePage, void, unknown> {
      walks.push(chainId);
      if (failChains.has(chainId)) throw new Error(`graph walk failed for ${chainId}`);
      const rows = (rowsByChain.get(chainId) ?? []).filter(
        (row) => row.lastActivityAt >= since && row.id > afterId,
      );
      if (rows.length > 0) yield { verses: rows, headBlock: 1n };
    },
    async fetchVersesByIds(chainId: number, verseIds: readonly bigint[]): Promise<VersePage> {
      if (failChains.has(chainId)) throw new Error(`graph batch failed for ${chainId}`);
      batches.push({ chainId, verseIds: verseIds.map((id) => id.toString()) });
      const wanted = new Set(verseIds.map((id) => id.toString()));
      const rows = (rowsByChain.get(chainId) ?? []).filter((row) =>
        wanted.has(row.verseId.toString()),
      );
      return { verses: rows, headBlock: 1n };
    },
  };
  return { reader, batches, walks };
}

// ---------------------------------------------------------------------------
// Fake RPC ports + governor reader
// ---------------------------------------------------------------------------

type SupplyCall = { chainId: number; verseIds: string[] };

type FakePorts = {
  /** chainId -> uAsset (lowercase) -> threshold. */
  thresholds: Map<number, Map<string, bigint | null>>;
  /** chainId -> verseId (string) -> totalSupply | null. */
  supplies: Map<number, Map<string, bigint | null>>;
  supplyCalls: SupplyCall[];
  /** Chains whose threshold read throws (partial-round tests). */
  failThresholds: Set<number>;
  ports: StructureLanePorts;
};

function createFakePorts(): FakePorts {
  const fake: FakePorts = {
    thresholds: new Map(),
    supplies: new Map(),
    supplyCalls: [],
    failThresholds: new Set(),
    ports: {
      async readThresholds(chainId) {
        if (fake.failThresholds.has(chainId)) {
          throw new Error(`threshold read failed for ${chainId}`);
        }
        return new Map(fake.thresholds.get(chainId) ?? []);
      },
      async readTotalSupplies(chainId, verseIds) {
        fake.supplyCalls.push({ chainId, verseIds: verseIds.map((id) => id.toString()) });
        const out = new Map<string, bigint | null>();
        for (const verseId of verseIds) {
          const value = fake.supplies.get(chainId)?.get(verseId.toString());
          if (value !== undefined) out.set(verseId.toString(), value);
        }
        return out;
      },
      async readUAssetDecimals() {
        return new Map<string, number | null>();
      },
    },
  };
  return fake;
}

function setSupply(ports: FakePorts, chainId: number, verseId: bigint, value: bigint): void {
  const byChain = ports.supplies.get(chainId) ?? new Map<string, bigint | null>();
  byChain.set(verseId.toString(), value);
  ports.supplies.set(chainId, byChain);
}

function createFakeGovernors(
  grants: Map<string, Address>,
  failChains: ReadonlySet<number> = new Set(),
): {
  governors: TreasuryGovernorReader;
  calls: string[];
  batches: { chainId: number; verseIds: string[] }[];
} {
  const calls: string[] = [];
  const batches: { chainId: number; verseIds: string[] }[] = [];
  const lookup = (chainId: number, verseId: bigint): Address | null => {
    const key = `${chainId}:${verseId.toString()}`;
    calls.push(key);
    return grants.get(key) ?? null;
  };
  return {
    calls,
    batches,
    governors: {
      async resolveGovernor(chainId, verseId) {
        return lookup(chainId, verseId);
      },
      async resolveGovernors(chainId, verseIds) {
        batches.push({ chainId, verseIds: verseIds.map((id) => id.toString()) });
        if (failChains.has(chainId)) {
          return {
            resolved: new Map(verseIds.map((id) => [id.toString(), null])),
            failed: 1,
            failure: 'synthetic governor page failure',
          };
        }
        const out = new Map<string, Address | null>();
        for (const verseId of verseIds) {
          out.set(verseId.toString(), lookup(chainId, verseId));
        }
        return { resolved: out, failed: 0 };
      },
    },
  };
}

/**
 * Wraps the real pool but rejects verse_metrics INSERTs, so the missing-row
 * path can exercise "enqueue succeeded, insert failed". Everything else
 * (dirty, heartbeat, reads) passes through.
 */
function poolRejectingMetricInserts(real: Pool): Pool {
  return new Proxy(real, {
    get(target, property, receiver) {
      if (property === 'query') {
        return (text: string, params?: unknown[]) => {
          if (text.includes('INSERT INTO verse_metrics')) {
            return Promise.reject(new Error('synthetic verse_metrics insert failure'));
          }
          return target.query(text, params as unknown[]);
        };
      }
      return Reflect.get(target, property, receiver) as unknown;
    },
  });
}

// ---------------------------------------------------------------------------
// Minimal readiness indexer for the worker-status test
// ---------------------------------------------------------------------------

class FakeIndexer {
  readonly url: string;

  private readonly server: Server;

  private constructor(server: Server, url: string) {
    this.server = server;
    this.url = url;
  }

  static async start(): Promise<FakeIndexer> {
    const server: Server = createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on('data', (chunk: Buffer) => chunks.push(chunk));
      req.on('end', () => {
        const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as { query: string };
        res.setHeader('content-type', 'application/json');
        if (body.query.includes('IndexerReadiness')) {
          res.end(JSON.stringify({ data: { verses: [{ lastActivityAt: '1700000000' }] } }));
          return;
        }
        res.end(JSON.stringify({ data: {} }));
      });
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const address = server.address();
    if (address === null || typeof address === 'string') {
      throw new Error('fake indexer did not return an ephemeral port');
    }
    return new FakeIndexer(server, `http://127.0.0.1:${address.port}/graphql`);
  }

  async close(): Promise<void> {
    await new Promise<void>((resolve, reject) =>
      this.server.close((error) => (error === undefined ? resolve() : reject(error))),
    );
  }
}

async function waitFor(predicate: () => boolean, timeoutMs = 2_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error('condition not reached before the deadline');
}

// ---------------------------------------------------------------------------
// Query-plan helpers: pin the access path of the two daily scans
// ---------------------------------------------------------------------------

type ExplainNode = {
  'Node Type': string;
  'Index Name'?: string;
  Plans?: ExplainNode[];
};

function flattenPlan(node: ExplainNode): ExplainNode[] {
  return [node, ...(node.Plans ?? []).flatMap((child) => flattenPlan(child))];
}

/** EXPLAIN (FORMAT JSON) with seq scans disabled, so the index shape is visible. */
async function explainPlan(
  pool: Pool,
  sql: string,
  params: readonly unknown[],
): Promise<ExplainNode> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query('SET LOCAL enable_seqscan = off');
    const { rows } = await client.query<{ 'QUERY PLAN': unknown }>(
      `EXPLAIN (FORMAT JSON) ${sql}`,
      params as unknown[],
    );
    const raw = rows[0]?.['QUERY PLAN'];
    const parsed: unknown = typeof raw === 'string' ? JSON.parse(raw) : raw;
    if (!Array.isArray(parsed) || parsed.length === 0) {
      throw new Error('EXPLAIN returned an unexpected payload');
    }
    const first = parsed[0] as { Plan?: unknown };
    if (typeof first.Plan !== 'object' || first.Plan === null) {
      throw new Error('EXPLAIN payload has no Plan');
    }
    return first.Plan as ExplainNode;
  } finally {
    // Always close the read-only transaction, including on a failed EXPLAIN.
    await client.query('ROLLBACK').catch(() => {});
    client.release();
  }
}

// ---------------------------------------------------------------------------
// Verse fixtures + DB helpers
// ---------------------------------------------------------------------------

type VerseSpec = {
  chainId: number;
  verseId: bigint;
  ts?: bigint;
  uAsset?: string;
  stage?: string;
  flash?: boolean;
  normal?: bigint;
  leverage?: bigint;
  /** Leveraged principal; defaults to ten times the interest (a 10% rate). */
  debt?: bigint;
  preorder?: bigint;
  holders?: number;
  end?: bigint;
  unlock?: bigint;
  registeredAt?: bigint;
  landed?: number[];
};

function verse(spec: VerseSpec): VerseRow {
  const ts = spec.ts ?? 1_700_000_000n;
  return {
    id: `${spec.chainId}-${spec.verseId.toString()}`,
    chainId: spec.chainId,
    verseId: spec.verseId,
    uAsset: spec.uAsset ?? UUSD,
    stage: spec.stage ?? 'genesis',
    flashGenesis: spec.flash ?? false,
    genesisRaised: spec.normal ?? 0n,
    leverageInterest: spec.leverage ?? 0n,
    leveragedDebt: spec.debt ?? (spec.leverage ?? 0n) * 10n,
    preorderRaised: spec.preorder ?? 0n,
    participantCount: spec.holders ?? 0,
    endTime: spec.end ?? ts + 100_000n,
    unlockTime: spec.unlock ?? ts + 200_000n,
    registeredAtTimestamp: spec.registeredAt ?? ts - 1_000n,
    omnichainIds: (spec.landed ?? [spec.chainId]).map((chainId) => BigInt(chainId)),
    lastActivityAt: ts,
  };
}

type InsertOverrides = {
  stage?: string;
  raiseAsset?: string;
  flashGenesis?: boolean;
  landed?: number[];
  createdAt?: number;
  normal?: bigint;
  leverage?: bigint;
  /** Stored leverage_debt; defaults to ten times the leverage, null = unknown. */
  debt?: bigint | null;
  preorder?: bigint;
  holders?: number;
  /** Stored local_supply; defaults to 0 (what the lane writes for a chain with nothing minted),
   *  null = a row whose supply read never landed. */
  localSupply?: bigint | null;
  size?: bigint;
  progress?: string | null;
  endsAt?: number;
  unlocksAt?: number;
  treasuryAssets?: Record<string, string>;
  treasuryUsd?: string | null;
};

async function insertRow(
  pool: Pool,
  chainId: number,
  verseId: bigint,
  overrides: InsertOverrides = {},
): Promise<void> {
  await pool.query(
    `INSERT INTO verse_metrics (
       verse_id, chain_id, stage, created_at,
       genesis_raised, leverage_interest, leverage_debt, preorder_raised, local_holders, local_supply,
       progress_sort, ends_at, unlocks_at
     ) VALUES (
       $1::numeric, $2, $3, to_timestamp($4::double precision),
       $5::numeric, $6::numeric, $13::numeric, $7::numeric, $8, $9::numeric,
       $10::numeric, to_timestamp($11::double precision), to_timestamp($12::double precision)
     )`,
    [
      verseId.toString(),
      chainId,
      overrides.stage ?? 'genesis',
      (overrides.createdAt ?? 1_699_999_000).toString(),
      (overrides.normal ?? 0n).toString(),
      (overrides.leverage ?? 0n).toString(),
      (overrides.preorder ?? 0n).toString(),
      overrides.holders ?? 0,
      overrides.localSupply === null ? null : (overrides.localSupply ?? 0n).toString(),
      overrides.progress ?? null,
      (overrides.endsAt ?? 1_700_100_000).toString(),
      (overrides.unlocksAt ?? 1_700_200_000).toString(),
      overrides.debt === null
        ? null
        : (overrides.debt ?? (overrides.leverage ?? 0n) * 10n).toString(),
    ],
  );
  const defaultSize = (overrides.normal ?? 0n) + (overrides.leverage ?? 0n);
  await pool.query(
    `INSERT INTO verse_totals (
       verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset,
       treasury_assets, treasury_usd
     ) VALUES ($1::numeric, $2, $3, $4::int[], $5::numeric, $6::jsonb, $7::numeric)
     ON CONFLICT (verse_id) DO UPDATE SET
       raise_asset = EXCLUDED.raise_asset,
       flash_genesis = EXCLUDED.flash_genesis,
       landed_chain_ids = (
         SELECT ARRAY(SELECT DISTINCT u FROM unnest(verse_totals.landed_chain_ids || EXCLUDED.landed_chain_ids) AS u ORDER BY u)
       ),
       size_uasset = EXCLUDED.size_uasset,
       treasury_assets = CASE
         WHEN EXCLUDED.treasury_assets = '{}'::jsonb THEN verse_totals.treasury_assets
         ELSE EXCLUDED.treasury_assets
       END,
       treasury_usd = COALESCE(EXCLUDED.treasury_usd, verse_totals.treasury_usd)`,
    [
      verseId.toString(),
      overrides.raiseAsset ?? 'UUSD',
      overrides.flashGenesis ?? false,
      overrides.landed ?? [chainId],
      (overrides.size ?? defaultSize).toString(),
      JSON.stringify(overrides.treasuryAssets ?? {}),
      overrides.treasuryUsd ?? null,
    ],
  );
}

/** Seed the row exactly as the structure lane would have written it. */
async function insertFromVerse(
  pool: Pool,
  graphRow: VerseRow,
  overrides: InsertOverrides = {},
): Promise<void> {
  await insertRow(pool, graphRow.chainId, graphRow.verseId, {
    stage: graphRow.stage,
    raiseAsset: 'UUSD',
    flashGenesis: graphRow.flashGenesis,
    landed: graphRow.omnichainIds.map((chainId) => Number(chainId)),
    createdAt: Number(graphRow.registeredAtTimestamp),
    normal: graphRow.genesisRaised,
    leverage: graphRow.leverageInterest,
    debt: graphRow.leveragedDebt,
    preorder: graphRow.preorderRaised,
    holders: graphRow.participantCount,
    size: graphRow.genesisRaised + graphRow.leverageInterest,
    endsAt: Number(graphRow.endTime),
    unlocksAt: Number(graphRow.unlockTime),
    ...overrides,
  });
}

async function markUpdated(
  pool: Pool,
  chainId: number,
  verseId: bigint,
  agoMs: number,
): Promise<void> {
  await pool.query(
    `UPDATE verse_metrics
     SET updated_at = now() - ($3::bigint * interval '1 millisecond')
     WHERE chain_id = $1 AND verse_id = $2::numeric`,
    [chainId, verseId.toString(), agoMs.toString()],
  );
}

type StoredRow = {
  stage: string;
  size_uasset: string;
  local_supply: string | null;
  local_holders: number | null;
  genesis_raised: string;
  leverage_interest: string;
  leverage_debt: string | null;
  treasury_assets: unknown;
  treasury_usd: string | null;
};

async function storedRow(
  pool: Pool,
  chainId: number,
  verseId: bigint,
): Promise<StoredRow | undefined> {
  const { rows } = await pool.query<StoredRow>(
    `SELECT m.stage, t.size_uasset::text AS size_uasset,
            m.local_supply::text AS local_supply,
            m.local_holders, m.genesis_raised::text AS genesis_raised,
            m.leverage_interest::text AS leverage_interest, m.leverage_debt::text AS leverage_debt,
            t.treasury_assets, t.treasury_usd::text AS treasury_usd
     FROM verse_metrics m
     LEFT JOIN verse_totals t ON t.verse_id = m.verse_id
     WHERE m.chain_id = $1 AND m.verse_id = $2::numeric`,
    [chainId, verseId.toString()],
  );
  return rows[0];
}

type DirtyRow = { chain_id: number; verse_id: string; lane: string };

async function dirtyRows(pool: Pool): Promise<DirtyRow[]> {
  const { rows } = await pool.query<DirtyRow>(
    'SELECT chain_id, verse_id::text AS verse_id, lane FROM dirty ORDER BY lane, chain_id, verse_id',
  );
  return rows;
}

type ReconcileNote = {
  fixed: number;
  mismatched: number;
  missing: number;
  dormantCandidates: number;
  supplyUpdated: number;
  treasuryQueued: number;
  omniQueued: number;
  landedDivergent: number | null;
  sampled: number;
  coverageDays: number | null;
  errors: number;
  partial: boolean;
  partialChains: number[];
  chains: Array<{
    chainId: number;
    missing: number;
    sampled: number;
    graphMissing: number;
    rows: number | null;
    coverageDays: number | null;
    dormantCandidates: number;
    mismatched: number;
    supplyUpdated: number;
    treasuryQueued: number;
    omniQueued: number;
    errors: number;
    partial: boolean;
    nextSampleVerseId: string;
    nextSampleHoldRounds: number;
    nextOmniVerseId: string;
  }>;
  mismatches: Array<{ chainId: number; verseId: string; fields: string[]; dormant: boolean }>;
  cursors: Record<string, { sampleVerseId: string; omniVerseId: string; sampleHoldRounds: number }>;
};

async function reconcileNote(pool: Pool): Promise<ReconcileNote | undefined> {
  const { rows } = await pool.query<{ note: string | null }>(
    'SELECT note FROM service_heartbeat WHERE id = $1',
    [RECONCILE_LANE_ID],
  );
  const note = rows[0]?.note;
  if (note === undefined || note === null) return undefined;
  return JSON.parse(note) as ReconcileNote;
}

// ---------------------------------------------------------------------------
// World
// ---------------------------------------------------------------------------

type WorldOptions = {
  governors?: Map<string, Address>;
  /** Omit to keep the lane's 24h self-gate; 0 disables it for multi-run tests. */
  runIntervalMs?: number;
  sampleSize?: number;
  omniLimit?: number;
  /** RECONCILE_COVERAGE_DAYS; defaults to the lane's 30. */
  coverageDays?: number;
  /** Wraps the lane's dirty store (e.g. to count batch enqueues). */
  wrapDirty?: (dirty: ReconcileDeps['dirty']) => ReconcileDeps['dirty'];
  failChains?: ReadonlySet<number>;
  /** Chains whose governor batch reports a failed page (partial result path). */
  failGovernorChains?: ReadonlySet<number>;
  /** Capture lane error logs (defaults to the silent logger). */
  logger?: Logger;
  /** Wraps the lane's pool (the assertion pool stays the real one). */
  wrapLanePool?: (pool: Pool) => Pool;
  /** WRITE_RATE for the lane's shared write pacer (default: the config default). */
  writeRate?: number;
  /** Read pacer rate; 1_000_000 effectively disables read pacing. */
  readRate?: number;
  /** Hour buckets returned by the daily 25h repair read. */
  hourBuckets?: HourBucket[];
};

type World = {
  pool: Pool;
  ports: FakePorts;
  governorCalls: string[];
  governorBatches: { chainId: number; verseIds: string[] }[];
  fake: FakeReader;
  run: () => Promise<ReconcileResult>;
};

async function setupWorld(graphRows: VerseRow[], options: WorldOptions = {}): Promise<World> {
  const pool = new Pool({ connectionString: databaseUrl });
  const rowsByChain = new Map<number, VerseRow[]>();
  for (const row of graphRows) {
    const list = rowsByChain.get(row.chainId) ?? [];
    list.push(row);
    rowsByChain.set(row.chainId, list);
  }
  const fake = createFakeReader(rowsByChain, options.failChains ?? new Set());
  const ports = createFakePorts();
  const { governors, calls, batches } = createFakeGovernors(
    options.governors ?? new Map(),
    options.failGovernorChains ?? new Set(),
  );
  const config = loadConfig({
    DATABASE_URL: databaseUrl,
    RECOMPUTE_TOKEN: 'test-token',
    SUBGRAPH_URL_421614: 'http://127.0.0.1:1/graphql',
    SUBGRAPH_URL_84532: 'http://127.0.0.1:2/graphql',
    SUBGRAPH_URL_11155111: 'http://127.0.0.1:3/graphql',
    ...(options.writeRate === undefined ? {} : { WRITE_RATE: String(options.writeRate) }),
    ...(options.coverageDays === undefined
      ? {}
      : { RECONCILE_COVERAGE_DAYS: String(options.coverageDays) }),
  });
  const deps: ReconcileDeps = {
    pool: options.wrapLanePool === undefined ? pool : options.wrapLanePool(pool),
    config,
    reader: fake.reader,
    hourBuckets: {
      fetchHourBuckets: async (chainId: number, since: bigint) =>
        (options.hourBuckets ?? []).filter(
          (bucket) => bucket.chainId === chainId && bucket.hourStart >= since,
        ),
    },
    ports: ports.ports,
    dirty:
      options.wrapDirty === undefined
        ? createDirtyStore(pool)
        : options.wrapDirty(createDirtyStore(pool)),
    governors,
    logger: options.logger ?? silentLogger,
    ...(options.runIntervalMs === undefined ? {} : { runIntervalMs: options.runIntervalMs }),
    ...(options.sampleSize === undefined ? {} : { sampleSize: options.sampleSize }),
    ...(options.omniLimit === undefined ? {} : { omniLimit: options.omniLimit }),
    ...(options.readRate === undefined ? {} : { readRate: options.readRate }),
  };
  return {
    pool,
    ports,
    governorCalls: calls,
    governorBatches: batches,
    fake,
    run: () => runReconcile(deps),
  };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe.skipIf(!databaseUrl)('reconcile lane', () => {
  let pool: Pool;

  beforeAll(async () => {
    pool = new Pool({ connectionString: databaseUrl });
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
    // Same set as the worker and rollup suites: the worker started below also
    // runs the rollup lane, whose APR failure counter must not outlive a test.
    await pool.query(
      `TRUNCATE verse_metrics, verse_totals, verse_volume_hour, hour_bucket_state, sync_state, threshold_state,
                dirty, service_heartbeat, rollup_apr_state`,
    );
  });

  afterAll(async () => {
    await pool.end();
  });

  it('adds a row the Graph has but the database never received', async () => {
    const graphRow = verse({
      chainId: CHAIN_A,
      verseId: 7n,
      stage: 'genesis',
      normal: 100n * E18,
      leverage: 40n * E18,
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
    // 4 repairs × 2 payload inserts (verse_metrics + verse_totals) = 8 row versions at
    // 8 rows/s. The first slot is immediate; the remaining 7 slots hold the
    // round ≈875ms; assert 800 for timer slack. Read pacing is off so only the writes count.
    const world = await setupWorld(graphRows, { omniLimit: 0, writeRate: 8, readRate: 1_000_000 });
    try {
      const startedAt = performance.now(); // monotonic: a wall-clock step must not fake the elapsed time
      const result = await world.run();
      const elapsed = performance.now() - startedAt;
      expect(result).toMatchObject({ fixed: 4, mismatched: 0, partial: false, errors: 0 });
      expect(elapsed).toBeGreaterThanOrEqual(800);
    } finally {
      await world.pool.end();
    }
  });

  it('repairs a changed hour bucket and queues the verse for price', async () => {
    const nowSec = BigInt(Math.floor(Date.now() / 1000));
    const hourStart = (nowSec / 3600n) * 3600n - 3600n;
    const world = await setupWorld([], {
      hourBuckets: [{ verseId: 11n, chainId: CHAIN_A, hourStart, volumeUAsset: 2n * E18 }],
      readRate: 1_000_000,
      writeRate: 1_000_000,
    });
    try {
      await pool.query(
        `INSERT INTO verse_volume_hour (verse_id, chain_id, hour_start, volume_uasset)
         VALUES ('11', $1, TIMESTAMPTZ 'epoch' + $2::bigint * INTERVAL '1 second', $3::numeric)`,
        [CHAIN_A, hourStart.toString(), (1n * E18).toString()],
      );

      await world.run();

      const { rows } = await pool.query<{ volume_uasset: string }>(
        `SELECT volume_uasset::text AS volume_uasset FROM verse_volume_hour
         WHERE verse_id = '11' AND chain_id = $1`,
        [CHAIN_A],
      );
      expect(rows[0]?.volume_uasset).toBe((2n * E18).toString());
      expect(await dirtyRows(pool)).toContainEqual({
        chain_id: CHAIN_A,
        verse_id: '11',
        lane: 'price',
      });
    } finally {
      await world.pool.end();
    }
  });

  it('logs the age histogram of repaired buckets', async () => {
    const nowSec = BigInt(Math.floor(Date.now() / 1000));
    const hourStart = (nowSec / 3600n) * 3600n;
    const logs: Array<Record<string, unknown>> = [];
    const logger = pino(
      { level: 'info' },
      new Writable({
        write(chunk, _encoding, callback) {
          logs.push(JSON.parse(chunk.toString()) as Record<string, unknown>);
          callback();
        },
      }),
    );
    const world = await setupWorld([], {
      logger,
      hourBuckets: [
        { verseId: 21n, chainId: CHAIN_A, hourStart: hourStart - 3600n, volumeUAsset: 2n * E18 },
        {
          verseId: 22n,
          chainId: CHAIN_A,
          hourStart: hourStart - 8n * 3600n,
          volumeUAsset: 3n * E18,
        },
      ],
      readRate: 1_000_000,
      writeRate: 1_000_000,
    });
    try {
      await world.run();
      const repair = logs.find((entry) => entry.msg === 'reconcile hour-bucket repair');
      expect(repair).toMatchObject({
        repaired: 2,
        bucketAge: { lt2h: 1, '6to12h': 1 },
      });
    } finally {
      await world.pool.end();
    }
  });

  it('revives a parked price row when the repair changes its bucket', async () => {
    const nowSec = BigInt(Math.floor(Date.now() / 1000));
    const hourStart = (nowSec / 3600n) * 3600n - 3600n;
    const world = await setupWorld([], {
      hourBuckets: [{ verseId: 11n, chainId: CHAIN_A, hourStart, volumeUAsset: 2n * E18 }],
      readRate: 1_000_000,
      writeRate: 1_000_000,
    });
    try {
      await pool.query(
        `INSERT INTO verse_volume_hour (verse_id, chain_id, hour_start, volume_uasset)
         VALUES ('11', $1, TIMESTAMPTZ 'epoch' + $2::bigint * INTERVAL '1 second', $3::numeric)`,
        [CHAIN_A, hourStart.toString(), (1n * E18).toString()],
      );
      // A row parked at the attempt cap must be revived by the same statement
      // that writes the repaired bucket.
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         VALUES ($1, '11', 'price', 5, now() + INTERVAL '1 hour')`,
        [CHAIN_A],
      );

      await world.run();

      const { rows } = await pool.query<{ attempts: number; due: boolean }>(
        `SELECT attempts, next_attempt_at <= now() AS due
         FROM dirty WHERE chain_id = $1 AND verse_id = '11' AND lane = 'price'`,
        [CHAIN_A],
      );
      expect(rows[0]).toEqual({ attempts: 0, due: true });
    } finally {
      await world.pool.end();
    }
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

  it('rotates windows in numeric order and covers the table over N rounds', async () => {
    // Multi-digit ids: a lexicographic ORDER BY (the text output alias) would
    // pick 10/100 first; the qualified numeric order picks 2/10.
    const graphRows = [2n, 10n, 100n, 1000n].map((verseId) =>
      verse({ chainId: CHAIN_A, verseId, normal: 10n * E18 }),
    );
    const world = await setupWorld(graphRows, {
      sampleSize: 2,
      omniLimit: 0,
      runIntervalMs: 0,
    });
    try {
      for (const graphRow of graphRows) {
        await insertFromVerse(pool, graphRow, {
          treasuryAssets: { UUSD: '1' },
          treasuryUsd: '1.000000',
        });
      }

      const windows: string[][] = [];
      for (let round = 0; round < 3; round += 1) {
        world.fake.batches.length = 0;
        await world.run();
        const batch = world.fake.batches.find((entry) => entry.chainId === CHAIN_A);
        windows.push(batch?.verseIds ?? []);
      }

      // Two consecutive rounds never select the same window; the third wraps.
      expect(windows[0]).toEqual(['2', '10']);
      expect(windows[1]).toEqual(['100', '1000']);
      expect(windows[2]).toEqual(['2', '10']);
      // Coverage proof on the small table: ceil(4 / 2) = 2 rounds cover it all.
      expect(new Set([...windows[0]!, ...windows[1]!])).toEqual(
        new Set(['2', '10', '100', '1000']),
      );

      const note = await reconcileNote(pool);
      expect(note?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('11');
      // 4 rows / 2 per round = a 2-day full-table cycle.
      expect(note?.coverageDays).toBe(2);
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the 100-row floor and the target coverage on a small table', async () => {
    const world = await setupWorld([], { omniLimit: 0 });
    try {
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage)
         SELECT g, $1, 'genesis'
         FROM generate_series(1, $2) AS g`,
        [CHAIN_A, 3_000],
      );

      await world.run();

      const note = await reconcileNote(pool);
      const chain = note?.chains.find((entry) => entry.chainId === CHAIN_A);
      expect(chain?.rows).toBe(3_000);
      expect(chain?.sampled).toBe(100); // max(100, ceil(3000/30)) = 100
      expect(chain?.coverageDays).toBe(30);
      expect(note?.coverageDays).toBe(30);
    } finally {
      await world.pool.end();
    }
  });

  it('grows the sample to ceil(rows / coverageDays) on a large table', async () => {
    const world = await setupWorld([], { omniLimit: 0 });
    try {
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage)
         SELECT g, $1, 'genesis'
         FROM generate_series(1, $2) AS g`,
        [CHAIN_A, 300_000],
      );

      await world.run();

      const note = await reconcileNote(pool);
      const chain = note?.chains.find((entry) => entry.chainId === CHAIN_A);
      expect(chain?.rows).toBe(300_000);
      // max(100, ceil(300000/30)) = 10000: a full cycle in 30 rounds, not 3000.
      expect(chain?.sampled).toBe(10_000);
      expect(chain?.coverageDays).toBe(30);
    } finally {
      await world.pool.end();
    }
  }, 120_000);

  it('re-reads totalSupply daily and updates local_supply for a dormant sealed verse', async () => {
    const graphRow = verse({
      chainId: CHAIN_A,
      verseId: 10n,
      stage: 'locked',
      normal: 10n * E18,
      holders: 2,
    });
    const world = await setupWorld([graphRow], { omniLimit: 0 });
    try {
      await insertFromVerse(pool, graphRow, { localSupply: 1_000n, treasuryUsd: '0.000000' });
      await markUpdated(pool, CHAIN_A, 10n, RECONCILE_STALE_MS + DAY_MS);
      // Cross-chain transfer moved supply after the locked-time read.
      setSupply(world.ports, CHAIN_A, 10n, 900n);
      // A dead price row: a fresh supply change is new evidence and must
      // revive it, not collide with ON CONFLICT DO NOTHING.
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         VALUES ($1, 10, 'price', 5, now() + interval '1 hour')`,
        [CHAIN_A],
      );

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 1, mismatched: 0 });
      expect((await storedRow(pool, CHAIN_A, 10n))?.local_supply).toBe('900');
      // The price lane owns the market-value columns: the corrected supply must
      // nudge it, or this dormant verse keeps its stale market cap.
      expect(await dirtyRows(pool)).toContainEqual({
        chain_id: CHAIN_A,
        verse_id: '10',
        lane: 'price',
      });
      const revived = await pool.query<{ attempts: number; due: boolean }>(
        `SELECT attempts, next_attempt_at <= now() AS due
         FROM dirty WHERE chain_id = $1 AND verse_id = '10' AND lane = 'price'`,
        [CHAIN_A],
      );
      expect(revived.rows).toEqual([{ attempts: 0, due: true }]);

      const note = await reconcileNote(pool);
      expect(note?.supplyUpdated).toBe(1);
      expect(note?.fixed).toBe(1);
      expect(note?.chains.find((chain) => chain.chainId === CHAIN_A)?.supplyUpdated).toBe(1);
    } finally {
      await world.pool.end();
    }
  });

  it('rolls the supply write back when its price nudge cannot be recorded', async () => {
    const graphRow = verse({
      chainId: CHAIN_A,
      verseId: 10n,
      stage: 'locked',
      normal: 10n * E18,
      holders: 2,
    });
    const world = await setupWorld([graphRow], { omniLimit: 0 });
    try {
      await insertFromVerse(pool, graphRow, { localSupply: 1_000n, treasuryUsd: '0.000000' });
      await markUpdated(pool, CHAIN_A, 10n, RECONCILE_STALE_MS + DAY_MS);
      setSupply(world.ports, CHAIN_A, 10n, 900n);

      // One atomic statement: if the dirty insert cannot land, the supply
      // update must not commit either. A two-statement version leaves the
      // corrected supply behind with no nudge and fails this test.
      await pool.query(`
        CREATE OR REPLACE FUNCTION test_fail_price_nudge() RETURNS trigger AS $$
        BEGIN
          IF NEW.chain_id = ${CHAIN_A} AND NEW.verse_id = 10 AND NEW.lane = 'price' THEN
            RAISE EXCEPTION 'injected dirty(price) insert failure';
          END IF;
          RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
        DROP TRIGGER IF EXISTS test_fail_price_nudge ON dirty;
        CREATE TRIGGER test_fail_price_nudge BEFORE INSERT ON dirty
        FOR EACH ROW EXECUTE FUNCTION test_fail_price_nudge();
      `);
      try {
        const result = await world.run();
        expect(result).toMatchObject({ partial: true, errors: 1, fixed: 0 });
        // The supply update rolled back with the failed nudge.
        expect((await storedRow(pool, CHAIN_A, 10n))?.local_supply).toBe('1000');
        expect(await dirtyRows(pool)).toEqual([]);
      } finally {
        await pool.query(`
          DROP TRIGGER IF EXISTS test_fail_price_nudge ON dirty;
          DROP FUNCTION IF EXISTS test_fail_price_nudge();
        `);
      }
    } finally {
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

  it('skips a round whose previous heartbeat is younger than the daily interval', async () => {
    const graphRow = verse({ chainId: CHAIN_A, verseId: 15n, normal: 2n * E18 });
    // No runIntervalMs override: the lane's default 24h gate applies.
    const world = await setupWorld([graphRow], { omniLimit: 0 });
    try {
      await insertFromVerse(pool, graphRow, {
        treasuryAssets: { UUSD: '1' },
        treasuryUsd: '1.000000',
      });
      const first = await world.run();
      expect(first).toMatchObject({ fixed: 0, mismatched: 0 });
      const firstNote = await reconcileNote(pool);
      const walksAfterFirst = world.fake.walks.length;
      const batchesAfterFirst = world.fake.batches.length;
      expect(walksAfterFirst).toBeGreaterThan(0);

      const second = await world.run();
      expect(second).toMatchObject({ fixed: 0, mismatched: 0, skipped: true, partial: false });
      // A skipped round must not touch the Graph or the stored report.
      expect(world.fake.walks.length).toBe(walksAfterFirst);
      expect(world.fake.batches.length).toBe(batchesAfterFirst);
      expect(await reconcileNote(pool)).toEqual(firstNote);
      expect(RECONCILE_LANE_MS).toBe(DAY_MS);
    } finally {
      await world.pool.end();
    }
  });

  it('gates from the round start, so the next daily tick still runs', async () => {
    const graphRow = verse({ chainId: CHAIN_A, verseId: 17n, normal: 2n * E18 });
    const world = await setupWorld([graphRow], { omniLimit: 0 });
    try {
      await insertFromVerse(pool, graphRow, {
        treasuryAssets: { UUSD: '1' },
        treasuryUsd: '1.000000',
      });
      const first = await world.run();
      expect(first.skipped).not.toBe(true);

      // A round can start 24h+ ago and finish only minutes ago. The gate must
      // read the start stamp; reading the report beat instead would skip this tick.
      await pool.query(
        `UPDATE service_heartbeat SET beat_at = now() - interval '24 hours 5 minutes' WHERE id = $1`,
        [RECONCILE_START_ID],
      );
      await pool.query(
        `UPDATE service_heartbeat SET beat_at = now() - interval '5 minutes' WHERE id = $1`,
        [RECONCILE_LANE_ID],
      );

      const walksBefore = world.fake.walks.length;
      const second = await world.run();

      expect(second.skipped).not.toBe(true);
      expect(world.fake.walks.length).toBeGreaterThan(walksBefore);
    } finally {
      await world.pool.end();
    }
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

  it('marks a threshold read failure partial and does not advance the window', async () => {
    const graphRows = [1n, 2n, 3n, 4n].map((verseId) =>
      verse({ chainId: CHAIN_A, verseId, normal: 10n * E18 }),
    );
    const world = await setupWorld(graphRows, {
      sampleSize: 2,
      omniLimit: 0,
      runIntervalMs: 0,
    });
    try {
      for (const graphRow of graphRows) {
        await insertFromVerse(pool, graphRow, {
          treasuryAssets: { UUSD: '1' },
          treasuryUsd: '1.000000',
        });
      }
      const first = await world.run();
      expect(first.partial).toBe(false);
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('3');

      world.ports.failThresholds.add(CHAIN_A);
      const second = await world.run();
      expect(second.partial).toBe(true);
      expect(second.errors).toBeGreaterThan(0);
      const note = await reconcileNote(pool);
      expect(note?.partialChains).toContain(CHAIN_A);
      expect(note?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('3');
      expect(note?.chains.find((chain) => chain.chainId === CHAIN_A)?.sampled).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('holds the sample window when a governor page fails', async () => {
    const graphRows = [1n, 2n, 3n, 4n, 5n, 6n].map((verseId) =>
      verse({ chainId: CHAIN_A, verseId, stage: 'locked', normal: 10n * E18, holders: 1 }),
    );
    const failGovernorChains = new Set<number>();
    const world = await setupWorld(graphRows, {
      sampleSize: 2,
      omniLimit: 0,
      runIntervalMs: 0,
      failGovernorChains,
    });
    try {
      for (const graphRow of graphRows) {
        await insertFromVerse(pool, graphRow, { localSupply: 5n, treasuryUsd: null });
        setSupply(world.ports, CHAIN_A, graphRow.verseId, 5n);
      }

      const first = await world.run();
      expect(first.partial).toBe(false);
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('3');

      failGovernorChains.add(CHAIN_A);
      const second = await world.run();
      expect(second.partial).toBe(true);
      expect(second.errors).toBeGreaterThan(0);
      // The failed page leaves rows unexamined; the cursor must not skip them.
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('3');

      failGovernorChains.delete(CHAIN_A);
      const third = await world.run();
      expect(third.partial).toBe(false);
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('5');
    } finally {
      await world.pool.end();
    }
  });

  it('marks rows missing from the Graph partial, holds, then advances after the cap', async () => {
    const graphRows = [1n, 2n, 5n, 6n].map((verseId) =>
      verse({ chainId: CHAIN_A, verseId, stage: 'genesis', normal: 3n * E18, holders: 4 }),
    );
    const world = await setupWorld(graphRows, {
      sampleSize: 2,
      omniLimit: 0,
      runIntervalMs: 0,
    });
    try {
      for (const graphRow of graphRows) {
        await insertFromVerse(pool, graphRow, {
          treasuryAssets: { UUSD: '2' },
          treasuryUsd: '2.000000',
        });
      }
      // Stored rows 3 and 4 have no Graph counterpart: the by-id read cannot
      // verify them, so the window must be retried instead of skipped.
      await insertRow(pool, CHAIN_A, 3n);
      await insertRow(pool, CHAIN_A, 4n);

      const first = await world.run();
      expect(first).toMatchObject({ partial: false, errors: 0 });
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('3');

      // Retried up to the cap: partial every round, one aggregated error, no
      // structural enqueue, and the cursor stays on the same window.
      for (let held = 1; held < RECONCILE_SAMPLE_HOLD_ROUNDS; held += 1) {
        const round = await world.run();
        expect(round.partial).toBe(true);
        expect(round.errors).toBe(1);
        const note = await reconcileNote(pool);
        const chain = note?.chains.find((entry) => entry.chainId === CHAIN_A);
        expect(chain?.graphMissing).toBe(2);
        // sampled is the window size; graphMissing is its unverified subset.
        expect(chain?.sampled).toBe(2);
        expect(chain?.nextSampleHoldRounds).toBe(held);
        expect(note?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('3');
        expect(await dirtyRows(pool)).toEqual([]);
      }

      // The cap round reports the anomaly and moves past the window instead of
      // stalling the rotation forever.
      const capped = await world.run();
      expect(capped.partial).toBe(true);
      expect(capped.errors).toBe(1);
      const cappedNote = await reconcileNote(pool);
      const cappedChain = cappedNote?.chains.find((entry) => entry.chainId === CHAIN_A);
      expect(cappedChain?.graphMissing).toBe(2);
      expect(cappedChain?.nextSampleHoldRounds).toBe(0);
      expect(cappedNote?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('5');

      // The next window verifies cleanly and keeps the counter reset.
      const next = await world.run();
      expect(next).toMatchObject({ partial: false, errors: 0 });
      const nextNote = await reconcileNote(pool);
      expect(nextNote?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('0');
      expect(
        nextNote?.chains.find((entry) => entry.chainId === CHAIN_A)?.nextSampleHoldRounds,
      ).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('resumes the held window when the Graph returns the missing rows again', async () => {
    const graphRows = [1n, 2n, 5n, 6n].map((verseId) =>
      verse({ chainId: CHAIN_A, verseId, stage: 'genesis', normal: 3n * E18, holders: 4 }),
    );
    const world = await setupWorld(graphRows, {
      sampleSize: 2,
      omniLimit: 0,
      runIntervalMs: 0,
    });
    try {
      for (const graphRow of graphRows) {
        await insertFromVerse(pool, graphRow, {
          treasuryAssets: { UUSD: '2' },
          treasuryUsd: '2.000000',
        });
      }
      await insertRow(pool, CHAIN_A, 3n);
      await insertRow(pool, CHAIN_A, 4n);

      await world.run();
      const held = await world.run();
      expect(held.partial).toBe(true);
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('3');

      // The subgraph catches up: the same window now resolves in full.
      const underlying = world.fake.reader.fetchVersesByIds.bind(world.fake.reader);
      world.fake.reader.fetchVersesByIds = async (chainId, verseIds) => {
        const page = await underlying(chainId, verseIds);
        const wanted = new Set(verseIds.map((id) => id.toString()));
        const late = [3n, 4n]
          .filter((verseId) => wanted.has(verseId.toString()))
          .map((verseId) => verse({ chainId: CHAIN_A, verseId }));
        return { verses: [...page.verses, ...late], headBlock: page.headBlock };
      };

      const resumed = await world.run();
      expect(resumed).toMatchObject({ partial: false, errors: 0 });
      const note = await reconcileNote(pool);
      const chain = note?.chains.find((entry) => entry.chainId === CHAIN_A);
      expect(chain?.graphMissing).toBe(0);
      expect(chain?.nextSampleHoldRounds).toBe(0);
      expect(note?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('5');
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

  it('queues omni-incomplete rows whose landed siblings all exist', async () => {
    // 30: all landed sibling rows exist -> repair requested.
    // 31: landed on B but no B row -> structure would keep it incomplete; skip.
    const world = await setupWorld([], { sampleSize: 0, omniLimit: 10 });
    try {
      await insertRow(pool, CHAIN_A, 30n, {
        landed: [CHAIN_A],
        normal: 5n * E18,
        size: 5n * E18,
        treasuryAssets: { UUSD: '1' },
        treasuryUsd: '1.000000',
      });
      await insertRow(pool, CHAIN_A, 31n, {
        landed: [CHAIN_A, CHAIN_B],
        normal: 5n * E18,
        size: 5n * E18,
        treasuryAssets: { UUSD: '1' },
        treasuryUsd: '1.000000',
      });

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 0, partial: false });
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '30', lane: 'structure' },
      ]);
      const note = await reconcileNote(pool);
      expect(note?.omniQueued).toBe(1);
    } finally {
      await world.pool.end();
    }
  });

  it('scales the omni batch with the chain row count instead of the fixed floor', async () => {
    // Two pending rows on one chain, a floor of 1 and a one-day coverage
    // target: the effective batch is ceil(rows / coverageDays) = 2, not the
    // fixed floor of 1.
    const batches: DirtyRef[][] = [];
    const world = await setupWorld([], {
      sampleSize: 0,
      omniLimit: 1,
      coverageDays: 1,
      wrapDirty: (dirty) => ({
        ...dirty,
        enqueueOrReviveDirty: async (refs: readonly DirtyRef[]) => {
          batches.push([...refs]);
          await dirty.enqueueOrReviveDirty?.(refs);
        },
      }),
    });
    try {
      await insertRow(pool, CHAIN_A, 50n, {
        landed: [CHAIN_A],
        normal: 5n * E18,
        size: 5n * E18,
      });
      await insertRow(pool, CHAIN_A, 51n, {
        landed: [CHAIN_A],
        normal: 5n * E18,
        size: 5n * E18,
      });

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 0, partial: false });
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '50', lane: 'structure' },
        { chain_id: CHAIN_A, verse_id: '51', lane: 'structure' },
      ]);
      const note = await reconcileNote(pool);
      expect(note?.omniQueued).toBe(2);
      // The whole page goes through the store's batch upsert: one call, not
      // one round trip per row.
      expect(batches).toEqual([
        [
          { chainId: CHAIN_A, verseId: 50n, lane: 'structure' },
          { chainId: CHAIN_A, verseId: 51n, lane: 'structure' },
        ],
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('queues omni_supply repair whenever the stored sum differs from the readable-chain sum', async () => {
    const world = await setupWorld([], { sampleSize: 0, omniLimit: 10 });
    // Complete omni family on every fixture so the other omni_pending arms
    // stay silent and only the omni_supply arm decides.
    const complete = async (verseId: string, supply: string | null): Promise<void> => {
      await pool.query(
        `UPDATE verse_totals SET omni_raised = $2, omni_holders = $3,
                omni_supply = $4, omni_complete = true
         WHERE verse_id = $1::numeric`,
        [verseId, (1n * E18).toString(), 1, supply],
      );
    };
    try {
      // 40: sealed with a stored supply, supply sum never written -> repair.
      await insertRow(pool, CHAIN_A, 40n, {
        landed: [CHAIN_A],
        stage: 'locked',
        localSupply: 5n * E18,
        normal: 5n * E18,
        size: 5n * E18,
      });
      await complete('40', null);
      // 41: genesis row whose read answered 0 (nothing minted yet). The readable
      // sum is 0 and the stored sum agrees -> silent.
      await insertRow(pool, CHAIN_A, 41n, { landed: [CHAIN_A], stage: 'genesis' });
      await complete('41', '0');
      // 42: sealed but the supply read never landed, and no other row holds a
      // supply: the readable sum is empty like the stored null -> silent here
      // (the comparison rotation queues the row itself for the read).
      await insertRow(pool, CHAIN_A, 42n, {
        landed: [CHAIN_A],
        stage: 'locked',
        localSupply: null,
        normal: 5n * E18,
        size: 5n * E18,
      });
      await complete('42', null);
      // 43: sealed with every supply known but a stale sum -> repair.
      await insertRow(pool, CHAIN_A, 43n, {
        landed: [CHAIN_A],
        stage: 'locked',
        localSupply: 5n * E18,
        normal: 5n * E18,
        size: 5n * E18,
      });
      await complete('43', (9n * E18).toString());
      // 46: mixed stages across two chains — A locked with a supply, B still in
      // genesis with 0 — and the stored sum was never written. The arm does not
      // wait for every landed row to be past genesis: the readable sum is 5.
      await insertRow(pool, CHAIN_A, 46n, {
        landed: [CHAIN_A, CHAIN_B],
        stage: 'locked',
        localSupply: 5n * E18,
        normal: 5n * E18,
        size: 5n * E18,
      });
      await insertRow(pool, CHAIN_B, 46n, {
        landed: [CHAIN_A, CHAIN_B],
        stage: 'genesis',
        normal: 5n * E18,
        size: 5n * E18,
      });
      await complete('46', null);

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 0, partial: false });
      expect(await dirtyRows(pool)).toEqual([
        // the helper orders by chain id (84532 < 421614), then verse id
        { chain_id: CHAIN_B, verse_id: '46', lane: 'structure' },
        { chain_id: CHAIN_A, verse_id: '40', lane: 'structure' },
        { chain_id: CHAIN_A, verse_id: '43', lane: 'structure' },
        // one queue entry per chain the verse holds a row on
        { chain_id: CHAIN_A, verse_id: '46', lane: 'structure' },
      ]);
      const note = await reconcileNote(pool);
      expect(note?.omniQueued).toBe(4);
    } finally {
      await world.pool.end();
    }
  });

  it('the omni_supply arm sums across chains and stays silent on ghost landed ids', async () => {
    const world = await setupWorld([], { sampleSize: 0, omniLimit: 10 });
    const complete = async (verseId: string, supply: string | null): Promise<void> => {
      await pool.query(
        `UPDATE verse_totals SET omni_raised = $2, omni_holders = $3,
                omni_supply = $4, omni_complete = true
         WHERE verse_id = $1::numeric`,
        [verseId, (1n * E18).toString(), 1, supply],
      );
    };
    try {
      // 44: rows on A and B, both past genesis with supplies. The sum spans
      // the sibling chain's row — a stale A-only value must trip the arm.
      await insertRow(pool, CHAIN_A, 44n, {
        landed: [CHAIN_A, CHAIN_B],
        stage: 'locked',
        localSupply: 5n * E18,
        normal: 5n * E18,
        size: 5n * E18,
      });
      await insertRow(pool, CHAIN_B, 44n, {
        landed: [CHAIN_A, CHAIN_B],
        stage: 'locked',
        localSupply: 7n * E18,
        normal: 7n * E18,
        size: 7n * E18,
      });
      await complete('44', (5n * E18).toString()); // stale: Σ = 12n, stored = 5n
      // 45: the stored landed set names a chain with no row (ghost). The
      // outer guard excludes the verse from the queue entirely — the arm
      // must not enqueue it no matter how stale the sum looks.
      await insertRow(pool, CHAIN_A, 45n, {
        landed: [CHAIN_A, CHAIN_B],
        stage: 'locked',
        localSupply: 5n * E18,
        normal: 5n * E18,
        size: 5n * E18,
      });
      await complete('45', (5n * E18).toString());

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 0, partial: false });
      // The queue scans per chain, so a two-chain verse enqueues once per
      // chain it holds a row on (idempotent re-aggregation, keyed by chain).
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_B, verse_id: '44', lane: 'structure' },
        { chain_id: CHAIN_A, verse_id: '44', lane: 'structure' },
      ]);
      const note = await reconcileNote(pool);
      expect(note?.omniQueued).toBe(2);
    } finally {
      await world.pool.end();
    }
  });

  it('probes landed-set divergence against the stored-row set in both directions', async () => {
    const world = await setupWorld([], { sampleSize: 0, omniLimit: 10, runIntervalMs: 0 });
    try {
      // Verse 30 is clean. Verse 31's stored set names CHAIN_B, which holds
      // no row — the request-set shape (superset). Verse 32 holds rows on A
      // and B but its stored set only names A — the clobber shape (subset).
      await insertRow(pool, CHAIN_A, 30n, {
        landed: [CHAIN_A],
        normal: 5n * E18,
        size: 5n * E18,
        treasuryAssets: { UUSD: '1' },
        treasuryUsd: '1.000000',
      });
      await insertRow(pool, CHAIN_A, 31n, {
        landed: [CHAIN_A, CHAIN_B],
        normal: 5n * E18,
        size: 5n * E18,
        treasuryAssets: { UUSD: '1' },
        treasuryUsd: '1.000000',
      });
      await insertRow(pool, CHAIN_A, 32n, {
        landed: [CHAIN_A],
        normal: 5n * E18,
        size: 5n * E18,
        treasuryAssets: { UUSD: '1' },
        treasuryUsd: '1.000000',
      });
      await pool.query(
        `INSERT INTO verse_metrics (
           verse_id, chain_id, stage, genesis_raised, leverage_interest, local_holders)
         VALUES ('32', $1, 'genesis', 0, 0, 1)`,
        [CHAIN_B],
      );

      const result = await world.run();
      expect(result.landedDivergent).toBe(2);
      const note = await reconcileNote(pool);
      expect(note?.landedDivergent).toBe(2);

      // Healing both sets to the row-derived shape clears the probe.
      await pool.query(
        `UPDATE verse_totals SET landed_chain_ids = ARRAY[$1::int] WHERE verse_id = '31'`,
        [CHAIN_A],
      );
      await pool.query(
        `UPDATE verse_totals SET landed_chain_ids = ARRAY[$1::int, $2::int] WHERE verse_id = '32'`,
        // ascending, as every lane writer emits (array equality is ordered)
        [CHAIN_B, CHAIN_A],
      );
      expect(await world.run()).toMatchObject({ landedDivergent: 0 });
    } finally {
      await world.pool.end();
    }
  });

  it('advances the omni cursor through a short window and wraps only on an empty one', async () => {
    const world = await setupWorld([], {
      sampleSize: 0,
      omniLimit: 1,
      runIntervalMs: 0,
    });
    try {
      for (const verseId of [30n, 31n]) {
        await insertRow(pool, CHAIN_A, verseId, {
          landed: [CHAIN_A],
          normal: 5n * E18,
          size: 5n * E18,
          treasuryAssets: { UUSD: '1' },
          treasuryUsd: '1.000000',
        });
      }

      await world.run();
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.omniVerseId).toBe('31');
      await world.run();
      // A one-row window (== limit) must still advance, not wrap.
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.omniVerseId).toBe('32');
      await world.run();
      // Only an empty window wraps to the start.
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.omniVerseId).toBe('0');
    } finally {
      await world.pool.end();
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

  it('keeps the rotation and supply scans on an index with no Sort', async () => {
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       SELECT g, $1, 'locked'
       FROM generate_series(1, 5000) AS g`,
      [CHAIN_A],
    );
    await pool.query('ANALYZE verse_metrics');

    const rotation = await explainPlan(pool, ROTATION_SQL, [
      CHAIN_A,
      '2500',
      101,
      RECONCILE_STALE_MS.toString(),
    ]);
    const supply = await explainPlan(pool, SUPPLY_PAGE_SQL, [CHAIN_A, '2500', 500]);

    for (const [name, plan] of [
      ['rotation', rotation],
      ['supply', supply],
    ] as const) {
      const nodes = flattenPlan(plan);
      // The stage-scoped verse_id index is a valid (and smaller) path for the
      // supply page, whose predicate matches that index exactly.
      const allowedIndexes =
        name === 'rotation'
          ? ['verse_metrics_pkey']
          : ['verse_metrics_pkey', 'verse_metrics_stage_verse'];
      expect(
        nodes.some(
          (node) =>
            (node['Node Type'] === 'Index Scan' || node['Node Type'] === 'Index Only Scan') &&
            allowedIndexes.includes(node['Index Name'] ?? ''),
        ),
        `${name} must use ${allowedIndexes.join(' or ')}`,
      ).toBe(true);
      expect(
        nodes.some((node) => node['Node Type'] === 'Sort'),
        `${name} must not sort`,
      ).toBe(false);
    }
  });
});

// Parameter arithmetic and the pinned defaults need no database, so they stay
// outside the database-gated suite.
describe('reconcile sampling parameters', () => {
  it('scales the sample with table size instead of a constant 100', () => {
    expect(reconcileSampleSize(3_000, 100, 30)).toBe(100);
    expect(reconcileSampleSize(300_000, 100, 30)).toBe(10_000);
    // A non-positive floor still disables sampling (omni-only rounds).
    expect(reconcileSampleSize(300_000, 0, 30)).toBe(0);
  });

  it('keeps the pinned defaults', () => {
    expect(DEFAULT_RECONCILE_SAMPLE_SIZE).toBe(100);
    expect(DEFAULT_RECONCILE_COVERAGE_DAYS).toBe(30);
    expect(RECONCILE_STALE_MS).toBe(7 * DAY_MS);
  });
});
