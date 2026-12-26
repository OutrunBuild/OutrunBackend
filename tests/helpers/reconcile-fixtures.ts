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

import { pino, type Logger } from 'pino';
import { Pool } from 'pg';
import type { Address } from 'viem';

import { loadConfig } from '../../src/config.ts';
import { createDirtyStore } from '../../src/ingest/dirty.ts';
import type { GraphReader, VersePage, VerseRow } from '../../src/ingest/graph.ts';
import type { HourBucket } from '../../src/ingest/hour-buckets.ts';
import type { StructureLanePorts } from '../../src/lanes/structure.ts';
import type { TreasuryGovernorReader } from '../../src/lanes/treasury.ts';
import {
  RECONCILE_LANE_ID,
  runReconcile,
  type ReconcileDeps,
  type ReconcileResult,
} from '../../src/lanes/reconcile.ts';
import { readFileSync } from 'node:fs';

export const CHAIN_A = 421614;
export const CHAIN_B = 84532;
export const CHAIN_C = 11155111;
// Follow config/chains.json (loadConfig reads the same file) so fixtures never drift from it.
export const UUSD = (
  JSON.parse(readFileSync(new URL('../../config/chains.json', import.meta.url), 'utf8')) as {
    chains: Record<string, { treasuryWhitelist: { symbol: string; address: string }[] }>;
  }
).chains[String(CHAIN_A)].treasuryWhitelist.find((t) => t.symbol === 'UUSD')!.address;
export const GOVERNOR = '0x00000000000000000000000000000000000000e0' as Address;
export const E18 = 10n ** 18n;
export const DAY_MS = 24 * 60 * 60_000;
export const silentLogger = pino({ enabled: false });
export const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

// ---------------------------------------------------------------------------
// Fake Graph: the reconcile lane reads the change walk (missing rows) and
// batch-id lookups (rotation window comparison).
// ---------------------------------------------------------------------------

export type RecordedBatch = { chainId: number; verseIds: string[] };

export type FakeReader = {
  reader: GraphReader;
  batches: RecordedBatch[];
  /** Chains whose change walk was requested (one entry per page). */
  walks: number[];
};

export function createFakeReader(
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

export type SupplyCall = { chainId: number; verseIds: string[] };

export type FakePorts = {
  /** chainId -> uAsset (lowercase) -> threshold. */
  thresholds: Map<number, Map<string, bigint | null>>;
  /** chainId -> verseId (string) -> totalSupply | null. */
  supplies: Map<number, Map<string, bigint | null>>;
  supplyCalls: SupplyCall[];
  /** Chains whose threshold read throws (partial-round tests). */
  failThresholds: Set<number>;
  ports: StructureLanePorts;
};

export function createFakePorts(): FakePorts {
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

export function setSupply(ports: FakePorts, chainId: number, verseId: bigint, value: bigint): void {
  const byChain = ports.supplies.get(chainId) ?? new Map<string, bigint | null>();
  byChain.set(verseId.toString(), value);
  ports.supplies.set(chainId, byChain);
}

export function createFakeGovernors(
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
export function poolRejectingMetricInserts(real: Pool): Pool {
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

export class FakeIndexer {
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

export async function waitFor(predicate: () => boolean, timeoutMs = 6_000): Promise<void> {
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

export type ExplainNode = {
  'Node Type': string;
  'Index Name'?: string;
  Plans?: ExplainNode[];
};

export function flattenPlan(node: ExplainNode): ExplainNode[] {
  return [node, ...(node.Plans ?? []).flatMap((child) => flattenPlan(child))];
}

/** EXPLAIN (FORMAT JSON) with seq scans disabled, so the index shape is visible. */
export async function explainPlan(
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

export type VerseSpec = {
  chainId: number;
  verseId: bigint;
  ts?: bigint;
  uAsset?: string;
  stage?: string;
  flash?: boolean;
  normal?: bigint;
  leverage?: bigint;
  /** GenesisCredit-funded slice of leverage interest; defaults to 0. */
  credit?: bigint;
  /** Leveraged principal; defaults to ten times the interest (a 10% rate). */
  debt?: bigint;
  preorder?: bigint;
  holders?: number;
  end?: bigint;
  unlock?: bigint;
  registeredAt?: bigint;
  landed?: number[];
};

export function verse(spec: VerseSpec): VerseRow {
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
    creditInterest: spec.credit ?? 0n,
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

export type InsertOverrides = {
  stage?: string;
  raiseAsset?: string;
  flashGenesis?: boolean;
  landed?: number[];
  createdAt?: number;
  normal?: bigint;
  leverage?: bigint;
  /** Stored credit_interest; defaults to 0. */
  credit?: bigint;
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

export async function insertRow(
  pool: Pool,
  chainId: number,
  verseId: bigint,
  overrides: InsertOverrides = {},
): Promise<void> {
  await pool.query(
    `INSERT INTO verse_metrics (
       verse_id, chain_id, stage, created_at,
       genesis_raised, leverage_interest, credit_interest, leverage_debt, preorder_raised, local_holders, local_supply,
       progress_sort, ends_at, unlocks_at
     ) VALUES (
       $1::numeric, $2, $3, to_timestamp($4::double precision),
       $5::numeric, $6::numeric, $14::numeric, $13::numeric, $7::numeric, $8, $9::numeric,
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
      (overrides.credit ?? 0n).toString(),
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
export async function insertFromVerse(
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
    credit: graphRow.creditInterest,
    debt: graphRow.leveragedDebt,
    preorder: graphRow.preorderRaised,
    holders: graphRow.participantCount,
    size: graphRow.genesisRaised + graphRow.leverageInterest,
    endsAt: Number(graphRow.endTime),
    unlocksAt: Number(graphRow.unlockTime),
    ...overrides,
  });
}

export async function markUpdated(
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

export type StoredRow = {
  stage: string;
  size_uasset: string;
  local_supply: string | null;
  local_holders: number | null;
  genesis_raised: string;
  leverage_interest: string;
  credit_interest: string;
  leverage_debt: string | null;
  treasury_assets: unknown;
  treasury_usd: string | null;
};

export async function storedRow(
  pool: Pool,
  chainId: number,
  verseId: bigint,
): Promise<StoredRow | undefined> {
  const { rows } = await pool.query<StoredRow>(
    `SELECT m.stage, t.size_uasset::text AS size_uasset,
            m.local_supply::text AS local_supply,
            m.local_holders, m.genesis_raised::text AS genesis_raised,
            m.leverage_interest::text AS leverage_interest,
            m.credit_interest::text AS credit_interest,
            m.leverage_debt::text AS leverage_debt,
            t.treasury_assets, t.treasury_usd::text AS treasury_usd
     FROM verse_metrics m
     LEFT JOIN verse_totals t ON t.verse_id = m.verse_id
     WHERE m.chain_id = $1 AND m.verse_id = $2::numeric`,
    [chainId, verseId.toString()],
  );
  return rows[0];
}

export type DirtyRow = { chain_id: number; verse_id: string; lane: string };

export async function dirtyRows(pool: Pool): Promise<DirtyRow[]> {
  const { rows } = await pool.query<DirtyRow>(
    'SELECT chain_id, verse_id::text AS verse_id, lane FROM dirty ORDER BY lane, chain_id, verse_id',
  );
  return rows;
}

export type ReconcileNote = {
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

export async function reconcileNote(pool: Pool): Promise<ReconcileNote | undefined> {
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

export type WorldOptions = {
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

export type World = {
  pool: Pool;
  ports: FakePorts;
  governorCalls: string[];
  governorBatches: { chainId: number; verseIds: string[] }[];
  fake: FakeReader;
  run: () => Promise<ReconcileResult>;
};

export async function setupWorld(
  graphRows: VerseRow[],
  options: WorldOptions = {},
): Promise<World> {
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
