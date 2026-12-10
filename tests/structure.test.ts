// Structure lane contract: real Postgres rows behind fake Graph HTTP ports
// (node:http on 127.0.0.1) and a fake JSON-RPC port behind the REAL viem
// multicall client — no outbound network. Money-path numerics round-trip as
// strings -> BigInt; only integer counters pass through Number, matching the
// derive-layer contract.
import { createServer, type Server } from 'node:http';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

import { pino } from 'pino';
import { Pool } from 'pg';
import { runner } from 'node-pg-migrate';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import {
  decodeFunctionData,
  encodeFunctionResult,
  erc20Abi,
  multicall3Abi,
  type Abi,
  type Address,
} from 'viem';

import { loadConfig } from '../src/config.ts';
import { createDirtyStore } from '../src/ingest/dirty.ts';
import { createGraphReader, type GraphReader, type VerseRow } from '../src/ingest/graph.ts';
import { createWatermarkStore } from '../src/ingest/watermark.ts';
import {
  STRUCTURE_LOOKBACK_SECONDS,
  createViemStructurePorts,
  fundMetaAbi,
  memeverseViewAbi,
  probeIndexerReadiness,
  runStructureLane,
  type StructureLaneDeps,
  type StructureLaneResult,
} from '../src/lanes/structure.ts';

const CHAIN_A = 421614;
const CHAIN_B = 84532;
const CHAIN_C = 11155111;
// Follow config/chains.json (loadConfig reads the same file) so fixtures never drift from it.
const chainsJson = JSON.parse(
  readFileSync(new URL('../config/chains.json', import.meta.url), 'utf8'),
) as {
  chains: Record<
    string,
    {
      treasuryWhitelist: { symbol: string; address: string }[];
      contracts: Record<string, string>;
    }
  >;
};
const whitelistAddr = (chainId: number, symbol: string): string =>
  chainsJson.chains[String(chainId)].treasuryWhitelist
    .find((t) => t.symbol === symbol)!
    .address.toLowerCase();
const UUSD = whitelistAddr(CHAIN_A, 'UUSD') as Address;
const UETH = whitelistAddr(CHAIN_A, 'UETH') as Address;
// Synthetic per-chain launcher keys for the fake RPC stubs. NOT config values: the real
// launcher is CREATE3-identical on all chains, which would collapse the per-chain stub
// discrimination these tests rely on.
const LAUNCHER_A = '0xa496ee49885648ac2b42162a37f3df002be41702';
const LAUNCHER_B = '0x965a10b7b6e937921a4f0e2acda4c56ab30f3086';
const MEMECOIN_V7 = '0x0000000000000000000000000000000000000007';
const MEMECOIN_V9 = '0x0000000000000000000000000000000000000009';
const MULTICALL3 = '0xca11bde05977b3631167028862be2a173976ca11';
const E18 = 10n ** 18n;
const silentLogger = pino({ enabled: false });

// ---------------------------------------------------------------------------
// Fake Graph port (one per chain)
// ---------------------------------------------------------------------------

/** One Verse entity exactly as graph-node serializes it (BigInt -> string). */
type FakeVerse = {
  id: string;
  chainId: number;
  verseId: string;
  uAsset: string;
  stage: string;
  flashGenesis: boolean;
  totalGenesisFunds: string;
  totalLeveragedInterest: string;
  totalLeveragedDebt: string;
  totalPreorderFunds: string;
  participantCount: number;
  endTime: string;
  unlockTime: string;
  registeredAtTimestamp: string;
  omnichainIds: string[];
  lastActivityAt: string;
};

type RecordedRequest = { query: string; variables: Record<string, unknown> };

type GraphMode = 'ok' | 'probe-error' | 'probe-zeros' | 'probe-no-debt';

function fakeVerse(p: {
  chainId: number;
  verseId: bigint;
  ts: bigint;
  uAsset?: string;
  stage?: string;
  flash?: boolean;
  normal?: bigint;
  leverage?: bigint;
  /** Borrowed principal; defaults to ten times the leverage (a 10% rate). */
  debt?: bigint;
  preorder?: bigint;
  holders?: number;
  end?: bigint;
  unlock?: bigint;
  registeredAt?: bigint;
  landed?: number[];
}): FakeVerse {
  return {
    id: `${p.chainId}-${p.verseId.toString()}`,
    chainId: p.chainId,
    verseId: p.verseId.toString(),
    uAsset: p.uAsset ?? UUSD,
    stage: p.stage ?? 'genesis',
    flashGenesis: p.flash ?? false,
    totalGenesisFunds: (p.normal ?? 0n).toString(),
    totalLeveragedInterest: (p.leverage ?? 0n).toString(),
    totalLeveragedDebt: (p.debt ?? (p.leverage ?? 0n) * 10n).toString(),
    totalPreorderFunds: (p.preorder ?? 0n).toString(),
    participantCount: p.holders ?? 0,
    endTime: (p.end ?? p.ts + 100_000n).toString(),
    unlockTime: (p.unlock ?? p.ts + 200_000n).toString(),
    registeredAtTimestamp: (p.registeredAt ?? p.ts - 1_000n).toString(),
    omnichainIds: (p.landed ?? [p.chainId]).map((chainId) => chainId.toString()),
    lastActivityAt: p.ts.toString(),
  };
}

/** The total order the endpoint promises: (lastActivityAt asc, id asc). */
function byKeyset(a: FakeVerse, b: FakeVerse): number {
  const tsA = BigInt(a.lastActivityAt);
  const tsB = BigInt(b.lastActivityAt);
  if (tsA !== tsB) return tsA < tsB ? -1 : 1;
  return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
}

/** Faithful graph-node semantics for the reader's start/tie/after documents. */
function keysetPage(dataset: FakeVerse[], variables: Record<string, unknown>): FakeVerse[] {
  const first = Number(variables.first);
  if (variables.afterTs !== undefined) {
    const afterTs = BigInt(String(variables.afterTs));
    return dataset
      .filter((row) => BigInt(row.lastActivityAt) > afterTs)
      .sort(byKeyset)
      .slice(0, first);
  }
  if (variables.ts !== undefined) {
    const ts = BigInt(String(variables.ts));
    const afterId = String(variables.afterId ?? '');
    return dataset
      .filter((row) => BigInt(row.lastActivityAt) === ts && row.id > afterId)
      .sort(byKeyset)
      .slice(0, first);
  }
  const since = BigInt(String(variables.since));
  const afterId = String(variables.afterId ?? '');
  return dataset
    .filter((row) => BigInt(row.lastActivityAt) >= since && row.id > afterId)
    .sort(byKeyset)
    .slice(0, first);
}

/**
 * Answer only what the document asked for, as a real GraphQL server does. The
 * verses block of every reader document is a flat field list, so its identifiers
 * are exactly the fields a row may carry: a fixture key no document requests is
 * dropped, and a decoder that still reads it fails the way it would in production
 * (BigInt and list fields throw inside the reader; plain fields come back undefined).
 */
function pickRequested(query: string, row: FakeVerse): Partial<FakeVerse> {
  const block = /verses\([^)]*\)\s*\{([^}]*)\}/.exec(query);
  if (block === null) throw new Error('fake graph: the document selects no verses { ... } block');
  const requested = new Set(block[1]!.trim().split(/\s+/));
  return Object.fromEntries(Object.entries(row).filter(([key]) => requested.has(key)));
}

class FakeGraph {
  readonly url: string;
  readonly requests: RecordedRequest[] = [];
  rows: FakeVerse[] = [];
  mode: GraphMode = 'ok';

  private readonly server: Server;

  private constructor(server: Server, url: string) {
    this.server = server;
    this.url = url;
  }

  static async start(): Promise<FakeGraph> {
    let graph: FakeGraph | undefined;
    const server: Server = createServer((req, res) => {
      const target = graph;
      if (target === undefined) {
        res.statusCode = 500;
        res.end('{}');
        return;
      }
      const chunks: Buffer[] = [];
      req.on('data', (chunk: Buffer) => chunks.push(chunk));
      req.on('end', () => {
        const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as {
          query: string;
          variables?: Record<string, unknown>;
        };
        target.requests.push({ query: body.query, variables: body.variables ?? {} });
        res.setHeader('content-type', 'application/json');
        res.end(JSON.stringify(target.respond(body.variables ?? {}, body.query)));
      });
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const address = server.address();
    if (address === null || typeof address === 'string') {
      throw new Error('fake graph port did not return an ephemeral port');
    }
    graph = new FakeGraph(server, `http://127.0.0.1:${address.port}/graphql`);
    return graph;
  }

  private respond(variables: Record<string, unknown>, query: string): unknown {
    if (query.includes('IndexerReadiness')) {
      if (this.mode === 'probe-error') {
        return { errors: [{ message: 'Cannot query field `lastActivityAt` on type `Verse`' }] };
      }
      if (this.mode === 'probe-no-debt') {
        // An indexer that does not expose Verse.totalLeveragedDebt.
        return { errors: [{ message: 'Cannot query field `totalLeveragedDebt` on type `Verse`' }] };
      }
      if (this.mode === 'probe-zeros' && this.rows.length > 0) {
        return { data: { verses: [{ lastActivityAt: '0' }] } };
      }
      const top = [...this.rows].sort((a, b) =>
        BigInt(a.lastActivityAt) < BigInt(b.lastActivityAt) ? 1 : -1,
      )[0];
      return {
        data: { verses: top === undefined ? [] : [{ lastActivityAt: top.lastActivityAt }] },
      };
    }
    if (query.includes('lastActivityAt_gte') || query.includes('lastActivityAt_gt')) {
      return {
        data: {
          verses: keysetPage(this.rows, variables).map((row) => pickRequested(query, row)),
          _meta: { block: { number: '777' } },
        },
      };
    }
    if (query.includes('verseId_in')) {
      const wanted = (variables.ids as string[]).map((id) => BigInt(id));
      return {
        data: {
          verses: this.rows
            .filter((row) => wanted.some((id) => id === BigInt(row.verseId)))
            .map((row) => pickRequested(query, row)),
          _meta: { block: { number: '777' } },
        },
      };
    }
    return { errors: [{ message: `fake graph: unexpected query ${query}` }] };
  }

  async close(): Promise<void> {
    await new Promise<void>((resolve, reject) =>
      this.server.close((error) => (error === undefined ? resolve() : reject(error))),
    );
  }
}

// ---------------------------------------------------------------------------
// Fake RPC port (JSON-RPC over node:http, behind the real viem http transport)
// ---------------------------------------------------------------------------

type InnerCallLog = { to: string; fn: string };

/** A deliberately-small prefix of IMemeverseLauncher.Memeverse (decode-safe:
 *  viem ignores tuple tail fields past the declared components). */
function memeverseTuple(memecoin: string): Record<string, string | number | boolean> {
  return {
    name: 'Memecoin',
    symbol: 'MEME',
    uri: '',
    desc: '',
    uAsset: UUSD,
    currentStage: 2,
    flashGenesis: false,
    memecoin,
  };
}

class FakeRpc {
  readonly url: string;
  /** eth_call log: inner calls per request (target lowercase + function name). */
  readonly calls: InnerCallLog[][] = [];
  /** launcher(lower) -> uAsset(lower) -> threshold | 'FAIL'. */
  readonly thresholds = new Map<string, Map<string, bigint | 'FAIL'>>();
  /** verseId(string) -> memecoin address. */
  readonly memecoinOf = new Map<string, string>();
  /** `${launcher(lowercase)}:${verseId}` -> memecoin address (per-chain override). */
  readonly memecoinByLauncher = new Map<string, string>();
  /** memecoin(lower) -> totalSupply | 'FAIL'. */
  readonly supplyOf = new Map<string, bigint | 'FAIL'>();

  private readonly server: Server;

  private constructor(server: Server, url: string) {
    this.server = server;
    this.url = url;
  }

  static async start(): Promise<FakeRpc> {
    let rpc: FakeRpc | undefined;
    const server: Server = createServer((req, res) => {
      const target = rpc;
      if (target === undefined) {
        res.statusCode = 500;
        res.end('{}');
        return;
      }
      const chunks: Buffer[] = [];
      req.on('data', (chunk: Buffer) => chunks.push(chunk));
      req.on('end', () => {
        const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as {
          id: number | string;
          method: string;
          params?: unknown[];
        };
        let result: unknown = '0x1';
        try {
          result = target.dispatch(body.method, body.params ?? []);
        } catch (error) {
          res.statusCode = 500;
          res.end(JSON.stringify({ error: { message: String(error) } }));
          return;
        }
        res.setHeader('content-type', 'application/json');
        res.end(JSON.stringify({ jsonrpc: '2.0', id: body.id, result }));
      });
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const address = server.address();
    if (address === null || typeof address === 'string') {
      throw new Error('fake rpc port did not return an ephemeral port');
    }
    rpc = new FakeRpc(server, `http://127.0.0.1:${address.port}`);
    return rpc;
  }

  private dispatch(method: string, params: unknown[]): unknown {
    if (method !== 'eth_call') return '0x1';
    const call = params[0] as { to: string; data: `0x${string}` };
    if (call.to.toLowerCase() !== MULTICALL3) {
      throw new Error(`fake rpc: unexpected direct call to ${call.to}`);
    }
    const decoded = decodeFunctionData({ abi: multicall3Abi, data: call.data });
    const inner = (
      decoded.args as unknown as readonly [readonly { target: string; callData: `0x${string}` }[]]
    )[0];
    const log: InnerCallLog[] = [];
    const responses = inner.map((one) => {
      const decodedInner = decodeInner(one.callData);
      log.push({ to: one.target.toLowerCase(), fn: decodedInner.functionName });
      try {
        const value = this.executeInner(one.target.toLowerCase(), decodedInner);
        return {
          success: true,
          returnData: encodeAny(decodedInner.abi, decodedInner.functionName, value),
        };
      } catch {
        return { success: false, returnData: '0x' as const };
      }
    });
    this.calls.push(log);
    return encodeAny(multicall3Abi, 'aggregate3', responses);
  }

  private executeInner(
    target: string,
    decoded: { abi: Abi; functionName: string; args: readonly unknown[] },
  ): unknown {
    if (decoded.functionName === 'getMemeverseByVerseId') {
      const verseId = decoded.args[0] as bigint;
      // A per-launcher entry lets one verse resolve to a different memecoin (hence a
      // different scripted supply) on each chain; the plain verse key is the default.
      const memecoin =
        this.memecoinByLauncher.get(`${target}:${verseId.toString()}`) ??
        this.memecoinOf.get(verseId.toString());
      if (memecoin === undefined) throw new Error('fake rpc: unknown verse');
      return memeverseTuple(memecoin);
    }
    if (decoded.functionName === 'fundMetaDatas') {
      const uAsset = String(decoded.args[0]).toLowerCase();
      const threshold = this.thresholds.get(target)?.get(uAsset);
      if (threshold === undefined || threshold === 'FAIL') {
        throw new Error('fake rpc: fundMetaDatas not scripted');
      }
      return [threshold, 0n];
    }
    if (decoded.functionName === 'totalSupply') {
      const supply = this.supplyOf.get(target);
      if (supply === undefined || supply === 'FAIL') {
        throw new Error('fake rpc: totalSupply not scripted');
      }
      return supply;
    }
    throw new Error(`fake rpc: unexpected inner function ${decoded.functionName}`);
  }

  /** Number of eth_calls that resolved verses for totalSupply reads. */
  supplyResolutionCalls(): number {
    return this.calls.filter((entry) => entry.some((inner) => inner.fn === 'getMemeverseByVerseId'))
      .length;
  }

  async close(): Promise<void> {
    await new Promise<void>((resolve, reject) =>
      this.server.close((error) => (error === undefined ? resolve() : reject(error))),
    );
  }
}

function decodeInner(data: `0x${string}`): {
  abi: Abi;
  functionName: string;
  args: readonly unknown[];
} {
  for (const abi of [memeverseViewAbi, fundMetaAbi, erc20Abi] as const) {
    try {
      const decoded = decodeFunctionData({ abi, data });
      return {
        abi: abi as unknown as Abi,
        functionName: decoded.functionName,
        args: decoded.args as unknown as readonly unknown[],
      };
    } catch {
      // selector does not match this abi — try the next
    }
  }
  throw new Error('fake rpc: undecodable inner call');
}

function encodeAny(abi: Abi, functionName: string, result: unknown): `0x${string}` {
  return encodeFunctionResult({
    abi,
    functionName,
    result,
  } as unknown as Parameters<typeof encodeFunctionResult>[0]);
}

// ---------------------------------------------------------------------------
// World assembly: pools, migrations, lane deps
// ---------------------------------------------------------------------------

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

type World = {
  pool: Pool;
  graphA: FakeGraph;
  graphB: FakeGraph;
  graphC: FakeGraph;
  rpc: FakeRpc;
  deps: StructureLaneDeps;
  run: () => Promise<StructureLaneResult>;
};

const openServers: Array<{ close: () => Promise<void> }> = [];

async function setupWorld(rowsA: FakeVerse[] = [], rowsB: FakeVerse[] = []): Promise<World> {
  const graphA = await FakeGraph.start();
  const graphB = await FakeGraph.start();
  const graphC = await FakeGraph.start();
  const rpc = await FakeRpc.start();
  openServers.push(graphA, graphB, graphC, rpc);
  graphA.rows = rowsA;
  graphB.rows = rowsB;

  const pool = new Pool({ connectionString: databaseUrl });
  const config = loadConfig({
    DATABASE_URL: databaseUrl,
    RECOMPUTE_TOKEN: 'test-token',
    SUBGRAPH_URL_421614: graphA.url,
    SUBGRAPH_URL_84532: graphB.url,
    SUBGRAPH_URL_11155111: graphC.url,
  });
  const deps: StructureLaneDeps = {
    pool,
    config,
    reader: createGraphReader(config),
    watermark: createWatermarkStore(pool),
    dirty: createDirtyStore(pool),
    ports: createViemStructurePorts({
      chains: [
        { chainId: CHAIN_A, rpcUrls: [rpc.url] },
        { chainId: CHAIN_B, rpcUrls: [rpc.url] },
      ],
      launcher: { [CHAIN_A]: LAUNCHER_A, [CHAIN_B]: LAUNCHER_B },
      uAssets: { [CHAIN_A]: [UUSD], [CHAIN_B]: [UUSD] },
    }),
    logger: silentLogger,
  };
  return { pool, graphA, graphB, graphC, rpc, deps, run: () => runStructureLane(deps) };
}

type MetricsRow = {
  verse_id: string;
  chain_id: number;
  stage: string;
  raise_asset: string;
  flash_genesis: boolean;
  landed_chain_ids: number[];
  created_at: Date | null;
  genesis_raised: string;
  leverage_interest: string;
  leverage_debt: string | null;
  preorder_raised: string;
  local_supply: string | null;
  local_holders: number | null;
  size_uasset: string;
  progress_sort: string | null;
  omni_raised: string | null;
  omni_holders: number | null;
  omni_supply: string | null;
  omni_complete: boolean;
  omni_as_of: Date | null;
  ends_at: Date | null;
  unlocks_at: Date | null;
};

async function metricsRow(
  pool: Pool,
  verseId: bigint,
  chainId: number,
): Promise<MetricsRow | undefined> {
  const { rows } = await pool.query<MetricsRow>(
    `SELECT m.verse_id::text AS verse_id, m.chain_id, m.stage,
            t.raise_asset, t.flash_genesis, t.landed_chain_ids,
            m.created_at, m.genesis_raised, m.leverage_interest, m.leverage_debt, m.preorder_raised,
            m.local_supply, m.local_holders, t.size_uasset, m.progress_sort,
            t.omni_raised, t.omni_holders, t.omni_supply, t.omni_complete, t.omni_as_of,
            m.ends_at, m.unlocks_at
     FROM verse_metrics m
     LEFT JOIN verse_totals t ON t.verse_id = m.verse_id
     WHERE m.verse_id = $1::numeric AND m.chain_id = $2`,
    [verseId.toString(), chainId],
  );
  return rows[0];
}

const epochOf = (date: Date | null): number | null =>
  date === null ? null : Math.floor(date.getTime() / 1000);

type DirtyRow = {
  chain_id: number;
  verse_id: string;
  lane: string;
  attempts: number;
  last_error: string | null;
};

async function dirtyRows(pool: Pool): Promise<DirtyRow[]> {
  const { rows } = await pool.query<DirtyRow>(
    'SELECT chain_id, verse_id::text AS verse_id, lane, attempts, last_error FROM dirty ORDER BY lane, dirty.chain_id, dirty.verse_id',
  );
  return rows;
}

async function waitFor(predicate: () => Promise<boolean>, timeoutMs = 2_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error('condition not reached before the deadline');
}

type ThresholdRow = { chain_id: number; u_asset: string; min_total_fund: string | null };

async function thresholdRows(pool: Pool): Promise<ThresholdRow[]> {
  const { rows } = await pool.query<ThresholdRow>(
    'SELECT chain_id, u_asset, min_total_fund::text AS min_total_fund FROM threshold_state ORDER BY chain_id, u_asset',
  );
  return rows;
}

async function metricsCount(pool: Pool): Promise<number> {
  const { rows } = await pool.query<{ count: string }>(
    'SELECT count(*)::text AS count FROM verse_metrics',
  );
  return Number(rows[0]?.count ?? '0');
}

async function syncStateCount(pool: Pool): Promise<number> {
  const { rows } = await pool.query<{ count: string }>(
    'SELECT count(*)::text AS count FROM sync_state',
  );
  return Number(rows[0]?.count ?? '0');
}

function setThreshold(
  rpc: FakeRpc,
  launcher: string,
  uAsset: string,
  value: bigint | 'FAIL',
): void {
  const key = launcher.toLowerCase();
  const perLauncher = rpc.thresholds.get(key) ?? new Map<string, bigint | 'FAIL'>();
  perLauncher.set(uAsset.toLowerCase(), value);
  rpc.thresholds.set(key, perLauncher);
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe.skipIf(!databaseUrl)('structure lane: startup self-check', () => {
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
    await pool.query(
      'TRUNCATE verse_metrics, verse_totals, sync_state, threshold_state, dirty, service_heartbeat',
    );
  });

  afterAll(async () => {
    await pool.end();
  });

  it('writes nothing when the indexer lacks lastActivityAt (probe errors)', async () => {
    const world = await setupWorld([
      fakeVerse({ chainId: CHAIN_A, verseId: 7n, ts: 1_700_000_100n, normal: 10n * E18 }),
    ]);
    setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
    world.graphA.mode = 'probe-error';
    try {
      // The round writes nothing, but it is not a clean round: the unready
      // chain travels back to the worker, which keeps it as the lane's error.
      const result = await world.run();
      expect(result).toEqual({
        scanned: 0,
        written: 0,
        notReady: [
          {
            chainId: CHAIN_A,
            reason:
              'indexer lacks lastActivityAt/totalLeveragedDebt: Cannot query field `lastActivityAt` on type `Verse`',
          },
        ],
      });
      // The unready chain is skipped, not the round: the other chains still run
      // their own steps, but nothing reads or writes for CHAIN_A.
      expect(await metricsCount(pool)).toBe(0);
      expect(await syncStateCount(pool)).toBe(0);
      expect(await thresholdRows(pool)).toEqual([]);
      expect(await dirtyRows(pool)).toEqual([]);
      expect(world.rpc.calls.flat().map((call) => call.to)).not.toContain(LAUNCHER_A.toLowerCase());
    } finally {
      await world.pool.end();
    }
  });

  it('writes nothing when the newest verse still reports lastActivityAt = 0', async () => {
    const world = await setupWorld([
      fakeVerse({ chainId: CHAIN_A, verseId: 7n, ts: 1_700_000_100n, normal: 10n * E18 }),
    ]);
    world.graphA.mode = 'probe-zeros';
    try {
      const result = await world.run();
      expect(result).toEqual({
        scanned: 0,
        written: 0,
        notReady: [
          {
            chainId: CHAIN_A,
            reason: 'newest verse still reports lastActivityAt = 0 (indexer backfill incomplete)',
          },
        ],
      });
      expect(await metricsCount(pool)).toBe(0);
      expect(await syncStateCount(pool)).toBe(0);
      expect(await thresholdRows(pool)).toEqual([]);
      expect(await dirtyRows(pool)).toEqual([]);
    } finally {
      await world.pool.end();
    }
  });
  it('writes nothing when the indexer lacks totalLeveragedDebt', async () => {
    const world = await setupWorld([
      fakeVerse({ chainId: CHAIN_A, verseId: 7n, ts: 1_700_000_100n, normal: 10n * E18 }),
    ]);
    world.graphA.mode = 'probe-no-debt';
    try {
      // The probe names the missing field, so the deploy order (subgraph, then
      // worker) is enforced before any lane query would fail on it.
      expect(await probeIndexerReadiness(world.graphA.url, 1_000)).toContain('totalLeveragedDebt');
      const result = await world.run();
      expect(result).toEqual({
        scanned: 0,
        written: 0,
        notReady: [
          {
            chainId: CHAIN_A,
            reason:
              'indexer lacks lastActivityAt/totalLeveragedDebt: Cannot query field `totalLeveragedDebt` on type `Verse`',
          },
        ],
      });
      expect(await metricsCount(pool)).toBe(0);
      expect(await syncStateCount(pool)).toBe(0);
      expect(await dirtyRows(pool)).toEqual([]);
    } finally {
      await world.pool.end();
    }
  });

  it('skips the unready chain and still writes the ready ones in the same round', async () => {
    const world = await setupWorld(
      [fakeVerse({ chainId: CHAIN_A, verseId: 7n, ts: 1_700_000_100n, normal: 10n * E18 })],
      [fakeVerse({ chainId: CHAIN_B, verseId: 9n, ts: 1_700_000_100n, normal: 10n * E18 })],
    );
    world.graphA.mode = 'probe-error';
    try {
      const result = await world.run();

      // The unready chain is skipped, not the round: chain B's verse is written.
      expect(result.notReady?.map((chain) => chain.chainId)).toEqual([CHAIN_A]);
      expect(result.written).toBeGreaterThan(0);
      const rows = await pool.query<{ verse_id: string; chain_id: number }>(
        'SELECT verse_id::text AS verse_id, chain_id FROM verse_metrics ORDER BY chain_id',
      );
      expect(rows.rows).toEqual([{ verse_id: '9', chain_id: CHAIN_B }]);
      // No watermark for the skipped chain: its bookmark stays where it was.
      expect(
        await pool.query('SELECT chain_id FROM sync_state WHERE chain_id = $1', [CHAIN_A]),
      ).toMatchObject({ rows: [] });
    } finally {
      await world.pool.end();
    }
  });

  it("does not let an unready chain's dirty backlog starve the ready chains", async () => {
    const world = await setupWorld(
      [fakeVerse({ chainId: CHAIN_A, verseId: 7n, ts: 1_700_000_100n, normal: 10n * E18 })],
      [fakeVerse({ chainId: CHAIN_B, verseId: 9n, ts: 1_700_000_100n, normal: 10n * E18 })],
    );
    // A full take window of due rows for the chain that will be unready, all
    // older than the one ready row behind them.
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       SELECT $1, g, 'structure', 0, now() - interval '1 hour'
       FROM generate_series(1000, 1599) AS g`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       VALUES ($1, '9', 'structure', 0, now())`,
      [CHAIN_B],
    );
    const frozenBefore = await pool.query<{ attempts: number; next_attempt_at: Date }>(
      `SELECT attempts, next_attempt_at FROM dirty WHERE chain_id = $1 ORDER BY verse_id LIMIT 1`,
      [CHAIN_A],
    );
    world.graphA.mode = 'probe-error';
    try {
      await world.run();

      // The ready chain's retry ran: its row is settled and the verse written.
      expect(
        await pool.query("SELECT 1 FROM dirty WHERE chain_id = $1 AND lane = 'structure'", [
          CHAIN_B,
        ]),
      ).toMatchObject({ rows: [] });
      expect(await metricsRow(pool, 9n, CHAIN_B)).not.toBeNull();
      // The skipped chain's backlog is untouched: no attempt burned, no delay
      // pushed — it is retried as-is once the indexer is ready.
      const frozenAfter = await pool.query<{ attempts: number; next_attempt_at: Date }>(
        `SELECT attempts, next_attempt_at FROM dirty WHERE chain_id = $1 ORDER BY verse_id LIMIT 1`,
        [CHAIN_A],
      );
      expect(frozenAfter.rows[0]).toEqual(frozenBefore.rows[0]);
      const count = await pool.query<{ n: string }>(
        "SELECT count(*)::text AS n FROM dirty WHERE chain_id = $1 AND lane = 'structure'",
        [CHAIN_A],
      );
      expect(count.rows[0]?.n).toBe('600');
    } finally {
      await world.pool.end();
    }
  });

  it('reports every chain whose indexer is not ready, in configured order', async () => {
    const world = await setupWorld(
      [fakeVerse({ chainId: CHAIN_A, verseId: 7n, ts: 1_700_000_100n, normal: 10n * E18 })],
      [fakeVerse({ chainId: CHAIN_B, verseId: 9n, ts: 1_700_000_100n, normal: 10n * E18 })],
    );
    world.graphA.mode = 'probe-error';
    world.graphB.mode = 'probe-zeros';
    try {
      const result = await world.run();
      expect(result.scanned).toBe(0);
      expect(result.written).toBe(0);
      // Configured order, whichever the world lists first.
      const probed = world.deps.config.chains.filter(
        (chainId) => chainId === CHAIN_A || chainId === CHAIN_B,
      );
      expect(result.notReady?.map((chain) => chain.chainId)).toEqual(probed);
      const reasonOf: Record<number, RegExp> = {
        [CHAIN_A]: /indexer lacks lastActivityAt\/totalLeveragedDebt/,
        [CHAIN_B]: /lastActivityAt = 0/,
      };
      for (const chain of result.notReady ?? [])
        expect(chain.reason).toMatch(reasonOf[chain.chainId]!);
      expect(await metricsCount(pool)).toBe(0);
    } finally {
      await world.pool.end();
    }
  });
});

describe.skipIf(!databaseUrl)('structure lane: writes', () => {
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
    await pool.query(
      'TRUNCATE verse_metrics, verse_totals, sync_state, threshold_state, dirty, service_heartbeat',
    );
  });

  afterAll(async () => {
    await pool.end();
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
      // the borrowed principal behind the leveraged leg travels with the row
      expect(verse7?.leverage_debt).toBe((400n * E18).toString());
      expect(verse7?.preorder_raised).toBe((999n * E18).toString());
      expect(verse7?.local_holders).toBe(11);
      // size = normal + leverage, preorder excluded
      expect(verse7?.size_uasset).toBe((140n * E18).toString());
      // progress = max(100, 40) / 20 × 100
      expect(verse7?.progress_sort).toBe('500.000000');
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
      // 4 verses × 3 payload statements (verse_metrics upsert + two verse_totals upserts)
      // = 12 row versions at 12 rows/s. The first slot is immediate; the
      // remaining 11 slots hold the round open ≈917ms; assert 850 for timer slack.
      world.deps.writeRate = 12;
      const startedAt = performance.now(); // monotonic: a wall-clock step must not fake the elapsed time
      const result = await world.run();
      const elapsed = performance.now() - startedAt;
      expect(result).toEqual({ scanned: 4, written: 4 });
      expect(elapsed).toBeGreaterThanOrEqual(850);
    } finally {
      await world.pool.end();
    }
  });

  it('revives an exhausted dirty(price) row when a changed verse is written', async () => {
    const world = await setupWorld([
      fakeVerse({ chainId: CHAIN_A, verseId: 31n, ts: 1_700_000_100n, normal: 10n * E18 }),
    ]);
    try {
      await world.pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         VALUES ($1, 31, 'price', 5, now() + interval '1 hour')`,
        [CHAIN_A],
      );

      const result = await world.run();
      expect(result).toMatchObject({ scanned: 1, written: 1 });

      const row = await world.pool.query<{ attempts: number; due: boolean }>(
        `SELECT attempts, next_attempt_at <= now() AS due FROM dirty
         WHERE chain_id = $1 AND verse_id = '31' AND lane = 'price'`,
        [CHAIN_A],
      );
      expect(row.rows[0]).toEqual({ attempts: 0, due: true });
    } finally {
      await world.pool.end();
    }
  });

  it('requests a treasury read when a verse enters the settled stages', async () => {
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 21n,
        ts: 1_700_000_100n,
        stage: 'genesis',
        normal: 10n * E18,
        holders: 2,
      }),
    ]);
    setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
    world.rpc.memecoinOf.set('21', MEMECOIN_V9);
    world.rpc.supplyOf.set(MEMECOIN_V9, 10n * E18);
    try {
      await world.run();
      // First sight already requested the snapshot (governor is still absent).
      expect((await dirtyRows(pool)).filter((row) => row.lane === 'treasury')).toEqual([
        { chain_id: CHAIN_A, verse_id: '21', lane: 'treasury', attempts: 0, last_error: null },
      ]);

      // Settle: the same row comes back at locked with a later activity stamp.
      // ChangeStage bumps lastActivityAt, so this is the rescan the rule uses.
      await world.pool.query("DELETE FROM dirty WHERE lane = 'treasury'");
      world.graphA.rows = [
        fakeVerse({
          chainId: CHAIN_A,
          verseId: 21n,
          ts: 1_700_000_200n,
          stage: 'locked',
          normal: 10n * E18,
          holders: 2,
        }),
      ];
      await world.run();

      expect((await dirtyRows(pool)).filter((row) => row.lane === 'treasury')).toEqual([
        { chain_id: CHAIN_A, verse_id: '21', lane: 'treasury', attempts: 0, last_error: null },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('does not request a treasury read on a refund transition', async () => {
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 22n,
        ts: 1_700_000_100n,
        stage: 'genesis',
        normal: 1n * E18,
        holders: 1,
      }),
    ]);
    setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
    try {
      await world.run();
      await world.pool.query("DELETE FROM dirty WHERE lane = 'treasury'");
      world.graphA.rows = [
        fakeVerse({
          chainId: CHAIN_A,
          verseId: 22n,
          ts: 1_700_000_200n,
          stage: 'refund',
          normal: 1n * E18,
          holders: 1,
        }),
      ];
      await world.run();
      expect((await dirtyRows(pool)).filter((row) => row.lane === 'treasury')).toEqual([]);
    } finally {
      await world.pool.end();
    }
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
      // B round 2: probe + one scan page re-walking its unchanged verse in the window.
      expect(world.graphB.requests.length - requestsBefore.b).toBe(2);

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

  it('reads totalSupply at first sight of a genesis row: nothing minted yet is a real 0 leg', async () => {
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 23n,
        ts: 1_700_000_400n,
        normal: 10n * E18,
        holders: 3,
        landed: [CHAIN_A],
      }),
    ]);
    world.rpc.memecoinOf.set('23', MEMECOIN_V9);
    world.rpc.supplyOf.set(MEMECOIN_V9, 0n); // registered, nothing minted before the lock
    try {
      await world.run();
      expect(world.rpc.supplyResolutionCalls()).toBe(1);
      expect(await metricsRow(pool, 23n, CHAIN_A)).toMatchObject({
        stage: 'genesis',
        local_supply: '0',
        omni_supply: '0',
      });
      // A quiet round re-walks the verse but the supply is stored and the stage
      // unchanged: no re-read.
      await world.run();
      expect(world.rpc.supplyResolutionCalls()).toBe(1);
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

  it('keeps the stored omni_supply when no landed chain has a readable supply', async () => {
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 25n,
        ts: 1_700_000_400n,
        stage: 'locked',
        normal: 10n * E18,
        holders: 2,
        landed: [CHAIN_A],
      }),
    ]);
    // No memecoin scripted: the read answers nothing, so there is no sum to publish.
    try {
      await pool.query(
        `INSERT INTO verse_totals (
           verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset, omni_supply)
         VALUES ('25', 'UUSD', false, ARRAY[$1::int], 0, $2::numeric)`,
        [CHAIN_A, (77n * E18).toString()],
      );
      await world.run();
      expect(await metricsRow(pool, 25n, CHAIN_A)).toMatchObject({
        local_supply: null,
        omni_supply: (77n * E18).toString(),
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

  it('reads totalSupply once per lock transition and never re-reads a stored supply', async () => {
    const verse = fakeVerse({
      chainId: CHAIN_A,
      verseId: 21n,
      ts: 1_700_000_300n,
      stage: 'locked',
      normal: 10n * E18,
      holders: 2,
      landed: [CHAIN_A],
    });
    const world = await setupWorld([verse]);
    world.rpc.memecoinOf.set('21', MEMECOIN_V9);
    world.rpc.supplyOf.set(MEMECOIN_V9, 'FAIL'); // first read fails
    try {
      await world.run();
      expect(await metricsRow(pool, 21n, CHAIN_A)).toMatchObject({ local_supply: null });
      expect(world.rpc.supplyResolutionCalls()).toBe(1);

      // The supply read recovers on the next change of the verse.
      world.rpc.supplyOf.set(MEMECOIN_V9, 777n * E18);
      verse.totalGenesisFunds = (12n * E18).toString();
      verse.lastActivityAt = '1700000400';
      await world.run();
      expect(await metricsRow(pool, 21n, CHAIN_A)).toMatchObject({
        local_supply: (777n * E18).toString(),
        genesis_raised: (12n * E18).toString(),
      });
      expect(world.rpc.supplyResolutionCalls()).toBe(2);

      // A quiet round re-walks the verse in the lookback window but must not re-read supply.
      await world.run();
      expect(world.rpc.supplyResolutionCalls()).toBe(2);
      expect(await metricsRow(pool, 21n, CHAIN_A)).toMatchObject({
        local_supply: (777n * E18).toString(),
      });
    } finally {
      await world.pool.end();
    }
  });

  it('reads totalSupply for a row first seen at unlocked (rebuild / outage across lock)', async () => {
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 63n,
        ts: 1_700_000_350n,
        stage: 'unlocked',
        normal: 10n * E18,
        holders: 2,
        landed: [CHAIN_A],
      }),
    ]);
    world.rpc.memecoinOf.set('63', MEMECOIN_V7);
    world.rpc.supplyOf.set(MEMECOIN_V7, 42n * E18);
    try {
      await world.run();
      expect(await metricsRow(pool, 63n, CHAIN_A)).toMatchObject({
        local_supply: (42n * E18).toString(),
      });
      expect(world.rpc.supplyResolutionCalls()).toBe(1);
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

  it('a poison verse fails into dirty(structure) without blocking others or the watermark', async () => {
    const world = await setupWorld([
      fakeVerse({ chainId: CHAIN_A, verseId: 20n, ts: 1_700_000_100n, normal: 3n * E18 }),
      // participantCount overflows integer on insert -> deterministic row failure
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 21n,
        ts: 1_700_000_200n,
        normal: 4n * E18,
        holders: 5_000_000_000,
      }),
    ]);
    try {
      const result = await world.run();
      expect(result).toEqual({ scanned: 2, written: 1 });
      expect(await metricsRow(pool, 20n, CHAIN_A)).toMatchObject({
        size_uasset: (3n * E18).toString(),
      });
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '20', lane: 'price', attempts: 0, last_error: null },
        // the poison verse only queues for structure retry: nothing was written,
        // so the price lane has nothing new to recompute
        { chain_id: CHAIN_A, verse_id: '21', lane: 'structure', attempts: 0, last_error: null },
        { chain_id: CHAIN_A, verse_id: '20', lane: 'treasury', attempts: 0, last_error: null },
      ]);
      // watermark advanced past the poison row (single-row failure must not block it)
      const { rows } = await pool.query<{
        last_activity_ts: string;
        last_activity_verse: string | null;
      }>('SELECT last_activity_ts, last_activity_verse FROM sync_state WHERE chain_id = $1', [
        CHAIN_A,
      ]);
      expect(rows[0]).toEqual({ last_activity_ts: '1700000200', last_activity_verse: '21' });

      // Next round the dirty row is retried via fetchVersesByIds and fails again:
      // the lane reports the failure, ingest bumps attempts — the lane never counts.
      await world.run();
      expect(await dirtyRows(pool)).toContainEqual({
        chain_id: CHAIN_A,
        verse_id: '21',
        lane: 'structure',
        attempts: 1,
        last_error: expect.stringContaining('out of range for type integer'),
      });
    } finally {
      await world.pool.end();
    }
  });

  it('drains dirty(structure) rows: reprocesses, clears on success, marks failure on missing verses', async () => {
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 40n,
        ts: 1_700_000_500n,
        normal: 6n * E18,
        holders: 2,
      }),
    ]);
    try {
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         VALUES ($1, $2, 'structure', 0, now()), ($1, $3, 'structure', 0, now())`,
        [CHAIN_A, '40', '41'],
      );

      const result = await world.run();
      // verse 40 processed twice (dirty drain + first scan), verse 41 not found
      expect(result).toEqual({ scanned: 1, written: 2 });
      expect(await metricsRow(pool, 40n, CHAIN_A)).toMatchObject({
        size_uasset: (6n * E18).toString(),
      });
      // the fetchVersesByIds re-read is a Graph by-id read, not a keyset scan
      expect(world.graphA.requests.some((request) => request.query.includes('verseId_in'))).toBe(
        true,
      );

      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '40', lane: 'price', attempts: 0, last_error: null },
        {
          chain_id: CHAIN_A,
          verse_id: '41',
          lane: 'structure',
          attempts: 1,
          last_error: expect.stringContaining('missing'),
        },
        { chain_id: CHAIN_A, verse_id: '40', lane: 'treasury', attempts: 0, last_error: null },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('drains dirty(structure) past one batch inside a round when a drain budget is given', async () => {
    const rows: FakeVerse[] = [];
    for (let id = 1n; id <= 600n; id += 1n) {
      rows.push(
        fakeVerse({
          chainId: CHAIN_A,
          verseId: id,
          ts: 1_700_000_000n + id,
          normal: 1n * E18,
          holders: 1,
        }),
      );
    }
    const world = await setupWorld(rows);
    try {
      // A watermark past every fake verse keeps the change scan (and its per-row
      // writes) out of this test: only the dirty drain is exercised.
      await pool.query(
        `INSERT INTO sync_state (chain_id, last_activity_ts, last_activity_verse,
                                 scanned_through_ts, scanned_through_block, updated_at)
         VALUES ($1::int, 9999999999, 999999, 9999999999, 0, now())`,
        [CHAIN_A],
      );
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         SELECT $1::int, g, 'structure', 0, now() FROM generate_series(1, 600) AS g`,
        [CHAIN_A],
      );

      // No budget (the /recompute path): one batch leaves the rest queued.
      await world.run();
      expect((await dirtyRows(pool)).filter((row) => row.lane === 'structure')).toHaveLength(100);

      // With a budget (the timed lane): the same round keeps taking batches
      // until a short batch ends the drain.
      await runStructureLane({ ...world.deps, drainBudgetMs: 60_000 });
      expect((await dirtyRows(pool)).filter((row) => row.lane === 'structure')).toEqual([]);
    } finally {
      await world.pool.end();
    }
  }, 30_000);

  it('does not re-attempt a row it already failed inside one drain round', async () => {
    // The reader knows no verse ids, so every taken row fails. With a zero
    // backoff a failed row is immediately due again: without the attempted
    // filter the drain would keep re-taking (and re-counting attempts on) the
    // same rows until the budget expired. The filter must leave them queued.
    const world = await setupWorld();
    try {
      await pool.query(
        `INSERT INTO sync_state (chain_id, last_activity_ts, last_activity_verse,
                                 scanned_through_ts, scanned_through_block, updated_at)
         VALUES ($1::int, 9999999999, 999999, 9999999999, 0, now())`,
        [CHAIN_A],
      );
      world.deps.dirty = createDirtyStore(pool, { backoffMsAt: () => 0 });
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         SELECT $1::int, g, 'structure', 0, now() FROM generate_series(1, 600) AS g`,
        [CHAIN_A],
      );

      await runStructureLane({ ...world.deps, drainBudgetMs: 60_000 });
      const structureRows = (await dirtyRows(pool)).filter((row) => row.lane === 'structure');
      expect(structureRows).toHaveLength(600);
      expect(structureRows.every((row) => row.attempts === 1)).toBe(true);
      expect(structureRows.every((row) => row.last_error !== null)).toBe(true);
    } finally {
      await world.pool.end();
    }
  }, 30_000);

  it('a queued re-read fills the leveraged principal of a row without leverage_debt', async () => {
    // The row carries no leverage_debt and is queued in dirty(structure); the
    // indexer reports the principal (10x the interest at a 10% rate).
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 44n,
        ts: 1_700_000_400n,
        normal: 100n * E18,
        leverage: 40n * E18,
        holders: 11,
      }),
    ]);
    try {
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage, genesis_raised, leverage_interest)
         VALUES ('44', $1, 'genesis', $2::numeric, $3::numeric)`,
        [CHAIN_A, (100n * E18).toString(), (40n * E18).toString()],
      );
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         VALUES ($1, '44', 'structure', 0, now())`,
        [CHAIN_A],
      );

      // verse 44 processed twice (dirty drain + first scan)
      expect(await world.run()).toEqual({ scanned: 1, written: 2 });
      expect(await metricsRow(pool, 44n, CHAIN_A)).toMatchObject({
        leverage_interest: (40n * E18).toString(),
        leverage_debt: (400n * E18).toString(),
      });
      // The re-read is done and the price lane is told to recompute the market cap.
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '44', lane: 'price', attempts: 0, last_error: null },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('a threshold change batch-updates progress_sort for that (chain, asset) only', async () => {
    const world = await setupWorld();
    try {
      // Seed rows directly: the threshold path must not need any verse activity.
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage, genesis_raised, leverage_interest, preorder_raised, progress_sort)
         VALUES
           (1, $1::int, 'genesis', 10, 4, 0, 1),
           (2, $1::int, 'genesis', 1, 0, 0, 2),
           (3, $1::int, 'genesis', 2, 2, 0, 3),
           (5, $2::int, 'genesis', 5, 5, 0, 4)`,
        [CHAIN_A, CHAIN_B],
      );
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset)
         VALUES
           (1, 'UUSD', false, ARRAY[$1::int], 14),
           (2, 'UUSD', false, ARRAY[$1::int], 1),
           (3, 'UETH', false, ARRAY[$1::int], 4),
           (5, 'UUSD', false, ARRAY[$2::int], 10)`,
        [CHAIN_A, CHAIN_B],
      );
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n);
      setThreshold(world.rpc, LAUNCHER_B, UUSD, 20n);

      // Round 1: first observation stores the state and normalizes progress.
      let result = await world.run();
      expect(result).toEqual({ scanned: 0, written: 0 });
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_B, u_asset: 'UUSD', min_total_fund: '20' },
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: '20' },
      ]);
      const progressOf1 = async (verseId: string): Promise<string | null> => {
        const { rows } = await pool.query<{ progress_sort: string | null }>(
          'SELECT progress_sort::text FROM verse_metrics WHERE verse_id = $1 AND chain_id = $2',
          [verseId, CHAIN_A],
        );
        return rows[0]?.progress_sort ?? null;
      };
      const markerAt = async (chainId: number): Promise<number> => {
        const { rows } = await pool.query<{ observed_at: Date | null }>(
          "SELECT observed_at FROM threshold_state WHERE chain_id = $1 AND u_asset = 'UUSD'",
          [chainId],
        );
        return rows[0]?.observed_at?.getTime() ?? Number.NaN;
      };
      expect(await progressOf1('1')).toBe('50.000000'); // max(10, 4) / 20 × 100
      expect(await progressOf1('2')).toBe('5.000000');
      expect(await progressOf1('3')).toBe('3.000000'); // (A, UETH) untouched: threshold not configured
      // Park both markers on one fixed instant: round 2 is judged against that constant,
      // never against an earlier wall-clock reading (this host's clock steps backwards).
      const parkedAt = Date.UTC(2000, 0, 1);
      await pool.query("UPDATE threshold_state SET observed_at = '2000-01-01T00:00:00Z'");

      // Round 2: only chain A's threshold changes.
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 25n);
      await world.run();
      expect(await progressOf1('1')).toBe('40.000000'); // max(10,4) / 25 × 100
      expect(await progressOf1('2')).toBe('4.000000');
      // The changed chain's marker is rewritten; the unchanged chain's is left alone —
      // an already-synced threshold skips its batch instead of recomputing the same values.
      expect(await markerAt(CHAIN_A)).toBeGreaterThan(parkedAt);
      expect(await markerAt(CHAIN_B)).toBe(parkedAt);
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_B, u_asset: 'UUSD', min_total_fund: '20' },
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: '25' },
      ]);
      const { rows: chainB } = await pool.query<{ progress_sort: string | null }>(
        'SELECT progress_sort::text FROM verse_metrics WHERE chain_id = $1 AND verse_id = 5',
        [CHAIN_B],
      );
      expect(chainB[0]?.progress_sort).toBe('25.000000'); // max(5,5) / 20 × 100, set in round 1, untouched in round 2

      // Round 3: a threshold of 3 exercises the truncation at 6 decimals (1/3).
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 3n);
      await world.run();
      expect(await progressOf1('1')).toBe('333.333333'); // 10 / 3 × 100 truncated
      expect(await progressOf1('2')).toBe('33.333333');
    } finally {
      await world.pool.end();
    }
  });

  it('a threshold batch saturates progress at numeric(18,6) max instead of failing', async () => {
    const world = await setupWorld();
    try {
      // threshold 1 raw unit: 1e10 raised is 1e12% — one past the column max.
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage, genesis_raised, leverage_interest, preorder_raised, progress_sort)
         VALUES (7, $1::int, 'genesis', 10000000000, 0, 0, NULL)`,
        [CHAIN_A],
      );
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset)
         VALUES (7, 'UUSD', false, ARRAY[$1::int], 10000000000)`,
        [CHAIN_A],
      );
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 1n);
      await world.run();
      const { rows } = await pool.query<{ progress_sort: string | null }>(
        'SELECT progress_sort::text FROM verse_metrics WHERE verse_id = 7 AND chain_id = $1',
        [CHAIN_A],
      );
      expect(rows[0]?.progress_sort).toBe('999999999999.999999');
      // The page succeeded, so the marker is synced and the next round does not retry it.
      const markers = await pool.query(
        "SELECT 1 FROM threshold_state WHERE chain_id = $1 AND u_asset = 'UUSD'",
        [CHAIN_A],
      );
      expect(markers.rowCount).toBe(1);
    } finally {
      await world.pool.end();
    }
  });

  it('a failed threshold batch stays unsynced and the next round retries even after a revert', async () => {
    // One Graph verse proves the per-combo catch does not skip the scan. Its
    // legs stay in base units to match the seeded rows and the base threshold.
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 2000n,
        ts: 1_700_000_200n,
        normal: 10n,
        holders: 3,
        landed: [CHAIN_A],
      }),
    ]);
    try {
      // Two pages at the production 1,000-row bound: verse 1001 is the first
      // row of the second page.
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage, genesis_raised, leverage_interest, preorder_raised, progress_sort)
         SELECT g, $1::int, 'genesis', 10, 0, 0, 0 FROM generate_series(1, 1001) AS g`,
        [CHAIN_A],
      );
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset)
         SELECT g, 'UUSD', false, ARRAY[$1::int], 10 FROM generate_series(1, 1001) AS g`,
        [CHAIN_A],
      );
      const progressOf = async (verseId: number): Promise<string | null> => {
        const { rows } = await pool.query<{ progress_sort: string | null }>(
          'SELECT progress_sort::text FROM verse_metrics WHERE verse_id = $1 AND chain_id = $2',
          [verseId, CHAIN_A],
        );
        return rows[0]?.progress_sort ?? null;
      };
      // Keep the 1,001-row page from waiting on the shared 2,000 rows/s limiter.
      world.deps.writeRate = 1_000_000;

      // Establish the pre-change marker and values.
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n);
      await world.run();
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: '20' },
      ]);
      expect(await progressOf(1)).toBe('50.000000');
      expect(await progressOf(1001)).toBe('50.000000');

      // Fail the second page: the first page commits, the marker stays pending.
      await pool.query('DROP TRIGGER IF EXISTS fail_f025_threshold_batch ON verse_metrics');
      await pool.query('DROP FUNCTION IF EXISTS fail_f025_threshold_batch()');
      await pool.query(`
        CREATE FUNCTION fail_f025_threshold_batch() RETURNS trigger AS $$
        BEGIN
          IF NEW.verse_id = 1001 THEN
            RAISE EXCEPTION 'injected threshold batch failure';
          END IF;
          RETURN NEW;
        END;
        $$ LANGUAGE plpgsql`);
      await pool.query(
        'CREATE TRIGGER fail_f025_threshold_batch BEFORE UPDATE ON verse_metrics FOR EACH ROW EXECUTE FUNCTION fail_f025_threshold_batch()',
      );
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 30n);
      const failed = await world.run();
      // The failed combo did not skip the scan of the Graph verse.
      expect(failed).toEqual({ scanned: 1, written: 1 });
      expect(await thresholdRows(pool)).toEqual([]);
      expect(await progressOf(1)).toBe('33.333333'); // first page applied
      expect(await progressOf(1001)).toBe('50.000000'); // second page failed

      // Revert to the pre-failure value after removing the fault. The marker
      // was deleted before the batch, so the rerun still happens; a kept old
      // marker would match the reverted observation and skip the stale page.
      await pool.query('DROP TRIGGER fail_f025_threshold_batch ON verse_metrics');
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n);
      await world.run();
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: '20' },
      ]);
      expect(await progressOf(1)).toBe('50.000000');
      expect(await progressOf(1001)).toBe('50.000000');
    } finally {
      await pool.query('DROP TRIGGER IF EXISTS fail_f025_threshold_batch ON verse_metrics');
      await pool.query('DROP FUNCTION IF EXISTS fail_f025_threshold_batch()');
      await world.pool.end();
    }
  });

  it('a zero threshold writes NULL progress for the whole combo', async () => {
    const world = await setupWorld();
    try {
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage, genesis_raised, leverage_interest, preorder_raised, progress_sort)
         VALUES (1, $1::int, 'genesis', 10, 0, 0, 50), (2, $1::int, 'genesis', 4, 0, 0, 20)`,
        [CHAIN_A],
      );
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset)
         VALUES (1, 'UUSD', false, ARRAY[$1::int], 10), (2, 'UUSD', false, ARRAY[$1::int], 4)`,
        [CHAIN_A],
      );
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 0n);
      await world.run();
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: '0' },
      ]);
      const { rows } = await pool.query<{ progress_sort: string | null }>(
        'SELECT progress_sort::text FROM verse_metrics WHERE chain_id = $1 ORDER BY verse_id',
        [CHAIN_A],
      );
      expect(rows.map((row) => row.progress_sort)).toEqual([null, null]);

      // Stored '0' matches the observation, so the next round skips the batch.
      await world.run();
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: '0' },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('applyThresholdChanges=false defers the combo to the timed lane', async () => {
    const world = await setupWorld();
    try {
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage, genesis_raised, leverage_interest, preorder_raised, progress_sort)
         VALUES (1, $1::int, 'genesis', 10, 0, 0, 0)`,
        [CHAIN_A],
      );
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset)
         VALUES (1, 'UUSD', false, ARRAY[$1::int], 10)`,
        [CHAIN_A],
      );
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n);

      const deferred = await runStructureLane({ ...world.deps, applyThresholdChanges: false });
      expect(deferred).toEqual({ scanned: 0, written: 0 });
      expect(await thresholdRows(pool)).toEqual([]);
      const readProgress = async (): Promise<string | null> => {
        const { rows } = await pool.query<{ progress_sort: string | null }>(
          'SELECT progress_sort::text FROM verse_metrics WHERE verse_id = 1 AND chain_id = $1',
          [CHAIN_A],
        );
        return rows[0]?.progress_sort ?? null;
      };
      expect(await readProgress()).toBe('0.000000');

      // The timed lane applies it with the default flag.
      await world.run();
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: '20' },
      ]);
      expect(await readProgress()).toBe('50.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('a deferred request keeps the applied threshold when the live value moves and reverts', async () => {
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 1n,
        ts: 1_700_000_100n,
        normal: 10n * E18,
        holders: 3,
        landed: [CHAIN_A],
      }),
    ]);
    try {
      const readProgress = async (): Promise<string | null> => {
        const { rows } = await pool.query<{ progress_sort: string | null }>(
          'SELECT progress_sort::text FROM verse_metrics WHERE verse_id = 1 AND chain_id = $1',
          [CHAIN_A],
        );
        return rows[0]?.progress_sort ?? null;
      };
      // Establish the applied marker (20e18) and the row.
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
      await world.run();
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: (20n * E18).toString() },
      ]);
      expect(await readProgress()).toBe('50.000000');

      // A request does not publish threshold-derived progress: the applied
      // 20e18 stays until the timed lane sweeps the combo, so a request write
      // can never land after that batch with an older value.
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 30n * E18);
      await runStructureLane({ ...world.deps, applyThresholdChanges: false });
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: (20n * E18).toString() },
      ]);
      expect(await readProgress()).toBe('50.000000'); // not 33.333333

      // Revert before the timed lane sweeps: the row is still consistent.
      world.graphA.rows = [];
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
      await world.run();
      expect(await readProgress()).toBe('50.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('skips the round when threshold_state cannot be read', async () => {
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 1n,
        ts: 1_700_000_100n,
        normal: 10n * E18,
        holders: 3,
        landed: [CHAIN_A],
      }),
    ]);
    try {
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
      const worldPool = world.deps.pool;
      const originalQuery = worldPool.query.bind(worldPool);
      let failed = false;
      worldPool.query = (async (text: string, params?: unknown[]) => {
        if (!failed && text.includes('FROM threshold_state')) {
          failed = true;
          throw new Error('injected threshold_state read failure');
        }
        return originalQuery(text as never, params as never);
      }) as typeof worldPool.query;

      // The round aborts before drain/scan, so no writes use an unknown
      // threshold; the worker records the lane error for this round.
      await expect(world.run()).rejects.toThrow('injected threshold_state read failure');
      expect(await metricsCount(pool)).toBe(0);
      expect(await thresholdRows(pool)).toEqual([]);

      // The next round with a healthy read catches up.
      worldPool.query = originalQuery as typeof worldPool.query;
      await world.run();
      expect(await metricsCount(pool)).toBe(1);
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: (20n * E18).toString() },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('falls back to the applied marker when the threshold multicall fails', async () => {
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 2000n,
        ts: 1_700_000_200n,
        normal: 10n * E18,
        holders: 3,
        landed: [CHAIN_A],
      }),
    ]);
    try {
      const readProgress = async (): Promise<string | null> => {
        const { rows } = await pool.query<{ progress_sort: string | null }>(
          'SELECT progress_sort::text FROM verse_metrics WHERE verse_id = 2000 AND chain_id = $1',
          [CHAIN_A],
        );
        return rows[0]?.progress_sort ?? null;
      };
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
      await world.run();
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: (20n * E18).toString() },
      ]);
      expect(await readProgress()).toBe('50.000000');

      // The legs move while the chain-level threshold read is down: the applied
      // marker value (20e18) keeps the row consistent instead of nulling it.
      world.graphA.rows = [
        fakeVerse({
          chainId: CHAIN_A,
          verseId: 2000n,
          ts: 1_700_000_200n,
          normal: 20n * E18,
          holders: 3,
          landed: [CHAIN_A],
        }),
      ];
      const originalRead = world.deps.ports.readThresholds.bind(world.deps.ports);
      let failed = false;
      world.deps.ports.readThresholds = async (chainId: number) => {
        if (!failed && chainId === CHAIN_A) {
          failed = true;
          throw new Error('injected multicall failure');
        }
        return originalRead(chainId);
      };
      await world.run();
      expect(await readProgress()).toBe('100.000000'); // 20e18 / applied 20e18 × 100
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: (20n * E18).toString() },
      ]);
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
});

afterEach(async () => {
  await Promise.all(openServers.splice(0).map((server) => server.close()));
});
