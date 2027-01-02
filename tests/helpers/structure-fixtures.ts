// Structure lane contract: real Postgres rows behind fake Graph HTTP ports
// (node:http on 127.0.0.1) and a fake JSON-RPC port behind the REAL viem
// multicall client — no outbound network. Money-path numerics round-trip as
// strings -> BigInt; only integer counters pass through Number, matching the
// derive-layer contract.
import { createServer, type Server } from 'node:http';
import { readFileSync } from 'node:fs';

import { pino } from 'pino';
import { Pool } from 'pg';
import {
  decodeFunctionData,
  encodeFunctionResult,
  erc20Abi,
  multicall3Abi,
  type Abi,
  type Address,
} from 'viem';

import { loadConfig } from '../../src/config.ts';
import { createDirtyStore } from '../../src/ingest/dirty.ts';
import { createGraphReader } from '../../src/ingest/graph.ts';
import { createWatermarkStore } from '../../src/ingest/watermark.ts';
import {
  createViemStructurePorts,
  fundMetaAbi,
  memeverseViewAbi,
  runStructureLane,
  type StructureLaneDeps,
  type StructureLaneResult,
} from '../../src/lanes/structure.ts';
import { keysetPage, pickRequested } from './graph.ts';

export const CHAIN_A = 421614;
export const CHAIN_B = 84532;
export const CHAIN_C = 11155111;
// Follow config/chains.json (loadConfig reads the same file) so fixtures never drift from it.
export const chainsJson = JSON.parse(
  readFileSync(new URL('../../config/chains.json', import.meta.url), 'utf8'),
) as {
  chains: Record<
    string,
    {
      treasuryWhitelist: { symbol: string; address: string }[];
      contracts: Record<string, string>;
    }
  >;
};
export const whitelistAddr = (chainId: number, symbol: string): string =>
  chainsJson.chains[String(chainId)].treasuryWhitelist
    .find((t) => t.symbol === symbol)!
    .address.toLowerCase();
export const UUSD = whitelistAddr(CHAIN_A, 'UUSD') as Address;
export const UETH = whitelistAddr(CHAIN_A, 'UETH') as Address;
// Synthetic per-chain launcher keys for the fake RPC stubs. NOT config values: the real
// launcher is CREATE3-identical on all chains, which would collapse the per-chain stub
// discrimination these tests rely on.
export const LAUNCHER_A = '0xa496ee49885648ac2b42162a37f3df002be41702';
export const LAUNCHER_B = '0x965a10b7b6e937921a4f0e2acda4c56ab30f3086';
export const MEMECOIN_V7 = '0x0000000000000000000000000000000000000007';
export const MEMECOIN_V9 = '0x0000000000000000000000000000000000000009';
export const MULTICALL3 = '0xca11bde05977b3631167028862be2a173976ca11';
export const E18 = 10n ** 18n;
export const silentLogger = pino({ enabled: false });

// ---------------------------------------------------------------------------
// Fake Graph port (one per chain)
// ---------------------------------------------------------------------------

/** One Verse entity exactly as graph-node serializes it (BigInt -> string). */
export type FakeVerse = {
  id: string;
  chainId: number;
  verseId: string;
  uAsset: string;
  stage: string;
  flashGenesis: boolean;
  totalGenesisFunds: string;
  totalLeveragedInterest: string;
  totalCreditInterest: string;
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

type GraphMode =
  | 'ok'
  | 'probe-error'
  | 'probe-zeros'
  | 'probe-no-debt'
  | 'probe-no-credit'
  | 'all-error';

export function fakeVerse(p: {
  chainId: number;
  verseId: bigint;
  ts: bigint;
  uAsset?: string;
  stage?: string;
  flash?: boolean;
  normal?: bigint;
  leverage?: bigint;
  /** GenesisCredit-funded slice of leverage interest; defaults to 0. */
  credit?: bigint;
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
    totalCreditInterest: (p.credit ?? 0n).toString(),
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

export class FakeGraph {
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
    if (this.mode === 'all-error') {
      return { errors: [{ message: 'fake graph unavailable' }] };
    }
    if (query.includes('IndexerReadiness')) {
      if (this.mode === 'probe-error') {
        return { errors: [{ message: 'Cannot query field `lastActivityAt` on type `Verse`' }] };
      }
      if (this.mode === 'probe-no-debt') {
        // An indexer that does not expose Verse.totalLeveragedDebt.
        return { errors: [{ message: 'Cannot query field `totalLeveragedDebt` on type `Verse`' }] };
      }
      if (this.mode === 'probe-no-credit') {
        // An indexer that does not expose Verse.totalCreditInterest.
        return {
          errors: [{ message: 'Cannot query field `totalCreditInterest` on type `Verse`' }],
        };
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

export class FakeRpc {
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

export function encodeAny(abi: Abi, functionName: string, result: unknown): `0x${string}` {
  return encodeFunctionResult({
    abi,
    functionName,
    result,
  } as unknown as Parameters<typeof encodeFunctionResult>[0]);
}

// ---------------------------------------------------------------------------
// World assembly: pools, migrations, lane deps
// ---------------------------------------------------------------------------

export const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

export type World = {
  pool: Pool;
  graphA: FakeGraph;
  graphB: FakeGraph;
  graphC: FakeGraph;
  rpc: FakeRpc;
  deps: StructureLaneDeps;
  run: () => Promise<StructureLaneResult>;
};

export const openServers: Array<{ close: () => Promise<void> }> = [];

export async function setupWorld(rowsA: FakeVerse[] = [], rowsB: FakeVerse[] = []): Promise<World> {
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
  credit_interest: string;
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

export async function metricsRow(
  pool: Pool,
  verseId: bigint,
  chainId: number,
): Promise<MetricsRow | undefined> {
  const { rows } = await pool.query<MetricsRow>(
    `SELECT m.verse_id::text AS verse_id, m.chain_id, m.stage,
            t.raise_asset, t.flash_genesis, t.landed_chain_ids,
            m.created_at, m.genesis_raised, m.leverage_interest, m.credit_interest, m.leverage_debt, m.preorder_raised,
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

export const epochOf = (date: Date | null): number | null =>
  date === null ? null : Math.floor(date.getTime() / 1000);

export type DirtyRow = {
  chain_id: number;
  verse_id: string;
  lane: string;
  attempts: number;
  last_error: string | null;
};

export async function dirtyRows(pool: Pool): Promise<DirtyRow[]> {
  const { rows } = await pool.query<DirtyRow>(
    'SELECT chain_id, verse_id::text AS verse_id, lane, attempts, last_error FROM dirty ORDER BY lane, dirty.chain_id, dirty.verse_id',
  );
  return rows;
}

export async function waitFor(predicate: () => Promise<boolean>, timeoutMs = 6_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error('condition not reached before the deadline');
}

type ThresholdRow = { chain_id: number; u_asset: string; min_total_fund: string | null };

export async function thresholdRows(pool: Pool): Promise<ThresholdRow[]> {
  const { rows } = await pool.query<ThresholdRow>(
    'SELECT chain_id, u_asset, min_total_fund::text AS min_total_fund FROM threshold_state ORDER BY chain_id, u_asset',
  );
  return rows;
}

export async function metricsCount(pool: Pool): Promise<number> {
  const { rows } = await pool.query<{ count: string }>(
    'SELECT count(*)::text AS count FROM verse_metrics',
  );
  return Number(rows[0]?.count ?? '0');
}

export async function syncStateCount(pool: Pool): Promise<number> {
  const { rows } = await pool.query<{ count: string }>(
    'SELECT count(*)::text AS count FROM sync_state',
  );
  return Number(rows[0]?.count ?? '0');
}

export function setThreshold(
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
