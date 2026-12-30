// Price lane contract: real Postgres rows behind fake Graph HTTP ports
// (node:http on 127.0.0.1) serving the two price-lane documents — the rolling
// VerseHourData window and the main-pool batch read. Money-path numerics
// round-trip as strings -> BigInt; nothing on the money path touches Number.
import { createServer, type Server } from 'node:http';
import { readFileSync } from 'node:fs';

import { pino } from 'pino';
import { Pool } from 'pg';

import { loadConfig } from '../../src/config.ts';
import { createDirtyStore } from '../../src/ingest/dirty.ts';
import {
  createPriceGraphReader,
  runPriceLane,
  type PriceLaneDeps,
  type PriceLaneResult,
} from '../../src/lanes/price.ts';

export const CHAIN_A = 421614;
export const CHAIN_B = 84532;
export const CHAIN_C = 11155111;
// Follow config/chains.json (loadConfig reads the same file) so fixtures never drift from it.
export const UUSD = (
  JSON.parse(readFileSync(new URL('../../config/chains.json', import.meta.url), 'utf8')) as {
    chains: Record<string, { treasuryWhitelist: { symbol: string; address: string }[] }>;
  }
).chains[String(CHAIN_A)].treasuryWhitelist
  .find((t) => t.symbol === 'UUSD')!
  .address.toLowerCase();
export const MEMECOIN = '0x00000000000000000000000000000000000000aa';
export const OTHER_A = '0x00000000000000000000000000000000000000b1';
export const OTHER_B = '0x00000000000000000000000000000000000000b2';
export const E18 = 10n ** 18n;
export const Q96 = 1n << 96n; // sqrt price 1.0
export const Q97 = 1n << 97n; // sqrt price 4.0 (sqrtPriceX96² = 4 × 2^192)
export const silentLogger = pino({ enabled: false });

// ---------------------------------------------------------------------------
// Fake Graph port (one per chain): rolling-hour keyset + main-pool batch reads
// ---------------------------------------------------------------------------

export type FakeHour = {
  id: string;
  chainId: number;
  verseId: string;
  hourStart: string;
  volumeUAsset: string;
};

export type FakePool = {
  id: string;
  chainId: number;
  verseId: string;
  currency0: string;
  currency1: string;
  lastSqrtPriceX96: string | null;
};

export type RecordedRequest = { query: string; variables: Record<string, unknown> };

/** Faithful graph-node semantics for `hourStart_gte` + `hourStart_lt` + `id_gt` + first. */
export function hourKeysetPage(hours: FakeHour[], variables: Record<string, unknown>): FakeHour[] {
  const since = BigInt(String(variables.since));
  const until = variables.until === undefined ? null : BigInt(String(variables.until));
  const afterId = String(variables.afterId ?? '');
  const first = Number(variables.first);
  return hours
    .filter(
      (row) =>
        BigInt(row.hourStart) >= since &&
        (until === null || BigInt(row.hourStart) < until) &&
        row.id > afterId,
    )
    .sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0))
    .slice(0, first);
}

export class FakePriceGraph {
  readonly url: string;
  readonly requests: RecordedRequest[] = [];
  hours: FakeHour[] = [];
  pools: FakePool[] = [];
  /** When set, every request answers HTTP 503 (a chain-wide Graph outage). */
  failing = false;

  private readonly server: Server;

  private constructor(server: Server, url: string) {
    this.server = server;
    this.url = url;
  }

  static async start(): Promise<FakePriceGraph> {
    let graph: FakePriceGraph | undefined;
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
        if (target.failing) {
          res.statusCode = 503;
          res.setHeader('content-type', 'application/json');
          res.end(JSON.stringify({ errors: [{ message: 'fake price graph is down' }] }));
          return;
        }
        target.requests.push({ query: body.query, variables: body.variables ?? {} });
        res.setHeader('content-type', 'application/json');
        res.end(JSON.stringify(target.respond(body.variables ?? {}, body.query)));
      });
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const address = server.address();
    if (address === null || typeof address === 'string') {
      throw new Error('fake price graph did not return an ephemeral port');
    }
    graph = new FakePriceGraph(server, `http://127.0.0.1:${address.port}/graphql`);
    return graph;
  }

  private respond(variables: Record<string, unknown>, query: string): unknown {
    if (query.includes('verseHourDatas')) {
      return { data: { verseHourDatas: hourKeysetPage(this.hours, variables) } };
    }
    if (query.includes('verseId_in')) {
      const wanted = (variables.ids as string[]).map((id) => BigInt(id));
      return {
        data: {
          pools: this.pools.filter((pool) => wanted.some((id) => id === BigInt(pool.verseId))),
        },
      };
    }
    return { errors: [{ message: `fake price graph: unexpected query ${query}` }] };
  }

  async close(): Promise<void> {
    await new Promise<void>((resolve, reject) =>
      this.server.close((error) => (error === undefined ? resolve() : reject(error))),
    );
  }
}

// ---------------------------------------------------------------------------
// World assembly: pools, migrations, lane deps
// ---------------------------------------------------------------------------

export const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

export type PriceWorldDeps = PriceLaneDeps & { clock?: () => bigint };

export type World = {
  pool: Pool;
  graphA: FakePriceGraph;
  graphB: FakePriceGraph;
  graphC: FakePriceGraph;
  deps: PriceWorldDeps;
  run: () => Promise<PriceLaneResult>;
};

export const openServers: Array<{ close: () => Promise<void> }> = [];

export async function setupWorld(options: { clock?: () => bigint } = {}): Promise<World> {
  const graphA = await FakePriceGraph.start();
  const graphB = await FakePriceGraph.start();
  const graphC = await FakePriceGraph.start();
  openServers.push(graphA, graphB, graphC);

  const pool = new Pool({ connectionString: databaseUrl });
  const config = loadConfig({
    DATABASE_URL: databaseUrl,
    RECOMPUTE_TOKEN: 'test-token',
    SUBGRAPH_URL_421614: graphA.url,
    SUBGRAPH_URL_84532: graphB.url,
    SUBGRAPH_URL_11155111: graphC.url,
  });
  const deps: PriceWorldDeps = {
    pool,
    config,
    reader: createPriceGraphReader(config),
    dirty: createDirtyStore(pool),
    logger: silentLogger,
    ...(options.clock === undefined ? {} : { clock: options.clock }),
  };
  return { pool, graphA, graphB, graphC, deps, run: () => runPriceLane(deps) };
}

export type MarketRow = {
  local_market_value_uasset: string | null;
  chain_market_cap_uasset: string | null;
  market_cap_uasset: string | null;
};

export async function marketRow(
  pool: Pool,
  verseId: bigint,
  chainId: number,
): Promise<MarketRow | undefined> {
  const { rows } = await pool.query<MarketRow>(
    `SELECT m.local_market_value_uasset::text AS local_market_value_uasset,
            m.chain_market_cap_uasset::text AS chain_market_cap_uasset,
            t.market_cap_uasset::text AS market_cap_uasset
     FROM verse_metrics m
     LEFT JOIN verse_totals t ON t.verse_id = m.verse_id
     WHERE m.verse_id = $1::numeric AND m.chain_id = $2`,
    [verseId.toString(), chainId],
  );
  return rows[0];
}

export type StoredMarket = {
  local: bigint | null;
  chainCap: bigint | null;
  marketCap: bigint | null;
};

export const OLD_UPDATED_AT = '2020-01-01T00:00:00Z';

/** Write the three market columns as a previous round would have left them. */
export async function seedStoredMarket(
  pool: Pool,
  verseId: bigint,
  chainId: number,
  stored: StoredMarket,
): Promise<void> {
  const asNumeric = (value: bigint | null) => (value === null ? null : value.toString());
  await pool.query(
    `UPDATE verse_metrics
     SET local_market_value_uasset = $3::numeric,
         chain_market_cap_uasset = $4::numeric,
         updated_at = $5::timestamptz
     WHERE verse_id = $1::numeric AND chain_id = $2`,
    [
      verseId.toString(),
      chainId,
      asNumeric(stored.local),
      asNumeric(stored.chainCap),
      OLD_UPDATED_AT,
    ],
  );
  await pool.query(
    `UPDATE verse_totals
     SET market_cap_uasset = $2::numeric, updated_at = $3::timestamptz
     WHERE verse_id = $1::numeric`,
    [verseId.toString(), asNumeric(stored.marketCap), OLD_UPDATED_AT],
  );
}

export async function updatedAtOf(
  pool: Pool,
  verseId: bigint,
  chainId: number,
): Promise<string | undefined> {
  const { rows } = await pool.query<{ updated_at: string }>(
    `SELECT updated_at::text AS updated_at FROM verse_metrics
     WHERE verse_id = $1::numeric AND chain_id = $2`,
    [verseId.toString(), chainId],
  );
  return rows[0]?.updated_at;
}

export async function seedVerse(
  pool: Pool,
  p: {
    verseId: bigint;
    chainId: number;
    stage: string;
    landed: number[];
    normal?: bigint;
    leverage?: bigint;
    /** Stored leverage_debt; defaults to ten times the leverage, null = unknown. */
    debt?: bigint | null;
    supply?: bigint | null;
  },
): Promise<void> {
  const normal = p.normal ?? 0n;
  const leverage = p.leverage ?? 0n;
  await pool.query(
    `INSERT INTO verse_metrics (
       verse_id, chain_id, stage, genesis_raised, leverage_interest, leverage_debt, local_supply)
     VALUES ($1::numeric, $2, $3, $4::numeric, $5::numeric, $7::numeric, $6::numeric)`,
    [
      p.verseId.toString(),
      p.chainId,
      p.stage,
      normal.toString(),
      leverage.toString(),
      p.supply === null || p.supply === undefined ? null : p.supply.toString(),
      p.debt === null ? null : (p.debt ?? leverage * 10n).toString(),
    ],
  );
  await pool.query(
    `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset)
     VALUES ($1::numeric, 'UUSD', false, $2::int[], $3::numeric)
     ON CONFLICT (verse_id) DO UPDATE SET
       landed_chain_ids = (
         SELECT ARRAY(SELECT DISTINCT u FROM unnest(verse_totals.landed_chain_ids || EXCLUDED.landed_chain_ids) AS u ORDER BY u)
       ),
       size_uasset = verse_totals.size_uasset + EXCLUDED.size_uasset`,
    [p.verseId.toString(), p.landed, (normal + leverage).toString()],
  );
}

export function hour(chainId: number, verseId: bigint, hourStart: bigint): FakeHour {
  return {
    id: `${chainId}-${verseId.toString()}-${hourStart.toString()}`,
    chainId,
    verseId: verseId.toString(),
    hourStart: hourStart.toString(),
    volumeUAsset: '0',
  };
}

/** Main pool with the uAsset on currency0 (memecoin on currency1). */
export function poolUAsset0(chainId: number, verseId: bigint, sqrt: bigint | null): FakePool {
  return {
    id: `${chainId}-pool-${verseId.toString()}`,
    chainId,
    verseId: verseId.toString(),
    currency0: UUSD,
    currency1: MEMECOIN,
    lastSqrtPriceX96: sqrt === null ? null : sqrt.toString(),
  };
}

/** Main pool with the memecoin on currency0 (uAsset on currency1). */
export function poolMemecoin0(chainId: number, verseId: bigint, sqrt: bigint | null): FakePool {
  return {
    id: `${chainId}-pool-${verseId.toString()}`,
    chainId,
    verseId: verseId.toString(),
    currency0: MEMECOIN,
    currency1: UUSD,
    lastSqrtPriceX96: sqrt === null ? null : sqrt.toString(),
  };
}

export type DirtyStateRow = {
  chain_id: number;
  verse_id: string;
  lane: string;
  attempts: number;
  last_error: string | null;
};

export async function dirtyState(pool: Pool): Promise<DirtyStateRow[]> {
  const { rows } = await pool.query<DirtyStateRow>(
    'SELECT chain_id, verse_id::text AS verse_id, lane, attempts, last_error FROM dirty ORDER BY dirty.chain_id, dirty.verse_id',
  );
  return rows;
}

export async function seedDirty(pool: Pool, chainId: number, verseId: bigint): Promise<void> {
  await pool.query(
    `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
     VALUES ($1, $2::numeric, 'price', 0, now())`,
    [chainId, verseId.toString()],
  );
}
