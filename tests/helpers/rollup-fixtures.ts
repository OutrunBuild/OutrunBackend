// Rollup lane contract: real Postgres tables behind fake Graph HTTP ports
// (node:http on 127.0.0.1) serving the three rollup documents — hour volume
// buckets, the verse→yield-vault map, and the daily vault rate samples. The
// clock is injected so the 25-hour retention window and the 7-day APR window
// can be advanced without waiting. Numeric values round-trip as strings ->
// BigInt; nothing on the money path touches Number.
import { createServer, type Server } from 'node:http';

import { pino } from 'pino';
import { Pool } from 'pg';

import { loadConfig } from '../../src/config.ts';
import {
  createRollupGraphReader,
  runRollupLane,
  type RollupLaneDeps,
  type RollupLaneResult,
} from '../../src/lanes/rollup.ts';

export const CHAIN_A = 421614;
export const CHAIN_B = 84532;
export const CHAIN_C = 11155111;
export const NOW = 1_760_000_000n; // arbitrary fixed epoch, deliberately not hour-aligned
export const MINUTE = 60n;
export const HOUR = 3600n;
export const DAY = 86400n;
export const E18 = 10n ** 18n;
export const silentLogger = pino({ enabled: false });

export const VAULT_1 = '0x00000000000000000000000000000000000000a1';
export const VAULT_2 = '0x00000000000000000000000000000000000000a2';
export const VAULT_3 = '0x00000000000000000000000000000000000000a3';
export const VAULT_4 = '0x00000000000000000000000000000000000000a4';

// ---------------------------------------------------------------------------
// Fake Graph port (one per chain): hour keyset, vault keyset, verse-by-vault map
// ---------------------------------------------------------------------------

export type FakeHour = {
  id: string;
  chainId: number;
  verseId: string;
  hourStart: string;
  volumeUAsset: string;
};

export type FakeVaultedVerse = { id: string; chainId: number; verseId: string; yieldVault: string };

export type FakeVault = {
  id: string;
  chainId: number;
  vault: string;
  deployedAt: string;
  lastRate: string;
  lastRateAt: string;
  startRate7d: string;
};

export type RecordedRequest = { query: string; variables: Record<string, unknown> };

export function page<T extends { id: string }>(
  rows: T[],
  variables: Record<string, unknown>,
  keep: (row: T) => boolean,
): T[] {
  const afterId = String(variables.afterId ?? '');
  const first = Number(variables.first);
  return rows
    .filter((row) => keep(row) && row.id > afterId)
    .sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0))
    .slice(0, first);
}

export class FakeRollupGraph {
  readonly url: string;
  readonly requests: RecordedRequest[] = [];
  hours: FakeHour[] = [];
  vaultedVerses: FakeVaultedVerse[] = [];
  vaults: FakeVault[] = [];
  failVaultReads = false;
  failVerseMap = false;
  /** Simulate a subgraph that reports indexing errors in `_meta`. */
  hasIndexingErrors = false;
  /**
   * Latest indexed block time; rows newer than this are not visible yet (the
   * whole row is hidden, which is a simplification of an unindexed accrual).
   * null = the response carries no `_meta` head.
   */
  headTimestamp: bigint | null = NOW + 3_650n * DAY;
  /** Wire the head as a BigInt string, as a self-hosted indexer may. */
  headTimestampAsString = false;

  private readonly server: Server;

  private constructor(server: Server, url: string) {
    this.server = server;
    this.url = url;
  }

  static async start(): Promise<FakeRollupGraph> {
    let graph: FakeRollupGraph | undefined;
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
        const variables = body.variables ?? {};
        target.requests.push({ query: body.query, variables });
        res.setHeader('content-type', 'application/json');
        res.end(JSON.stringify(target.respond(variables, body.query)));
      });
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const address = server.address();
    if (address === null || typeof address === 'string') {
      throw new Error('fake rollup graph did not return an ephemeral port');
    }
    graph = new FakeRollupGraph(server, `http://127.0.0.1:${address.port}/graphql`);
    return graph;
  }

  private respond(variables: Record<string, unknown>, query: string): unknown {
    if (query.includes('verseHourDatas')) {
      const since = BigInt(String(variables.since));
      return {
        data: {
          verseHourDatas: page(this.hours, variables, (row) => BigInt(row.hourStart) >= since),
        },
      };
    }
    if (query.includes('vaults(')) {
      if (this.failVaultReads) {
        return { errors: [{ message: 'fake rollup graph: vault read failed' }] };
      }
      const since = variables.since === undefined ? null : BigInt(String(variables.since));
      const head = this.headTimestamp;
      return {
        data: {
          vaults: page(
            this.vaults,
            variables,
            (row) =>
              (head === null || BigInt(row.lastRateAt) <= head) &&
              (since === null || BigInt(row.lastRateAt) >= since),
          ),
          ...(head === null
            ? {}
            : {
                _meta: {
                  block: {
                    timestamp: this.headTimestampAsString ? head.toString() : Number(head),
                  },
                  hasIndexingErrors: this.hasIndexingErrors,
                },
              }),
        },
      };
    }
    if (query.includes('yieldVault_in')) {
      if (this.failVerseMap) {
        return { errors: [{ message: 'fake rollup graph: verse map read failed' }] };
      }
      const wanted = new Set(
        ((variables.vaults as string[] | undefined) ?? []).map((vault) => vault.toLowerCase()),
      );
      return {
        data: {
          verses: this.vaultedVerses.filter((row) => wanted.has(row.yieldVault.toLowerCase())),
        },
      };
    }
    return { errors: [{ message: `fake rollup graph: unexpected query ${query}` }] };
  }

  async close(): Promise<void> {
    await new Promise<void>((resolve, reject) =>
      this.server.close((error) => (error === undefined ? resolve() : reject(error))),
    );
  }
}

// ---------------------------------------------------------------------------
// World assembly: migrations, lane deps, clock, row readers
// ---------------------------------------------------------------------------

export const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

export type Clock = { now: bigint };

export type World = {
  pool: Pool;
  graphA: FakeRollupGraph;
  graphB: FakeRollupGraph;
  graphC: FakeRollupGraph;
  clock: Clock;
  deps: RollupLaneDeps;
  run: () => Promise<RollupLaneResult>;
};

export const openServers: Array<{ close: () => Promise<void> }> = [];

export async function setupWorld(startAt: bigint = NOW): Promise<World> {
  const graphA = await FakeRollupGraph.start();
  const graphB = await FakeRollupGraph.start();
  const graphC = await FakeRollupGraph.start();
  openServers.push(graphA, graphB, graphC);

  const pool = new Pool({ connectionString: databaseUrl });
  const config = loadConfig({
    DATABASE_URL: databaseUrl,
    RECOMPUTE_TOKEN: 'test-token',
    SUBGRAPH_URL_421614: graphA.url,
    SUBGRAPH_URL_84532: graphB.url,
    SUBGRAPH_URL_11155111: graphC.url,
  });
  const clock: Clock = { now: startAt };
  const deps: RollupLaneDeps = {
    pool,
    config,
    reader: createRollupGraphReader(config),
    logger: silentLogger,
    writeRate: 100_000, // keep tests fast; pacing has its own lane
    clock: () => clock.now,
  };
  return { pool, graphA, graphB, graphC, clock, deps, run: () => runRollupLane(deps) };
}

export type MetricRow = { volume_uasset_24h: string | null; staking_apr: string | null };

export async function metricRow(
  pool: Pool,
  verseId: bigint,
  chainId: number,
): Promise<MetricRow | undefined> {
  const { rows } = await pool.query<MetricRow>(
    `SELECT t.volume_uasset_24h::text AS volume_uasset_24h, t.staking_apr::text AS staking_apr
     FROM verse_metrics m
     JOIN verse_totals t ON t.verse_id = m.verse_id
     WHERE m.verse_id = $1::numeric AND m.chain_id = $2`,
    [verseId.toString(), chainId],
  );
  return rows[0];
}

export async function seedVerse(
  pool: Pool,
  p: {
    verseId: bigint;
    chainId: number;
    landed: number[];
    volume?: string | null;
    apr?: string | null;
  },
): Promise<void> {
  await pool.query(
    `INSERT INTO verse_metrics (verse_id, chain_id, stage)
     VALUES ($1::numeric, $2, 'locked')`,
    [p.verseId.toString(), p.chainId],
  );
  await pool.query(
    `INSERT INTO verse_totals (
       verse_id, raise_asset, flash_genesis, landed_chain_ids, volume_uasset_24h, staking_apr)
     VALUES ($1::numeric, 'UUSD', false, $2::int[], $3::numeric, $4::numeric)
     ON CONFLICT (verse_id) DO UPDATE SET
       landed_chain_ids = (
         SELECT ARRAY(SELECT DISTINCT u FROM unnest(verse_totals.landed_chain_ids || EXCLUDED.landed_chain_ids) AS u ORDER BY u)
       ),
       volume_uasset_24h = COALESCE(EXCLUDED.volume_uasset_24h, verse_totals.volume_uasset_24h),
       staking_apr = COALESCE(EXCLUDED.staking_apr, verse_totals.staking_apr)`,
    [p.verseId.toString(), p.landed, p.volume ?? null, p.apr ?? null],
  );
}

export function bucket(
  chainId: number,
  verseId: bigint,
  hourStart: bigint,
  volume: bigint,
): FakeHour {
  return {
    id: `${chainId}-${verseId.toString()}-${hourStart.toString()}`,
    chainId,
    verseId: verseId.toString(),
    hourStart: hourStart.toString(),
    volumeUAsset: volume.toString(),
  };
}

export function vaulted(chainId: number, verseId: bigint, vault: string): FakeVaultedVerse {
  return {
    id: `${chainId}-${verseId.toString()}`,
    chainId,
    verseId: verseId.toString(),
    yieldVault: vault,
  };
}

export function vaultRow(p: {
  chainId: number;
  vault: string;
  deployedAt: bigint;
  lastRateAt: bigint;
  lastRate?: bigint;
  startRate7d?: bigint;
}): FakeVault {
  return {
    id: `${p.chainId}-${p.vault.toLowerCase()}`,
    chainId: p.chainId,
    vault: p.vault.toLowerCase(),
    deployedAt: p.deployedAt.toString(),
    lastRate: (p.lastRate ?? 1_050n * 10n ** 15n).toString(),
    lastRateAt: p.lastRateAt.toString(),
    startRate7d: (p.startRate7d ?? E18).toString(),
  };
}

export async function seedBucket(
  pool: Pool,
  p: { verseId: bigint; chainId: number; hourStart: bigint; volume: bigint },
): Promise<void> {
  await pool.query(
    `INSERT INTO verse_volume_hour (verse_id, chain_id, hour_start, volume_uasset)
     VALUES ($1::numeric, $2, TIMESTAMPTZ 'epoch' + $3::bigint * INTERVAL '1 second', $4::numeric)`,
    [p.verseId.toString(), p.chainId, p.hourStart.toString(), p.volume.toString()],
  );
}

export async function bucketHours(pool: Pool): Promise<string[]> {
  const { rows } = await pool.query<{ hour_start: string }>(
    `SELECT EXTRACT(EPOCH FROM hour_start)::bigint::text AS hour_start
     FROM verse_volume_hour ORDER BY hour_start`,
  );
  return rows.map((row) => row.hour_start);
}
