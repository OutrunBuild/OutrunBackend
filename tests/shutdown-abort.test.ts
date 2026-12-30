// A lane round waiting on a subgraph request when the worker stops must not
// sit out the request deadline (a restart is most likely while the subgraph is
// slow or hung): the readers thread the shutdown signal into the request, so
// the round leaves at once with the abort itself as its reason.
import { createServer, type Server } from 'node:http';
import { fileURLToPath } from 'node:url';

import { Pool, type PoolClient } from 'pg';
import { runner } from 'node-pg-migrate';
import { pino } from 'pino';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

import { type Config, loadConfig } from '../src/config.ts';
import { createDatabasePool } from '../src/db.ts';
import { createDirtyStore } from '../src/ingest/dirty.ts';
import {
  createGraphReader,
  executeRaw,
  GraphError,
  type GraphReader,
} from '../src/ingest/graph.ts';
import { beatHeartbeat, createWatermarkStore } from '../src/ingest/watermark.ts';
import { createPriceGraphReader, runPriceLane } from '../src/lanes/price.ts';
import { RECONCILE_START_ID, runReconcile } from '../src/lanes/reconcile.ts';
import {
  createRollupGraphReader,
  runRollupLane,
  type RollupGraphReader,
} from '../src/lanes/rollup.ts';
import { probeIndexerReadiness, runStructureLane } from '../src/lanes/structure.ts';
import { createTreasuryLane, type TreasuryGovernorReader } from '../src/lanes/treasury.ts';
import { createGraphGovernorReader, readChainEntries } from '../src/runtime.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

/** The request deadline; several times longer than an abort may take. */
const REQUEST_TIMEOUT_MS = 3_000;

// A subgraph endpoint that accepts every request and never answers one.
let graph: Server;
let hangingUrl: string;
// A second endpoint: it answers the headers and half a body, then never finishes.
let stalling: Server;
let stallingUrl: string;
let config: Config;

/** The idle RPC ports the lanes read thresholds and supplies through. */
const idlePorts = {
  async readThresholds() {
    return new Map<string, bigint | null>();
  },
  async readTotalSupplies() {
    return new Map<string, bigint | null>();
  },
  async readUAssetDecimals() {
    return new Map<string, number | null>();
  },
};

/** A pool no query ever reaches: the round under test leaves before its first statement. */
const unopenedPool = (): Pool => new Pool({ connectionString: 'postgres://127.0.0.1:1/unused' });

/** Drops whatever the lane wrote to the heartbeat and closes the pool. */
async function closePool(pool: Pool): Promise<void> {
  await pool
    .query(`DELETE FROM service_heartbeat WHERE id IN ('reconcile-start', 'reconcile-lane')`)
    .catch(() => {});
  await pool.end().catch(() => {});
}

/**
 * Wraps a pool so that every statement its checked-out clients send (the long
 * scans) is reported to `onStatement` before it runs.
 */
function poolReportingLongStatements(pool: Pool, onStatement: (sql: string) => void): Pool {
  const reporting = (client: PoolClient): PoolClient =>
    new Proxy(client, {
      get(target, prop) {
        if (prop === 'query') {
          return (text: string | { text: string }, params?: unknown[]) => {
            onStatement(typeof text === 'string' ? text : text.text);
            return target.query(text, params);
          };
        }
        const value: unknown = Reflect.get(target, prop, target);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
  return new Proxy(pool, {
    get(target, prop) {
      if (prop === 'connect') {
        return async () => reporting(await target.connect());
      }
      const value: unknown = Reflect.get(target, prop, target);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}

function configPointingAt(url: string, timeoutMs = REQUEST_TIMEOUT_MS): Config {
  const env: Record<string, string> = {
    DATABASE_URL: 'postgres://unused',
    RECOMPUTE_TOKEN: 'unused',
    GRAPH_REQUEST_TIMEOUT_MS: String(timeoutMs),
  };
  for (const entry of readChainEntries()) env[`SUBGRAPH_URL_${entry.chainId}`] = url;
  return loadConfig(env);
}

/**
 * Abort `controller` once the target server has seen the request and return
 * what `work` settled with: its rejection's value, or its result when it
 * resolved. Work that honours the signal settles long before the request
 * deadline.
 */
async function settledAfterAbort(
  work: Promise<unknown>,
  controller: AbortController,
  arrivedOn: Server,
  event = 'request',
): Promise<unknown> {
  const outcome = work.then(
    (value) => value,
    (error: unknown) => error,
  );
  await new Promise<void>((resolve, reject) => {
    let done = false;
    const onArrival = (): void => {
      if (done) return;
      done = true;
      arrivedOn.off(event, onArrival);
      resolve();
    };
    arrivedOn.once(event, onArrival);
    void outcome.then(() => {
      if (done) return;
      done = true;
      arrivedOn.off(event, onArrival);
      reject(new Error(`work settled before the server saw ${event}`));
    });
  });
  const startedAt = Date.now();
  controller.abort();
  const settled = await outcome;
  expect(Date.now() - startedAt).toBeLessThan(1_000);
  return settled;
}

const listen = async (server: Server): Promise<string> => {
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('no ephemeral port');
  return `http://127.0.0.1:${address.port}/graphql`;
};

const close = async (server: Server): Promise<void> => {
  server.closeAllConnections();
  await new Promise<void>((resolve) => server.close(() => resolve()));
};

beforeAll(async () => {
  graph = createServer(() => {
    // Never respond: giving up is the caller's job.
  });
  hangingUrl = await listen(graph);
  stalling = createServer((_req, res) => {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.write('{"data":');
    stalling.emit('response-started');
  });
  stallingUrl = await listen(stalling);
  config = configPointingAt(hangingUrl);
  // The database-backed describes below own their rows but not their schema: without
  // this, whichever file ran before decides whether service_heartbeat / threshold_state
  // exist (migrations.test tears them down), and the suite passes or fails by file order.
  if (databaseUrl !== '') {
    await runner({
      databaseUrl,
      dir: fileURLToPath(new URL('../migrations', import.meta.url)),
      direction: 'up',
      migrationsTable: 'pgmigrations',
      advisoryLockMode: 'wait',
      log: () => {},
    });
  }
});

afterAll(async () => {
  await close(graph);
  await close(stalling);
});

describe('subgraph readers under a shutdown abort', () => {
  it('executeRaw rejects with the abort itself instead of wrapping it as a request failure', async () => {
    const chainId = config.chains[0] as number;
    const controller = new AbortController();
    const settled = await settledAfterAbort(
      executeRaw(config, chainId, '{ verses { id } }', {}, undefined, controller.signal),
      controller,
      graph,
    );
    expect(settled).toBe(controller.signal.reason);
  });

  it('executeRaw aborts while the body is streaming, with the abort as the reason', async () => {
    const chainId = config.chains[0] as number;
    const stallingConfig = configPointingAt(stallingUrl);
    const controller = new AbortController();
    const settled = await settledAfterAbort(
      executeRaw(stallingConfig, chainId, '{ verses { id } }', {}, undefined, controller.signal),
      controller,
      stalling,
      'response-started',
    );
    expect(settled).toBe(controller.signal.reason);
  });

  it('executeRaw keeps wrapping the request deadline as a subgraph error', async () => {
    const chainId = config.chains[0] as number;
    const address = graph.address();
    if (address === null || typeof address === 'string') throw new Error('no ephemeral port');
    const quick = configPointingAt(`http://127.0.0.1:${address.port}/graphql`, 200);
    const request = executeRaw(quick, chainId, '{ verses { id } }', {});
    await expect(request).rejects.toThrow(GraphError);
    await expect(request).rejects.toThrow(/timed out after 200ms/);
  });

  it('fetchChangedVerses stops the walk at the abort', async () => {
    const chainId = config.chains[0] as number;
    const reader = createGraphReader(config);
    const controller = new AbortController();
    const settled = await settledAfterAbort(
      reader.fetchChangedVerses(chainId, 0n, '', undefined, controller.signal).next(),
      controller,
      graph,
    );
    expect(settled).toBe(controller.signal.reason);
  });

  it('fetchVersesByIds rejects at the abort', async () => {
    const chainId = config.chains[0] as number;
    const reader = createGraphReader(config);
    const controller = new AbortController();
    const settled = await settledAfterAbort(
      reader.fetchVersesByIds(chainId, [1n], controller.signal),
      controller,
      graph,
    );
    expect(settled).toBe(controller.signal.reason);
  });

  it('fetchHourBuckets stops paging at the abort', async () => {
    const chainId = config.chains[0] as number;
    const reader = createPriceGraphReader(config);
    const controller = new AbortController();
    const settled = await settledAfterAbort(
      reader.fetchHourBuckets(chainId, 0n, controller.signal),
      controller,
      graph,
    );
    expect(settled).toBe(controller.signal.reason);
  });

  it('fetchMainPools rejects at the abort', async () => {
    const chainId = config.chains[0] as number;
    const reader = createPriceGraphReader(config);
    const controller = new AbortController();
    const settled = await settledAfterAbort(
      reader.fetchMainPools(chainId, [1n], controller.signal),
      controller,
      graph,
    );
    expect(settled).toBe(controller.signal.reason);
  });
});

describe('price lane under a shutdown abort', () => {
  it('leaves while the rolling-window read is in flight, with the abort as the reason', async () => {
    const pool = unopenedPool();
    const controller = new AbortController();
    try {
      const settled = await settledAfterAbort(
        runPriceLane({
          pool,
          config,
          reader: createPriceGraphReader(config),
          dirty: createDirtyStore(pool),
          signal: controller.signal,
        }),
        controller,
        graph,
      );
      expect(settled).toBe(controller.signal.reason);
    } finally {
      await pool.end().catch(() => {});
    }
  }, 20_000);
});

describe('structure lane under a shutdown abort', () => {
  it('probeIndexerReadiness rejects with the abort instead of reporting an unready indexer', async () => {
    const controller = new AbortController();
    const settled = await settledAfterAbort(
      probeIndexerReadiness(hangingUrl, REQUEST_TIMEOUT_MS, controller.signal),
      controller,
      graph,
    );
    expect(settled).toBe(controller.signal.reason);
  });

  it('probeIndexerReadiness still reports its own deadline as an unready indexer', async () => {
    await expect(probeIndexerReadiness(hangingUrl, 200)).resolves.toMatch(/probe request failed/);
  });

  it('probeIndexerReadiness aborts while the body is streaming, with the abort as the reason', async () => {
    const controller = new AbortController();
    const settled = await settledAfterAbort(
      probeIndexerReadiness(stallingUrl, REQUEST_TIMEOUT_MS, controller.signal),
      controller,
      stalling,
      'response-started',
    );
    expect(settled).toBe(controller.signal.reason);
  });

  it('leaves while the round-start readiness probe is in flight, with the abort as the reason', async () => {
    const pool = unopenedPool();
    const controller = new AbortController();
    try {
      const settled = await settledAfterAbort(
        runStructureLane({
          pool,
          config,
          reader: createGraphReader(config),
          watermark: createWatermarkStore(pool),
          dirty: createDirtyStore(pool),
          ports: idlePorts,
          signal: controller.signal,
        }),
        controller,
        graph,
      );
      expect(settled).toBe(controller.signal.reason);
    } finally {
      await pool.end().catch(() => {});
    }
  }, 20_000);
});

describe('governor reader under a shutdown abort', () => {
  it('resolveGovernors rejects with the abort instead of counting a failed page', async () => {
    const chainId = config.chains[0] as number;
    const controller = new AbortController();
    const settled = await settledAfterAbort(
      createGraphGovernorReader(config).resolveGovernors(chainId, [1n], controller.signal),
      controller,
      graph,
    );
    expect(settled).toBe(controller.signal.reason);
  });
});

describe.skipIf(databaseUrl === '')('rollup lane under a shutdown abort', () => {
  it('leaves while the hour-bucket read is in flight, with the abort as the reason', async () => {
    // An empty table and cursor force the 25h fill, whose Graph read is the
    // hanging request under test.
    const pool = createDatabasePool(databaseUrl);
    await pool.query('TRUNCATE verse_volume_hour, hour_bucket_state');
    const controller = new AbortController();
    try {
      const settled = await settledAfterAbort(
        runRollupLane({
          pool,
          config,
          reader: createRollupGraphReader(config),
          signal: controller.signal,
        }),
        controller,
        graph,
      );
      expect(settled).toBe(controller.signal.reason);
    } finally {
      await pool.end().catch(() => {});
    }
  }, 20_000);

  it('does not start a round at all once the shutdown has begun', async () => {
    const pool = unopenedPool();
    const controller = new AbortController();
    controller.abort();
    try {
      await expect(
        runRollupLane({
          pool,
          config,
          reader: createRollupGraphReader(config),
          signal: controller.signal,
        }),
      ).rejects.toBe(controller.signal.reason);
    } finally {
      await pool.end().catch(() => {});
    }
  });
});

describe.skipIf(databaseUrl === '')('rollup lane state under a shutdown abort', () => {
  it('does not persist the shutdown as an APR failure, and writes no state after the abort', async () => {
    const pool = createDatabasePool(databaseUrl);
    const chainId = config.chains[0] as number;
    const controller = new AbortController();
    const errors: string[] = [];
    const logger = pino(
      { level: 'trace' },
      {
        write(line: string) {
          const record = JSON.parse(line) as { level: number; msg: string };
          if (record.level >= 40) errors.push(record.msg);
        },
      },
    );
    try {
      await pool.query('DELETE FROM rollup_apr_state WHERE chain_id = $1', [chainId]);
      // A due sweep: the swallowed abort would reset this cursor right after it.
      await pool.query(
        `INSERT INTO rollup_apr_state (chain_id, changed_through, swept_at, failures)
         VALUES ($1, $2::bigint, 1, 0)`,
        [chainId, '1700000000'],
      );
      const reader: RollupGraphReader = {
        async fetchHourBuckets() {
          return [];
        },
        async fetchVaultsChangedPage() {
          // The shutdown lands while this page is in flight.
          controller.abort();
          controller.signal.throwIfAborted();
          return { rows: [], headTimestamp: 1_700_000_000n, hasIndexingErrors: false };
        },
        async fetchVaultsPage() {
          return { rows: [], headTimestamp: null, hasIndexingErrors: false };
        },
        async fetchVerseIdsByVault() {
          return new Map<string, bigint>();
        },
      };
      const round = await runRollupLane({
        pool,
        config,
        reader,
        logger,
        clock: () => 1_700_000_000n,
        signal: controller.signal,
      }).then(
        () => undefined,
        (error: unknown) => error,
      );
      expect(round).toBe(controller.signal.reason);
      // A shutdown is not an APR read failure, and nothing may be written after it.
      const { rows } = await pool.query<{ sweep_cursor: string | null; failures: number }>(
        'SELECT sweep_cursor, failures FROM rollup_apr_state WHERE chain_id = $1',
        [chainId],
      );
      expect(rows[0]).toMatchObject({ sweep_cursor: null, failures: 0 });
      expect(errors).not.toContain(
        'rollup lane changed-vault read failed; watermark is not advanced',
      );
    } finally {
      await pool
        .query('DELETE FROM rollup_apr_state WHERE chain_id = $1', [chainId])
        .catch(() => {});
      await pool.end().catch(() => {});
    }
  }, 20_000);
});

describe.skipIf(databaseUrl === '')('treasury lane under a shutdown abort', () => {
  const laneDeps = (pool: Pool, overrides: Record<string, unknown> = {}) => ({
    pool,
    whitelist: {} as Record<number, readonly never[]>,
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
    dirty: createDirtyStore(pool),
    ...overrides,
  });

  it('leaves while the governance-event feed is in flight, with the abort as the reason', async () => {
    const pool = createDatabasePool(databaseUrl);
    const controller = new AbortController();
    try {
      const lane = createTreasuryLane({
        ...laneDeps(pool, {
          events: { reader: createGraphReader(config), chains: config.chains },
        }),
        signal: controller.signal,
      } as Parameters<typeof createTreasuryLane>[0]);
      const settled = await settledAfterAbort(lane.pollEvents(), controller, graph);
      expect(settled).toBe(controller.signal.reason);
    } finally {
      await closePool(pool);
    }
  }, 20_000);

  it('does not open a valuation pass once the shutdown has begun', async () => {
    const pool = unopenedPool();
    const controller = new AbortController();
    controller.abort();
    try {
      const lane = createTreasuryLane({
        ...laneDeps(pool),
        signal: controller.signal,
      } as Parameters<typeof createTreasuryLane>[0]);
      await expect(lane.refreshValuation()).rejects.toBe(controller.signal.reason);
    } finally {
      await pool.end().catch(() => {});
    }
  });
});

describe.skipIf(databaseUrl === '')('reconcile lane under a shutdown abort', () => {
  const governors: TreasuryGovernorReader = {
    async resolveGovernor() {
      return null;
    },
    async resolveGovernors() {
      return { resolved: new Map(), failed: 0 };
    },
  };
  // A subgraph with no verse at all: every walk and read returns at once.
  const emptyGraphReader: GraphReader = {
    async *fetchChangedVerses() {},
    async fetchVersesByIds() {
      return { verses: [], headBlock: 0n };
    },
  };
  const idleHourBuckets = {
    async fetchHourBuckets() {
      return [];
    },
  };
  const startStamp = async (pool: Pool): Promise<number> => {
    const { rows } = await pool.query(`SELECT 1 FROM service_heartbeat WHERE id = $1`, [
      RECONCILE_START_ID,
    ]);
    return rows.length;
  };
  /** Drops whatever the round wrote to the heartbeat and closes the pool. */

  it('leaves while the missing-row walk is in flight, with the abort as the reason, and gives its daily slot back', async () => {
    const pool = createDatabasePool(databaseUrl);
    const controller = new AbortController();
    try {
      const settled = await settledAfterAbort(
        runReconcile({
          pool,
          config,
          reader: createGraphReader(config),
          hourBuckets: idleHourBuckets,
          ports: idlePorts,
          dirty: createDirtyStore(pool),
          governors,
          // The daily self-gate must not skip this round.
          runIntervalMs: 0,
          signal: controller.signal,
        }),
        controller,
        graph,
      );
      expect(settled).toBe(controller.signal.reason);
      // The round never wrote a report. Had its start stamp stayed, the daily
      // self-gate would hold the next round off for a whole interval.
      expect(await startStamp(pool)).toBe(0);
      const next = await runReconcile({
        pool,
        config,
        reader: emptyGraphReader,
        hourBuckets: idleHourBuckets,
        ports: idlePorts,
        dirty: createDirtyStore(pool),
        governors,
      });
      expect(next.skipped).toBeUndefined();
    } finally {
      await closePool(pool);
    }
  }, 20_000);

  it('keeps the finished chains and skips the optional landed-set probe when the shutdown lands in the last one', async () => {
    const pool = createDatabasePool(databaseUrl);
    const controller = new AbortController();
    const statements: string[] = [];
    let omniScans = 0;
    const traced = poolReportingLongStatements(pool, (sql) => {
      statements.push(sql);
      // The omni scan of the last chain: past it no checkpoint remains, so the
      // shutdown lands on work that cannot be cut short any more.
      if (sql.includes('omni_complete') && (omniScans += 1) === config.chains.length) {
        controller.abort();
      }
    });
    try {
      const round = await runReconcile({
        pool: traced,
        config,
        reader: emptyGraphReader,
        hourBuckets: idleHourBuckets,
        ports: idlePorts,
        dirty: createDirtyStore(pool),
        governors,
        runIntervalMs: 0,
        signal: controller.signal,
      });
      // The chains are done: their findings are kept rather than thrown away
      // for a full re-walk on the next start — only the optional probe is dropped.
      expect(round.skipped).toBeUndefined();
      expect(round.landedDivergent).toBeNull();
      expect(statements.some((sql) => sql.includes('AS divergent'))).toBe(false);
      // A completed round keeps its start stamp, as any round does.
      expect(await startStamp(pool)).toBe(1);
    } finally {
      await closePool(pool);
    }
  }, 20_000);

  it('keeps the daily gate for a round that died without a shutdown (a crash leaves its start stamp)', async () => {
    const pool = createDatabasePool(databaseUrl);
    try {
      await beatHeartbeat(pool, { id: RECONCILE_START_ID });
      const next = await runReconcile({
        pool,
        config,
        reader: emptyGraphReader,
        hourBuckets: idleHourBuckets,
        ports: idlePorts,
        dirty: createDirtyStore(pool),
        governors,
      });
      expect(next.skipped).toBe(true);
    } finally {
      await closePool(pool);
    }
  }, 20_000);
});
