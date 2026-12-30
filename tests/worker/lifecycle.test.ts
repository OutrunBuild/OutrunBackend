import { Client, Pool } from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import { loadConfig, type Config } from '../../src/config.ts';
import { health } from '../../src/health.ts';
import { createDirtyStore } from '../../src/ingest/dirty.ts';
import type { GraphReader } from '../../src/ingest/graph.ts';
import { createWatermarkStore } from '../../src/ingest/watermark.ts';
import {
  ADVISORY_LOCK_KEY,
  startWorker,
  stopWithinGrace,
  WorkerBusyError,
  type WorkerDeps,
} from '../../src/worker.ts';
import {
  databaseUrl,
  FakeIndexer,
  createGate,
  waitFor,
  capturingLogger,
  makeBaseDeps,
  lockSessionPidIn,
  lastStatementOfIn,
  terminateLockHolderIn,
  lanesRunning,
} from '../helpers/worker-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('worker main loop: lifecycle', () => {
  let pool: Pool;
  let indexer: FakeIndexer;
  let config: Config;
  const getPool = useDbSuite([
    'verse_metrics',
    'verse_totals',
    'verse_volume_hour',
    'hour_bucket_state',
    'sync_state',
    'threshold_state',
    'dirty',
    'service_heartbeat',
    'rollup_apr_state',
  ]);
  beforeAll(async () => {
    pool = getPool();
    indexer = await FakeIndexer.start();
    config = loadConfig({
      DATABASE_URL: databaseUrl,
      RECOMPUTE_TOKEN: 'worker-test-token',
      SUBGRAPH_URL_421614: indexer.url,
      SUBGRAPH_URL_84532: indexer.url,
      SUBGRAPH_URL_11155111: indexer.url,
    });
  });
  beforeEach(() => {
    indexer.mode = 'ready';
  });
  afterAll(async () => {
    await indexer.close();
  });
  const baseDeps = (overrides: Partial<WorkerDeps> = {}): WorkerDeps =>
    makeBaseDeps({ config, pool }, overrides);
  const lockSessionPid = (): Promise<number> => lockSessionPidIn(pool);
  const lastStatementOf = (pid: number): Promise<string> => lastStatementOfIn(pool, pid);
  const terminateLockHolder = (): Promise<void> => terminateLockHolderIn(pool);

  it('takes no lock and starts nothing when stop() lands while the lock session is connecting', async () => {
    const gate = createGate();
    const client = new Client({ connectionString: databaseUrl });
    const realConnect = client.connect.bind(client);
    // Hold the session open: the shutdown below lands inside start()'s await.
    client.connect = async () => {
      await gate.promise;
      return realConnect();
    };
    const worker = startWorker(baseDeps({ createLockClient: () => client }));
    try {
      const starting = worker.start();
      await new Promise((resolve) => setTimeout(resolve, 50));
      await worker.stop();
      expect(worker.status().started).toBe(false);
      gate.release();
      await starting.catch(() => undefined);
      await new Promise((resolve) => setTimeout(resolve, 400));
      // The stopped worker must not come back to life through the lock that was
      // already on its way in.
      expect(worker.status().started).toBe(false);
      expect(Object.values(worker.status().lanes).map((lane) => lane.runs)).toEqual([
        0, 0, 0, 0, 0, 0,
      ]);
      const holders = await pool.query(
        `SELECT 1 FROM pg_locks
          WHERE locktype = 'advisory' AND classid = 0 AND objid = $1 AND objsubid = 1 AND granted
            AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`,
        [ADVISORY_LOCK_KEY],
      );
      expect(holders.rows).toHaveLength(0);
    } finally {
      gate.release();
      await worker.stop();
      await client.end().catch(() => {});
    }
  }, 15_000);

  it('keeps the advisory lock until stop() finishes pool.end() when stop lands during the readiness probe', async () => {
    const endGate = createGate();
    let endStarted = false;
    let endFinished = false;
    const guardedPool = new Proxy(pool, {
      get(target, prop) {
        if (prop === 'end') {
          return async () => {
            endStarted = true;
            await endGate.promise;
            endFinished = true;
          };
        }
        const value = Reflect.get(target, prop, target);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
    const client = new Client({ connectionString: databaseUrl });
    let unlockBeforeEnd = false;
    const realQuery = client.query.bind(client) as (...args: unknown[]) => Promise<unknown>;
    client.query = ((text: string, ...rest: unknown[]) => {
      if (typeof text === 'string' && text.includes('pg_advisory_unlock') && !endFinished) {
        unlockBeforeEnd = true;
      }
      return realQuery(text, ...rest);
    }) as typeof client.query;
    const holders = async (): Promise<number> => {
      const result = await pool.query<{ count: string }>(
        `SELECT count(*)::text AS count FROM pg_locks
          WHERE locktype = 'advisory' AND classid = 0 AND objid = $1 AND objsubid = 1 AND granted
            AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`,
        [ADVISORY_LOCK_KEY],
      );
      return Number(result.rows[0]?.count ?? '0');
    };

    indexer.probeDelayMs = 600;
    const worker = startWorker(
      baseDeps({ pool: guardedPool, closePool: true, createLockClient: () => client }),
    );
    try {
      const starting = worker.start();
      await waitFor(async () => {
        const beat = await pool.query(`SELECT 1 FROM service_heartbeat WHERE id = 'worker-start'`);
        return beat.rowCount === 1;
      });
      const stopping = worker.stop();
      await waitFor(() => endStarted);
      // The readiness probe resolves while stop() is still waiting on pool.end().
      await starting;
      expect(unlockBeforeEnd).toBe(false);
      expect(await holders()).toBe(1);
      endGate.release();
      await stopping;
      expect(unlockBeforeEnd).toBe(false);
      expect(endFinished).toBe(true);
      expect(await holders()).toBe(0);
    } finally {
      indexer.probeDelayMs = 0;
      endGate.release();
      await worker.stop();
      await client.end().catch(() => {});
    }
  }, 15_000);

  it('starts nothing from a readiness retry that was in flight when stop() ran', async () => {
    indexer.mode = 'error';
    // Long enough that the first retry is still ahead when the delay is armed.
    const worker = startWorker(baseDeps({ readinessRetryMs: 200 }));
    try {
      const status = await worker.start();
      expect(status.indexerReady).toBe(false);
      // The retry now in flight will answer "ready", but only after the stop.
      indexer.mode = 'ready';
      indexer.probeDelayMs = 300;
      await new Promise((resolve) => setTimeout(resolve, 250));
      await worker.stop();
      // Past the delayed answer (three chains are probed in sequence): a stopped
      // worker may start nothing and write nothing.
      await new Promise((resolve) => setTimeout(resolve, 1_200));
      expect(worker.status().started).toBe(false);
      expect(Object.values(worker.status().lanes).map((lane) => lane.runs)).toEqual([
        0, 0, 0, 0, 0, 0,
      ]);
      const beats = await pool.query<{ id: string }>(
        'SELECT id FROM service_heartbeat ORDER BY id',
      );
      expect(beats.rows.map((row) => row.id)).toEqual(['indexer-readiness', 'worker-start']);
    } finally {
      indexer.probeDelayMs = 0;
      await worker.stop();
    }
  }, 15_000);

  it('writes no metrics and records the indexer not-ready state when the probe fails', async () => {
    indexer.mode = 'error';
    const worker = startWorker(baseDeps({ readinessRetryMs: 3_600_000 }));
    try {
      const status = await worker.start();
      expect(status.started).toBe(true);
      expect(status.indexerReady).toBe(false);
      expect(status.indexerNotReady?.reason).toContain('lastActivityAt');
      expect(status.recomputePort).toBeNull();

      // Zero metric writes: only the readiness record exists.
      for (const table of ['verse_metrics', 'sync_state', 'dirty'] as const) {
        const result = await pool.query<{ rows: string }>(
          `SELECT count(*)::text AS rows FROM ${table}`,
        );
        expect(result.rows[0]?.rows).toBe('0');
      }
      const beats = await pool.query<{ id: string }>(
        'SELECT id FROM service_heartbeat ORDER BY id',
      );
      expect(beats.rows.map((row) => row.id)).toEqual(['indexer-readiness', 'worker-start']);

      const report = await health({ pool, config });
      expect(report.indexer.ready).toBe(false);
      expect(report.indexer.reason).toContain('lastActivityAt');
      expect(report.ok).toBe(false);
    } finally {
      await worker.stop();
    }
  });

  it('rejects a second worker through the advisory lock and releases it on stop', async () => {
    const first = startWorker(baseDeps());
    const second = startWorker(baseDeps());
    try {
      await first.start();
      expect(first.status().started).toBe(true);

      await expect(second.start()).rejects.toBeInstanceOf(WorkerBusyError);
      expect(second.status().started).toBe(false);
      await second.stop();

      // The first worker still holds its lock and keeps running.
      expect(first.status().started).toBe(true);
    } finally {
      await first.stop();
    }

    // After a clean stop the lock is free for the next process.
    const successor = startWorker(baseDeps());
    try {
      await expect(successor.start()).resolves.toMatchObject({ started: true });
    } finally {
      await successor.stop();
    }
  });

  it('releases the advisory lock only after the pool write barrier has drained', async () => {
    // A dedicated pool: stop() ends it, while the shared `pool` stays open to
    // observe the lock. Holding a client parks pool.end() inside the write
    // barrier, so the lock assertion below runs while stop() is still parked.
    const workerPool = new Pool({ connectionString: databaseUrl });
    const held = await workerPool.connect();
    let released = false;
    const releaseHeld = (): void => {
      if (!released) {
        released = true;
        held.release();
      }
    };
    // The lock session records whether the unlock statement is issued before
    // or after the pool's write barrier resolves; a non-awaited pool.end()
    // would flip this false even with the calls in the right order.
    const lockClient = new Client({ connectionString: databaseUrl });
    let endResolved = false;
    let unlockedAfterEnd = false;
    const realLockQuery = lockClient.query.bind(lockClient) as (
      text: string,
      values?: unknown[],
    ) => Promise<unknown>;
    lockClient.query = ((text: string, values?: unknown[]) => {
      if (text.includes('pg_advisory_unlock')) unlockedAfterEnd = endResolved;
      return realLockQuery(text, values);
    }) as Client['query'];
    let endStarted = false;
    const realEnd = workerPool.end.bind(workerPool) as () => Promise<void>;
    workerPool.end = (() => {
      endStarted = true;
      return realEnd().then((value) => {
        endResolved = true;
        return value;
      });
    }) as Pool['end'];
    const worker = startWorker(
      baseDeps({ pool: workerPool, closePool: true, createLockClient: () => lockClient }),
    );
    try {
      await worker.start();
      const stopping = worker.stop();
      await waitFor(() => endStarted, 5_000);
      // pool.end() is now parked on `held`: until it resolves, statements
      // already dispatched may still commit, so the advisory lock must still
      // be ours. Releasing the lock before this barrier would let a successor
      // write concurrently with them.
      const holders = await pool.query(
        `SELECT 1 FROM pg_locks
          WHERE locktype = 'advisory' AND classid = 0 AND objid = $1 AND objsubid = 1 AND granted
            AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`,
        [ADVISORY_LOCK_KEY],
      );
      expect(holders.rows).toHaveLength(1);
      releaseHeld();
      await stopping;
      expect(unlockedAfterEnd).toBe(true);
      const after = await pool.query(
        `SELECT 1 FROM pg_locks
          WHERE locktype = 'advisory' AND classid = 0 AND objid = $1 AND objsubid = 1 AND granted
            AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`,
        [ADVISORY_LOCK_KEY],
      );
      expect(after.rows).toHaveLength(0);
    } finally {
      releaseHeld();
      await worker.stop();
      await workerPool.end().catch(() => {});
      await lockClient.end().catch(() => {});
    }
  }, 15_000);

  it('probes the lock session on its own cadence, so a silently dead session is noticed', async () => {
    // The lock session is otherwise idle for the worker's whole life: a
    // half-open connection would only surface at the next write without this.
    const worker = startWorker(baseDeps({ lockHeartbeatMs: 20 }));
    try {
      await worker.start();
      const pid = await lockSessionPid();
      await waitFor(async () => /^select 1/i.test((await lastStatementOf(pid)).trim()));
    } finally {
      await worker.stop();
    }
  });

  it('stops in a controlled way when the server terminates the advisory lock session', async () => {
    const fatal: Error[] = [];
    const worker = startWorker(baseDeps({ onFatal: (error) => fatal.push(error) }));
    try {
      await worker.start();
      await terminateLockHolder();
      await waitFor(() => fatal.length === 1);
      expect(worker.status().started).toBe(false);
      await worker.stop();
      // A dying session emits more than one error; the owner is told once.
      await new Promise((resolve) => setTimeout(resolve, 300));
      expect(fatal).toHaveLength(1);
      expect(fatal[0]?.message).toMatch(/terminating connection|Connection terminated/);
    } finally {
      await Promise.race([worker.stop(), new Promise((resolve) => setTimeout(resolve, 2_000))]);
    }
  });

  it('tells the owner at once when the lock session is lost under a round that ignores the signal', async () => {
    const fatal: Error[] = [];
    // A round that only ends once it is told to.
    const round = createGate();
    const worker = startWorker(
      baseDeps({
        onFatal: (error) => {
          fatal.push(error);
        },
        intervals: {
          structure: 3_600_000,
          price: 3_600_000,
          rollup: 3_600_000,
          treasury: 3_600_000,
          reconcile: 3_600_000,
        },
        // The rollup / treasury-pass shape: takes the signal, never looks at it.
        reconcile: () => round.promise,
      }),
    );
    try {
      await worker.start();
      await waitFor(() => lanesRunning(worker).join() === 'reconcile', 4_000);
      const lostAt = Date.now();
      await terminateLockHolder();
      await waitFor(() => fatal.length === 1, 4_000);
      // Nothing may write without the lock: the owner learns of the loss right
      // away, not once the round that ignores the signal has run out.
      expect(Date.now() - lostAt).toBeLessThan(1_000);
      expect(worker.status().started).toBe(false);
    } finally {
      round.release();
      await worker.stop();
    }
  }, 15_000);

  it("stays stopped when the owner's onFatal itself throws", async () => {
    const uncaught: unknown[] = [];
    const listener = (error: unknown): void => {
      uncaught.push(error);
    };
    process.on('uncaughtException', listener);
    const worker = startWorker(
      baseDeps({
        onFatal: () => {
          throw new Error('owner bug');
        },
      }),
    );
    try {
      await worker.start();
      await terminateLockHolder();
      // The callback runs inside the lock session's error event: a throw there
      // must not resurface as the uncaught exception this path exists to end.
      await new Promise((resolve) => setTimeout(resolve, 300));
      expect(uncaught).toEqual([]);
      expect(worker.status().started).toBe(false);
      await worker.stop();
    } finally {
      process.off('uncaughtException', listener);
      await Promise.race([worker.stop(), new Promise((resolve) => setTimeout(resolve, 2_000))]);
    }
  });

  it('stop() unwinds a round that observes the shutdown signal instead of waiting it out', async () => {
    let observed: AbortSignal | undefined;
    const worker = startWorker(
      baseDeps({
        intervals: {
          structure: 3_600_000,
          price: 3_600_000,
          rollup: 3_600_000,
          treasury: 3_600_000,
          reconcile: 3_600_000,
        },
        reconcile: (...args: unknown[]) => {
          const signal = args[0] as AbortSignal | undefined;
          observed = signal;
          // A round that only ends once it is told to.
          return new Promise<never>((_resolve, reject) => {
            signal?.addEventListener('abort', () => reject(signal.reason), { once: true });
          });
        },
      }),
    );
    try {
      await worker.start();
      // The other lanes' first rounds end on their own; only the round under
      // test may still be in flight when the clock starts.
      await waitFor(() => lanesRunning(worker).join() === 'reconcile');
      const settled = await Promise.race([
        worker.stop().then(() => true),
        new Promise<false>((resolve) => setTimeout(() => resolve(false), 1_000)),
      ]);
      expect(settled).toBe(true);
      expect(observed?.aborted).toBe(true);
      // A round cut short by stop() is not a lane failure.
      expect(worker.status().lanes.reconcile).toMatchObject({ running: false, lastError: null });
    } finally {
      await Promise.race([worker.stop(), new Promise((resolve) => setTimeout(resolve, 2_000))]);
    }
  });

  it('stop() unwinds a structure walk at its next page instead of finishing the round', async () => {
    const pages = 60;
    const pageMs = 50;
    let served = 0;
    let walks = 0;
    const slowWalk: GraphReader = {
      // One page every pageMs, so a whole walk takes pages × pageMs per chain.
      async *fetchChangedVerses() {
        walks += 1;
        for (let index = 0; index < pages; index += 1) {
          await new Promise((resolve) => setTimeout(resolve, pageMs));
          served += 1;
          yield { verses: [], headBlock: 0n };
        }
      },
      async fetchVersesByIds() {
        return { verses: [], headBlock: 0n };
      },
    };
    const worker = startWorker(
      baseDeps({
        structure: {
          reader: slowWalk,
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
      }),
    );
    try {
      await worker.start();
      // The other lanes' first rounds end on their own; only the walk under
      // test may still be in flight when the clock starts.
      await waitFor(() => served >= 2 && lanesRunning(worker).join() === 'structure');
      const startedAt = Date.now();
      await worker.stop();
      // Left alone, the round would have walked three chains × pages × pageMs = 9 s.
      expect(Date.now() - startedAt).toBeLessThan(1_000);
      expect(served).toBeLessThan(pages);
      // The shutdown must leave the round outright, not be caught as one
      // chain's scan failure while the next chain starts walking.
      expect(walks).toBe(1);
      expect(worker.status().lanes.structure).toMatchObject({ running: false, lastError: null });
    } finally {
      await worker.stop();
    }
  }, 20_000);

  it('stops the worker instead of throwing when the lock probe fails', async () => {
    const fatal: Error[] = [];
    const { logger, logs } = capturingLogger('error');
    const lockClient = new Client({ connectionString: databaseUrl });
    const realQuery = lockClient.query.bind(lockClient) as (
      text: string,
      values?: unknown[],
    ) => Promise<unknown>;
    lockClient.query = ((text: string, values?: unknown[]) => {
      if (text.trim() === 'SELECT 1') {
        return Promise.reject(new Error('synthetic lock probe failure'));
      }
      return realQuery(text, values);
    }) as Client['query'];
    const worker = startWorker(
      baseDeps({
        createLockClient: () => lockClient,
        logger,
        lockHeartbeatMs: 10,
        onFatal: (error) => fatal.push(error),
      }),
    );
    try {
      await worker.start();
      await waitFor(() => fatal.length === 1);
      // The probe failure takes the same lost-lock path as a server-side
      // disconnect: the owner is told once and the worker stops cleanly.
      expect(fatal[0]?.message).toBe('synthetic lock probe failure');
      expect(worker.status().started).toBe(false);
      expect(logs.some((entry) => String(entry.msg).includes('advisory lock session lost'))).toBe(
        true,
      );
      await expect(worker.stop()).resolves.toBeUndefined();
    } finally {
      await Promise.race([worker.stop(), new Promise((resolve) => setTimeout(resolve, 2_000))]);
      await lockClient.end().catch(() => {});
    }
  }, 15_000);

  it('releases the advisory lock through the session close when the unlock statement fails', async () => {
    const { logger, logs } = capturingLogger('warn');
    const lockClient = new Client({ connectionString: databaseUrl });
    const realQuery = lockClient.query.bind(lockClient) as (
      text: string,
      values?: unknown[],
    ) => Promise<unknown>;
    lockClient.query = ((text: string, values?: unknown[]) => {
      if (text.includes('pg_advisory_unlock')) {
        return Promise.reject(new Error('synthetic unlock failure'));
      }
      return realQuery(text, values);
    }) as Client['query'];
    const worker = startWorker(baseDeps({ createLockClient: () => lockClient, logger }));
    try {
      await worker.start();
      // stop() must swallow the failed unlock and still close the session,
      // which releases the advisory lock.
      await expect(worker.stop()).resolves.toBeUndefined();
      expect(worker.status().started).toBe(false);
      expect(
        logs.some((entry) => entry.msg === 'advisory unlock failed; session close releases it'),
      ).toBe(true);
      const holders = await pool.query(
        `SELECT 1 FROM pg_locks
          WHERE locktype = 'advisory' AND classid = 0 AND objid = $1 AND objsubid = 1 AND granted
            AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`,
        [ADVISORY_LOCK_KEY],
      );
      expect(holders.rows).toHaveLength(0);
    } finally {
      await worker.stop();
      await lockClient.end().catch(() => {});
    }
  }, 15_000);
});

describe('stopWithinGrace', () => {
  it('resolves true once the stop settles inside the grace period', async () => {
    await expect(stopWithinGrace(Promise.resolve(), 1_000)).resolves.toBe(true);
  });

  it('resolves false when the stop outlives the grace period', async () => {
    await expect(stopWithinGrace(new Promise<void>(() => {}), 20)).resolves.toBe(false);
  });
});
