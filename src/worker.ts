export {
  ADVISORY_LOCK_KEY,
  HEARTBEAT_MS,
  LOCK_HEARTBEAT_MS,
  LOCK_PROBE_TIMEOUT_MS,
  READINESS_RETRY_MAX_MS,
  READINESS_RETRY_MS,
  ROLLUP_LANE_MS,
  SHUTDOWN_GRACE_MS,
  STRUCTURE_LANE_MS,
  TREASURY_LANE_MS,
  WORKER_BUSY_EXIT_CODE,
} from './worker/constants.ts';
export { startupExitCode, stopWithinGrace, WorkerBusyError } from './worker/lifecycle.ts';
export { startWorker } from './worker/runtime.ts';
export { workerFreshness } from './worker/status.ts';
export type {
  LaneName,
  LaneStatus,
  Worker,
  WorkerDeps,
  WorkerFreshness,
  WorkerStatus,
} from './worker/types.ts';

import { pathToFileURL } from 'node:url';

import { createHourBucketReader } from './ingest/hour-buckets.ts';
import { runReconcile } from './lanes/reconcile.ts';
import { logger as defaultLogger } from './logger.ts';
import { createRuntime } from './runtime.ts';
import { SHUTDOWN_GRACE_MS } from './worker/constants.ts';
import { startupExitCode, startupFailureMessage, stopWithinGrace } from './worker/lifecycle.ts';
import { startWorker } from './worker/runtime.ts';
import { errorMessage } from './worker/status.ts';

async function main(): Promise<void> {
  const runtime = createRuntime();
  const worker = startWorker({
    ...runtime,
    closePool: true,
    onFatal: (error) => {
      defaultLogger.error(
        { error: errorMessage(error) },
        'exiting at once: nothing may write without the advisory lock; ' +
          'the process supervisor restarts the worker',
      );
      // No drain and no grace: the lock is already gone (see onFatal's contract).
      process.exit(1);
    },
    // The daily reconcile lane reuses the structure lane's Graph reader/RPC
    // ports, the treasury lane's governor resolver, and the same subgraph
    // endpoint for the 25h bucket repair: no new external surface.
    reconcile: (signal) =>
      runReconcile({
        pool: runtime.pool,
        config: runtime.config,
        reader: runtime.structure.reader,
        hourBuckets: createHourBucketReader(runtime.config),
        ports: runtime.structure.ports,
        dirty: runtime.structure.dirty,
        governors: runtime.treasury.governors,
        logger: defaultLogger,
        signal,
      }),
  });

  // stop() returns once every in-flight round has unwound; the grace keeps a
  // round stuck in a call that cannot be interrupted from pinning the exit.
  const exitAfterStop = (code: number): void => {
    void stopWithinGrace(worker.stop(), SHUTDOWN_GRACE_MS).then(
      (stopped) => {
        if (!stopped) {
          const stillRunning = Object.entries(worker.status().lanes)
            .filter(([, lane]) => lane.running)
            .map(([name]) => name);
          defaultLogger.error(
            { graceMs: SHUTDOWN_GRACE_MS, lanes: stillRunning },
            'shutdown grace exceeded; exiting with lane rounds still in flight',
          );
        }
        process.exit(stopped ? code : 1);
      },
      (error: unknown) => {
        defaultLogger.error({ error: errorMessage(error) }, 'worker stop failed');
        process.exit(1);
      },
    );
  };

  const shutdown = (signal: string): void => {
    defaultLogger.info({ signal }, 'shutting down worker');
    exitAfterStop(0);
  };
  process.once('SIGINT', () => shutdown('SIGINT'));
  process.once('SIGTERM', () => shutdown('SIGTERM'));

  try {
    const state = await worker.start();
    defaultLogger.info(state, 'worker started');
  } catch (error) {
    defaultLogger.error({ error: errorMessage(error) }, startupFailureMessage(error));
    await worker.stop();
    // The deployment contract: a duplicate instance (WorkerBusyError) exits 78
    // so deploy/entrypoint.ts maps it to 0 and restart: on-failure does not loop.
    process.exitCode = startupExitCode(error);
  }
}

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  // createRuntime/startWorker throw before main's own try: without this catch a
  // startup failure is only an unhandled rejection — no structured log, and
  // exit code 0 under --unhandled-rejections=warn.
  main().catch((error: unknown) => {
    defaultLogger.error({ error: errorMessage(error) }, startupFailureMessage(error));
    process.exitCode = startupExitCode(error);
  });
}
