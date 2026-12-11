import { WORKER_BUSY_EXIT_CODE } from './constants.ts';

/**
 * Cap the shutdown wait: true when `stopping` settled inside the grace, false
 * when it did not. `stop()` resolves only once every in-flight round has
 * unwound, so the deadline belongs at the process edge — letting stop() itself
 * give up would release the advisory lock while a lane is still writing.
 */
export async function stopWithinGrace(stopping: Promise<void>, graceMs: number): Promise<boolean> {
  let timer: NodeJS.Timeout | undefined;
  const settled = stopping.then(() => true);
  try {
    return await Promise.race([
      settled,
      new Promise<false>((resolve) => {
        timer = setTimeout(() => resolve(false), graceMs);
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
    // Past the deadline nothing awaits the stop any more: a later failure of
    // its own must not surface as an unhandled rejection while exiting.
    settled.catch(() => {});
  }
}

/** Raised when another process holds the advisory lock. */
export class WorkerBusyError extends Error {
  constructor() {
    super('another worker holds the advisory lock');
    this.name = 'WorkerBusyError';
  }
}

export function startupExitCode(error: unknown): number {
  return error instanceof WorkerBusyError ? WORKER_BUSY_EXIT_CODE : 1;
}

/** The startup failure log line, shared by the entry's inner and outer catches. */
export function startupFailureMessage(error: unknown): string {
  return error instanceof WorkerBusyError
    ? 'worker not started: another instance holds the advisory lock'
    : 'worker failed to start';
}
