import { spawn } from 'node:child_process';
import { constants as osConstants } from 'node:os';
import { pathToFileURL } from 'node:url';

/** Worker busy: another instance holds the advisory lock. */
const WORKER_BUSY_EXIT_CODE = 78;

/**
 * Exit status for a child that died from a signal: 128 + the signal number,
 * the shell convention (SIGINT -> 130, SIGTERM -> 143).
 */
export function signalExitCode(signal: NodeJS.Signals): number {
  return 128 + (osConstants.signals[signal] ?? 0);
}

export function mapExitCode(code: number | null): number {
  if (code === WORKER_BUSY_EXIT_CODE) return 0;
  return code ?? 1;
}

function main(): void {
  const child = spawn(process.execPath, ['src/worker.ts'], { stdio: 'inherit' });

  // Forward signals once: process.once removes the listener when it fires, so
  // a later signal takes the default action instead of being swallowed by a
  // stale listener while the child is already stopping.
  const forwarders: { signal: NodeJS.Signals; listener: () => void }[] = [];
  for (const signal of ['SIGINT', 'SIGTERM'] as const) {
    const listener = (): void => {
      child.kill(signal);
    };
    forwarders.push({ signal, listener });
    process.once(signal, listener);
  }
  const removeForwarders = (): void => {
    for (const { signal, listener } of forwarders) process.removeListener(signal, listener);
  };

  let spawnFailed = false;
  child.on('error', (error) => {
    // A spawn failure has no exit event; the diagnostic must not be truncated.
    spawnFailed = true;
    process.stderr.write(`failed to start worker: ${error.message}\n`, () => process.exit(1));
  });

  child.on('exit', (code, signal) => {
    // The error handler owns the exit; an exit that still follows must not cut
    // its diagnostic short.
    if (spawnFailed) return;
    removeForwarders();
    if (signal !== null) {
      // The child died from a forwarded signal: exit the same way the shell
      // would report it, so the container runtime sees a signal stop, not a
      // parent that outlived its worker.
      process.exit(signalExitCode(signal));
    }
    if (code === WORKER_BUSY_EXIT_CODE) {
      // stderr.write flushes before exit(0): process.exit() inside the write
      // callback keeps the busy diagnostic from being dropped on the way out.
      process.stderr.write(
        'worker busy (exit 78): another instance holds the advisory lock; not restarting\n',
        () => process.exit(0),
      );
      return;
    }
    process.exit(mapExitCode(code));
  });
}

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main();
}
