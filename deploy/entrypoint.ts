import { spawn } from 'node:child_process';
import { pathToFileURL } from 'node:url';

/** Worker busy: another instance holds the advisory lock. */
const WORKER_BUSY_EXIT_CODE = 78;

export function mapExitCode(code: number | null): number {
  if (code === WORKER_BUSY_EXIT_CODE) return 0;
  return code ?? 1;
}

function main(): void {
  const child = spawn(process.execPath, ['src/worker.ts'], { stdio: 'inherit' });

  for (const signal of ['SIGINT', 'SIGTERM'] as const) {
    process.on(signal, () => child.kill(signal));
  }

  child.on('exit', (code, signal) => {
    if (signal !== null) {
      process.kill(process.pid, signal);
      return;
    }
    if (code === WORKER_BUSY_EXIT_CODE) {
      console.error(
        'worker busy (exit 78): another instance holds the advisory lock; not restarting',
      );
    }
    process.exit(mapExitCode(code));
  });
}

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main();
}
