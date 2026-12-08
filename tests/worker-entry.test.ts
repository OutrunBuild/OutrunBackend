// The worker entry turns a startup configuration failure into a structured log
// and exit code 1, including under --unhandled-rejections=warn. Without the
// entry catch, warn mode exits 0 and a supervisor reads the failure as success.
import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

import { describe, expect, it } from 'vitest';

import { startupExitCode, WorkerBusyError } from '../src/worker.ts';

const workerPath = fileURLToPath(new URL('../src/worker.ts', import.meta.url));
const repoRoot = fileURLToPath(new URL('..', import.meta.url));
const run = promisify(execFile);

async function runWorkerWithMissingConfig(): Promise<{
  code: number | undefined;
  stdout: string;
  stderr: string;
}> {
  const env: NodeJS.ProcessEnv = { ...process.env };
  delete env.DATABASE_URL;
  delete env.RECOMPUTE_TOKEN;
  delete env.NODE_OPTIONS;
  for (const key of Object.keys(env)) {
    if (key.startsWith('SUBGRAPH_URL_')) delete env[key];
  }
  try {
    const { stdout, stderr } = await run(
      process.execPath,
      ['--unhandled-rejections=warn', workerPath],
      { cwd: repoRoot, env, encoding: 'utf8', timeout: 10_000 },
    );
    return { code: 0, stdout, stderr };
  } catch (error) {
    const failure = error as { code?: number; stdout?: string; stderr?: string };
    return { code: failure.code, stdout: failure.stdout ?? '', stderr: failure.stderr ?? '' };
  }
}

describe('worker entry', () => {
  it('logs a structured startup error and exits 1 on config failure', async () => {
    const result = await runWorkerWithMissingConfig();
    expect(result.code).toBe(1);
    expect(result.stdout).toContain('"msg":"worker failed to start"');
    expect(result.stdout).toContain('environment configuration failed validation');
  });

  it('maps a duplicate-instance lock error to EX_CONFIG, not a crash', () => {
    expect(startupExitCode(new WorkerBusyError())).toBe(78);
    expect(startupExitCode(new Error('boom'))).toBe(1);
  });
});
