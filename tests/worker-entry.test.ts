// The worker entry turns a startup configuration failure into a structured log
// and exit code 1, including under --unhandled-rejections=warn. Without the
// entry catch, warn mode exits 0 and a supervisor reads the failure as success.
// A duplicate instance is the other startup failure: it must exit 78 so the
// container entrypoint can map it to 0 instead of restarting in a loop.
import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

import { Client } from 'pg';
import { describe, expect, it } from 'vitest';

import { ADVISORY_LOCK_KEY, startupExitCode, WorkerBusyError } from '../src/worker.ts';

const workerPath = fileURLToPath(new URL('../src/worker.ts', import.meta.url));
const repoRoot = fileURLToPath(new URL('..', import.meta.url));
const run = promisify(execFile);

async function runWorker(
  env: NodeJS.ProcessEnv,
  nodeArgs: readonly string[] = [],
): Promise<{ code: number | undefined; stdout: string; stderr: string }> {
  try {
    const { stdout, stderr } = await run(process.execPath, [...nodeArgs, workerPath], {
      cwd: repoRoot,
      env,
      encoding: 'utf8',
      timeout: 15_000,
    });
    return { code: 0, stdout, stderr };
  } catch (error) {
    const failure = error as { code?: number; stdout?: string; stderr?: string };
    return { code: failure.code, stdout: failure.stdout ?? '', stderr: failure.stderr ?? '' };
  }
}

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
  return runWorker(env, ['--unhandled-rejections=warn']);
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

describe.skipIf(!process.env.DATABASE_URL_TEST)('worker entry: duplicate instance', () => {
  it('exits 78 when another process holds the advisory lock', async () => {
    const databaseUrl = process.env.DATABASE_URL_TEST!;
    const holder = new Client({ connectionString: databaseUrl });
    holder.on('error', () => {});
    await holder.connect();
    try {
      const acquired = await holder.query<{ locked: boolean }>(
        'SELECT pg_try_advisory_lock($1) AS locked',
        [ADVISORY_LOCK_KEY],
      );
      expect(acquired.rows[0]?.locked).toBe(true);

      const env: NodeJS.ProcessEnv = {
        ...process.env,
        DATABASE_URL: databaseUrl,
        RECOMPUTE_TOKEN: 'test-token',
        SUBGRAPH_URL_421614: 'http://127.0.0.1:1/graphql',
        SUBGRAPH_URL_84532: 'http://127.0.0.1:1/graphql',
        SUBGRAPH_URL_11155111: 'http://127.0.0.1:1/graphql',
      };
      delete env.NODE_OPTIONS;

      const result = await runWorker(env);
      expect(result.code).toBe(78);
      expect(result.stdout).toContain(
        '"msg":"worker not started: another instance holds the advisory lock"',
      );
    } finally {
      await holder.query('SELECT pg_advisory_unlock($1)', [ADVISORY_LOCK_KEY]).catch(() => {});
      await holder.end().catch(() => {});
    }
  }, 30_000);
});
