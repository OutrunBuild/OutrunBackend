import { pathToFileURL } from 'node:url';

import { createDatabasePool } from '../src/db.ts';
import { errorMessageOf } from '../src/redact.ts';
import { runReferralBackup, runReferralRestore } from '../src/referral/backup.ts';
import { loadReferralBackupConfig, ReferralConfigError } from '../src/referral/config.ts';
import { createR2Client } from '../src/referral/r2-client.ts';

function readFlag(args: string[], prefix: string): string | undefined {
  for (let i = 0; i < args.length; i += 1) {
    const arg = args[i]!;
    if (arg.startsWith(`${prefix}=`)) {
      return arg.slice(prefix.length + 1);
    }
    if (arg === prefix) {
      const next = args[i + 1];
      if (next !== undefined && !next.startsWith('--')) return next;
    }
  }
  return undefined;
}

async function pingHealthcheck(url: string, ok: boolean): Promise<void> {
  try {
    const parsed = new URL(url);
    if (!ok) {
      parsed.pathname = `${parsed.pathname.replace(/\/$/, '')}/fail`;
    }
    await fetch(parsed, { signal: AbortSignal.timeout(10_000) });
  } catch (error) {
    console.error(`referral-backup: healthcheck ping failed: ${errorMessageOf(error)}`);
  }
}

export async function runBackupCli(
  args: string[],
  env: Record<string, string | undefined> = process.env,
): Promise<void> {
  const mode = args[0] ?? 'backup';
  const backupConfig = loadReferralBackupConfig(env);
  const r2 = createR2Client({
    endpoint: backupConfig.endpoint,
    bucket: backupConfig.bucket,
    accessKeyId: backupConfig.accessKeyId,
    secretAccessKey: backupConfig.secretAccessKey,
  });

  if (mode === 'backup') {
    const databaseUrl = env.DATABASE_URL?.trim();
    if (databaseUrl === undefined || databaseUrl.length === 0) {
      throw new ReferralConfigError('DATABASE_URL is required');
    }
    const allowShrink = args.includes('--allow-shrink');
    const pool = createDatabasePool(databaseUrl, 2);
    try {
      const result = await runReferralBackup({
        pool,
        r2,
        prefix: backupConfig.prefix,
        retentionDays: backupConfig.retentionDays,
        allowShrink,
      });
      if (backupConfig.healthcheckUrl !== undefined) {
        await pingHealthcheck(backupConfig.healthcheckUrl, true);
      }
      console.log(
        JSON.stringify({
          command: 'backup',
          rowCount: result.manifest.rowCount,
          previousRowCount: result.previousRowCount,
          snapshotKey: result.manifest.snapshotKey,
          manifestKey: result.manifest.manifestKey,
          jsonlSha256: result.manifest.jsonlSha256,
          gzipSha256: result.manifest.gzipSha256,
          prunedCount: result.prunedKeys.length,
        }),
      );
    } catch (error) {
      if (backupConfig.healthcheckUrl !== undefined) {
        await pingHealthcheck(backupConfig.healthcheckUrl, false);
      }
      throw error;
    } finally {
      await pool.end();
    }
    return;
  }

  if (mode === 'restore') {
    const apply = args.includes('--apply');
    const verifyOnly = args.includes('--verify-only') || !apply;
    const manifestKey = readFlag(args, '--key');
    let pool = undefined;
    if (!verifyOnly) {
      const databaseUrl = env.DATABASE_URL?.trim();
      if (databaseUrl === undefined || databaseUrl.length === 0) {
        throw new ReferralConfigError('DATABASE_URL is required when --apply is set');
      }
      pool = createDatabasePool(databaseUrl, 2);
    }
    try {
      const result = await runReferralRestore({
        r2,
        prefix: backupConfig.prefix,
        manifestKey,
        pool,
        apply: !verifyOnly,
      });
      console.log(
        JSON.stringify({
          command: 'restore',
          verifyOnly,
          manifestKey: result.manifest.manifestKey,
          snapshotKey: result.manifest.snapshotKey,
          verifiedRows: result.verifiedRows,
          jsonlSha256: result.manifest.jsonlSha256,
          applied: result.applied,
        }),
      );
    } finally {
      if (pool !== undefined) await pool.end();
    }
    return;
  }

  throw new ReferralConfigError(
    `unknown referral-backup command: ${mode} (expected backup|restore)`,
  );
}

const isMain =
  process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href;
if (isMain) {
  runBackupCli(process.argv.slice(2)).catch((error: unknown) => {
    console.error(errorMessageOf(error));
    process.exitCode = 1;
  });
}
