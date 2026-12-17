// Health snapshot: one machine-readable JSON report for
// ops and the site. It surfaces the per-chain watermark, heartbeat age, the
// chains that lag the newest one, sort keys whose null ratio exceeds 5%, the
// unpriced-treasury tally the treasury lane counted, and the worker's
// "indexer not ready" state. It is strictly read-only: the only writes are the
// explicit record*() helpers the worker/backfill call to persist lane results
// the report then reads.
//
// `--live` skips the full-table null-ratio scans for container liveness and
// alerting; the default report keeps them.
//
// The worker-owned state records live in service_heartbeat (id, beat_at,
// note) — the schema's generic liveness row. Their notes are JSON so the
// report stays machine-readable without a schema change:
//   indexer-readiness: { ready, reason, chainId, checkedAt }
//   treasury-lane:     { unpricedAssets: { UETH: 2, ... }, checkedAt }
//   structure-lane / price-lane / rollup-lane:
//                      { intervalMs, runs, skipped, lastError, lastStartedAt, lastFinishedAt }
import { pathToFileURL } from 'node:url';

import { loadConfig } from './config.ts';
import { createDatabasePool } from './db.ts';
import { errorMessage } from './health/records.ts';
import { health, renderHealthReport } from './health/snapshot.ts';
import { logger } from './logger.ts';

export * from './health/parse.ts';
export * from './health/records.ts';
export * from './health/snapshot.ts';
export * from './health/types.ts';

async function main(): Promise<void> {
  const config = loadConfig();
  const pool = createDatabasePool(config.databaseUrl);
  try {
    const live = process.argv.includes('--live');
    const report = await health({ pool, config, includeDataQuality: !live });
    process.stdout.write(`${renderHealthReport(report)}\n`);
    // A probe can parse JSON, but cron/supervisors also get a meaningful code:
    // 0 healthy, 2 unhealthy (1 stays reserved for the probe itself failing).
    if (!report.ok) process.exitCode = 2;
  } finally {
    await pool.end();
  }
}

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((error: unknown) => {
    logger.error({ error: errorMessage(error) }, 'health probe failed');
    process.exitCode = 1;
  });
}
