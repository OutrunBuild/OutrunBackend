// Health probe runner for a host timer. It runs the read-only liveness
// snapshot (same as `pnpm health --live`; no data-quality scans), then delivers
// the result to the configured channel:
//   - HEALTHCHECK_PING_URL: healthchecks.io-style success ping; failure uses /fail.
//   - HEALTH_ALERT_WEBHOOK: generic JSON webhook with { text, report }.
//   - TELEGRAM_BOT_TOKEN + TELEGRAM_CHAT_ID: Telegram sendMessage.
// The timer is what detects a dead host: no ping means the external service
// alerts after its grace period. URLs and tokens are never logged.
import { pathToFileURL } from 'node:url';

import type { Pool } from 'pg';

import { loadConfig } from '../src/config.ts';
import { createDatabasePool } from '../src/db.ts';
import { health } from '../src/health/snapshot.ts';
import type { HealthReport } from '../src/health/types.ts';
import { errorMessageOf } from '../src/redact.ts';

type Env = Record<string, string | undefined>;

const ALERT_TIMEOUT_MS = 10_000;

export type AlertTargets = {
  pingUrl: string | null;
  webhookUrl: string | null;
  telegram: { botToken: string; chatId: string } | null;
};

export type DeliveryPlan = {
  pingUrl: string | null;
  webhookUrl: string | null;
  telegram: { botToken: string; chatId: string } | null;
};

export function readTargets(env: Env = process.env): AlertTargets {
  const pingUrl = (env.HEALTHCHECK_PING_URL ?? '').trim() || null;
  const webhookUrl = (env.HEALTH_ALERT_WEBHOOK ?? '').trim() || null;
  const botToken = (env.TELEGRAM_BOT_TOKEN ?? '').trim();
  const chatId = (env.TELEGRAM_CHAT_ID ?? '').trim();
  return {
    pingUrl,
    webhookUrl,
    telegram: botToken.length > 0 && chatId.length > 0 ? { botToken, chatId } : null,
  };
}

function failUrl(pingUrl: string): string {
  const url = new URL(pingUrl);
  url.pathname = `${url.pathname.replace(/\/$/, '')}/fail`;
  return url.toString();
}

function failurePlan(targets: AlertTargets): DeliveryPlan {
  return {
    pingUrl: targets.pingUrl === null ? null : failUrl(targets.pingUrl),
    webhookUrl: targets.webhookUrl,
    telegram: targets.telegram,
  };
}

export function planDelivery(
  report: Pick<HealthReport, 'ok'>,
  targets: AlertTargets,
): DeliveryPlan {
  if (report.ok) return { pingUrl: targets.pingUrl, webhookUrl: null, telegram: null };
  return failurePlan(targets);
}

export function planProbeFailure(targets: AlertTargets): DeliveryPlan {
  return failurePlan(targets);
}

export function formatAlertText(report: HealthReport): string {
  const failedLanes = report.lanes
    .filter((lane) => lane.stale || lane.lastError !== null)
    .map((lane) => `${lane.lane}: ${lane.lastError ?? 'stale'}`);
  const dirty = report.dirty.map(
    (row) => `${row.lane} pending=${row.pending} exhausted=${row.exhausted}`,
  );
  const indexer =
    report.indexer.ready === true ? 'ready' : `not ready (${report.indexer.reason ?? 'unknown'})`;
  return [
    'OutrunBackend health FAIL',
    `generatedAt: ${report.generatedAt}`,
    `indexer: ${indexer}`,
    `heartbeat: ${report.heartbeat.stale ? 'stale' : 'fresh'} (${report.heartbeat.ageSeconds ?? 'unknown'}s)`,
    `laggingChains: ${report.laggingChains.length > 0 ? report.laggingChains.join(', ') : 'none'}`,
    `failedLanes: ${failedLanes.length > 0 ? failedLanes.join('; ') : 'none'}`,
    `dirty: ${dirty.length > 0 ? dirty.join('; ') : 'none'}`,
  ].join('\n');
}

async function expectOk(response: Response, label: string): Promise<void> {
  if (!response.ok) console.error(`health-alert: ${label} returned ${response.status}`);
}

export async function deliver(
  plan: DeliveryPlan,
  text: string,
  report: HealthReport | null,
  fetchImpl: typeof fetch = fetch,
): Promise<void> {
  if (plan.pingUrl !== null) {
    try {
      const response = await fetchImpl(plan.pingUrl, {
        signal: AbortSignal.timeout(ALERT_TIMEOUT_MS),
      });
      await expectOk(response, 'healthcheck ping');
    } catch (error) {
      console.error(`health-alert: healthcheck ping failed: ${errorMessageOf(error)}`);
    }
  }

  if (plan.webhookUrl !== null) {
    try {
      const response = await fetchImpl(plan.webhookUrl, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ text, report }),
        signal: AbortSignal.timeout(ALERT_TIMEOUT_MS),
      });
      await expectOk(response, 'alert webhook');
    } catch (error) {
      console.error(`health-alert: alert webhook failed: ${errorMessageOf(error)}`);
    }
  }

  if (plan.telegram !== null) {
    const telegram = plan.telegram;
    // The bot token is part of the URL; strip it from any error before logging.
    const redact = (message: string): string => message.replaceAll(telegram.botToken, '[redacted]');
    try {
      const response = await fetchImpl(
        `https://api.telegram.org/bot${telegram.botToken}/sendMessage`,
        {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ chat_id: telegram.chatId, text }),
          signal: AbortSignal.timeout(ALERT_TIMEOUT_MS),
        },
      );
      await expectOk(response, 'telegram alert');
    } catch (error) {
      console.error(`health-alert: telegram alert failed: ${redact(errorMessageOf(error))}`);
    }
  }
}

function printPlan(plan: DeliveryPlan, text: string): void {
  const configured = (value: unknown): string => (value === null ? 'none' : 'configured');
  console.log(
    [
      'health-alert dry-run',
      `ping: ${configured(plan.pingUrl)}`,
      `webhook: ${configured(plan.webhookUrl)}`,
      `telegram: ${configured(plan.telegram)}`,
      '',
      text,
    ].join('\n'),
  );
}

async function main(): Promise<void> {
  const dryRun = process.argv.includes('--dry-run');
  const targets = readTargets();
  let pool: Pool | null = null;
  let report: HealthReport | null = null;
  let probeError: string | null = null;

  try {
    const config = loadConfig();
    pool = createDatabasePool(config.databaseUrl);
    report = await health({ pool, config, includeDataQuality: false });
  } catch (error) {
    probeError = errorMessageOf(error);
  } finally {
    await pool?.end();
  }

  if (report === null) {
    const text = `OutrunBackend health probe FAILED\n${probeError ?? 'unknown error'}`;
    const plan = planProbeFailure(targets);
    if (dryRun) {
      printPlan(plan, text);
      process.exitCode = 1;
      return;
    }
    console.error(text);
    await deliver(plan, text, null);
    process.exitCode = 1;
    return;
  }

  const text = report.ok
    ? `OutrunBackend health OK (${report.generatedAt})`
    : formatAlertText(report);
  const plan = planDelivery(report, targets);
  if (dryRun) {
    printPlan(plan, text);
    process.exitCode = report.ok ? 0 : 2;
    return;
  }
  if (plan.pingUrl === null && plan.webhookUrl === null && plan.telegram === null) {
    console.error(
      'health-alert: no HEALTHCHECK_PING_URL / HEALTH_ALERT_WEBHOOK / TELEGRAM_* configured',
    );
  }
  await deliver(plan, text, report);
  if (!report.ok) {
    console.error(text);
    process.exitCode = 2;
  }
}

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((error: unknown) => {
    console.error(`health-alert ERROR: ${errorMessageOf(error)}`);
    process.exitCode = 1;
  });
}
