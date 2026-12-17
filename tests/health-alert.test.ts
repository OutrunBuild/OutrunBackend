import { describe, expect, it, vi } from 'vitest';

import type { HealthReport } from '../src/health/types.ts';
import {
  type AlertTargets,
  deliver,
  formatAlertText,
  planDelivery,
  planProbeFailure,
  readTargets,
} from '../scripts/health-alert.ts';

function report(overrides: Partial<HealthReport> = {}): HealthReport {
  const base: HealthReport = {
    ok: false,
    generatedAt: '2026-12-12T00:00:00.000Z',
    heartbeat: { id: 'worker', beatAt: null, ageSeconds: 120, stale: true },
    indexer: { ready: false, reason: 'subgraph not ready', chainId: 421614, checkedAt: null },
    lanes: [
      {
        lane: 'price',
        beatAt: null,
        ageSeconds: 700,
        intervalMs: 600_000,
        stale: true,
        lastError: 'graph timeout',
        runs: 1,
        skipped: 0,
      },
    ],
    reconcile: {
      lastRunAt: null,
      fixed: 0,
      mismatched: 0,
      missing: 0,
      dormantCandidates: 0,
      coverageDays: null,
      landedDivergent: null,
      errors: 0,
      partial: false,
      partialChains: [],
    },
    dirty: [{ lane: 'price', pending: 2, exhausted: 1 }],
    treasury: {
      intervalMs: null,
      lastDurationMs: null,
      freshnessSeconds: null,
      targetCycleSeconds: null,
      measuredCycleSeconds: null,
      budgetPerSecond: null,
      cursor: null,
      priceSnapshotAgeSeconds: null,
    },
    treasuryEvents: { errorChains: [], checkedAt: null, ageSeconds: null },
    chains: [],
    laggingChains: [421614],
    sortKeyNullRatios: [],
    verseSortKeyNullRatios: [],
    unpricedTreasuryAssets: {},
    unpricedTreasuryAssetTotal: 0,
  };
  return { ...base, ...overrides };
}

const targets: AlertTargets = {
  pingUrl: 'https://hc.example/ping',
  webhookUrl: 'https://chat.example/hook',
  telegram: { botToken: 'token', chatId: 'chat' },
};

type FetchCall = { url: string; init?: RequestInit };

function fakeFetch(): { calls: FetchCall[]; fetch: typeof fetch } {
  const calls: FetchCall[] = [];
  const fetchImpl = (async (input: string | URL | Request, init?: RequestInit) => {
    calls.push({ url: String(input), init });
    return new Response('', { status: 200 });
  }) as typeof fetch;
  return { calls, fetch: fetchImpl };
}

describe('readTargets', () => {
  it('reads channels independently', () => {
    expect(readTargets({})).toEqual({ pingUrl: null, webhookUrl: null, telegram: null });
    const parsed = readTargets({
      HEALTHCHECK_PING_URL: 'https://hc.example/ping',
      HEALTH_ALERT_WEBHOOK: 'https://chat.example/hook',
      TELEGRAM_BOT_TOKEN: 'token',
      TELEGRAM_CHAT_ID: 'chat',
    });
    expect(parsed).toEqual(targets);
  });

  it('requires both Telegram fields', () => {
    expect(readTargets({ TELEGRAM_BOT_TOKEN: 'token' }).telegram).toBeNull();
    expect(readTargets({ TELEGRAM_CHAT_ID: 'chat' }).telegram).toBeNull();
  });
});

describe('planDelivery', () => {
  it('pings success only when healthy', () => {
    expect(planDelivery({ ok: true }, targets)).toEqual({
      pingUrl: 'https://hc.example/ping',
      webhookUrl: null,
      telegram: null,
    });
  });

  it('uses /fail and every channel when unhealthy', () => {
    expect(planDelivery({ ok: false }, targets)).toEqual({
      pingUrl: 'https://hc.example/ping/fail',
      webhookUrl: 'https://chat.example/hook',
      telegram: { botToken: 'token', chatId: 'chat' },
    });
  });

  it('preserves query parameters on the fail ping', () => {
    const plan = planDelivery(
      { ok: false },
      { ...targets, pingUrl: 'https://hc.example/ping?check=1' },
    );
    expect(plan.pingUrl).toBe('https://hc.example/ping/fail?check=1');
  });

  it('has no channels when none are configured', () => {
    expect(planDelivery({ ok: false }, readTargets({}))).toEqual({
      pingUrl: null,
      webhookUrl: null,
      telegram: null,
    });
  });

  it('treats a probe failure like an unhealthy report', () => {
    expect(planProbeFailure(targets)).toEqual(planDelivery({ ok: false }, targets));
  });
});

describe('formatAlertText', () => {
  it('names the failed lane, lagging chain, dirty depth, and heartbeat', () => {
    const text = formatAlertText(report());
    expect(text).toContain('indexer: not ready (subgraph not ready)');
    expect(text).toContain('heartbeat: stale (120s)');
    expect(text).toContain('laggingChains: 421614');
    expect(text).toContain('failedLanes: price: graph timeout');
    expect(text).toContain('dirty: price pending=2 exhausted=1');
  });
});

describe('deliver', () => {
  it('pings only the success URL when healthy', async () => {
    const { calls, fetch } = fakeFetch();
    await deliver(planDelivery({ ok: true }, targets), 'ok', report({ ok: true }), fetch);
    expect(calls).toHaveLength(1);
    expect(calls[0]?.url).toBe('https://hc.example/ping');
  });

  it('sends the fail ping, webhook, and Telegram with the report', async () => {
    const { calls, fetch } = fakeFetch();
    const failing = report();
    await deliver(planDelivery(failing, targets), formatAlertText(failing), failing, fetch);
    expect(calls.map((call) => call.url)).toEqual([
      'https://hc.example/ping/fail',
      'https://chat.example/hook',
      'https://api.telegram.org/bottoken/sendMessage',
    ]);
    const webhook = JSON.parse(String(calls[1]?.init?.body)) as {
      text: string;
      report: HealthReport;
    };
    expect(webhook.text).toContain('OutrunBackend health FAIL');
    expect(webhook.report.ok).toBe(false);
    const telegram = JSON.parse(String(calls[2]?.init?.body)) as {
      chat_id: string;
      text: string;
    };
    expect(telegram.chat_id).toBe('chat');
    expect(telegram.text).toContain('OutrunBackend health FAIL');
  });

  it('logs a non-2xx response without throwing', async () => {
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    const failingFetch = (async () => new Response('nope', { status: 500 })) as typeof fetch;
    await expect(
      deliver(planDelivery(report(), targets), 'text', report(), failingFetch),
    ).resolves.toBeUndefined();
    expect(errorSpy).toHaveBeenCalledWith(expect.stringContaining('returned 500'));
    errorSpy.mockRestore();
  });

  it('redacts the Telegram token from delivery errors', async () => {
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    const telegramFetch = (async (input: string | URL | Request) => {
      const url = String(input);
      if (url.includes('api.telegram.org')) throw new Error(`failed ${url}`);
      return new Response('', { status: 200 });
    }) as typeof fetch;
    await deliver(
      planDelivery(report(), {
        ...targets,
        telegram: { botToken: 'secret-token', chatId: 'chat' },
      }),
      'text',
      report(),
      telegramFetch,
    );
    expect(errorSpy.mock.calls.join('\n')).not.toContain('secret-token');
    expect(errorSpy.mock.calls.join('\n')).toContain('[redacted]');
    errorSpy.mockRestore();
  });
});
