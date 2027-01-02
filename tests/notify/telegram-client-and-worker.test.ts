import { describe, expect, it } from 'vitest';

import { NOTIFY_HEARTBEAT_ID } from '../../src/notify/config.ts';
import {
  createTelegramClient,
  redactBotToken,
  type TelegramClient,
} from '../../src/notify/telegram.ts';
import { acquireAdvisoryLock, startNotifyWorker } from '../../src/notify-worker.ts';
import { WorkerBusyError } from '../../src/worker/lifecycle.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
const describeDb = describe.skipIf(!databaseUrl);

const SECRET_TOKEN = '987654321:SUPER_SECRET_BOT_TOKEN_XYZ';

describe('acquireAdvisoryLock client hygiene', () => {
  const fakeClient = (query: () => Promise<unknown>) => {
    const calls = { end: 0 };
    const client = {
      connect: async () => {},
      query,
      end: async () => {
        calls.end += 1;
      },
    };
    return { calls, client: client as never };
  };

  it('closes the client when the lock query throws', async () => {
    const { calls, client } = fakeClient(async () => {
      throw new Error('query_timeout');
    });
    await expect(acquireAdvisoryLock('postgres://x', () => client)).rejects.toThrow(
      'query_timeout',
    );
    expect(calls.end).toBe(1);
  });

  it('closes the client and throws WorkerBusyError when the lock is held', async () => {
    const { calls, client } = fakeClient(async () => ({ rows: [{ locked: false }] }));
    await expect(acquireAdvisoryLock('postgres://x', () => client)).rejects.toBeInstanceOf(
      WorkerBusyError,
    );
    expect(calls.end).toBe(1);
  });

  it('keeps the client open when the lock is acquired', async () => {
    const { calls, client } = fakeClient(async () => ({ rows: [{ locked: true }] }));
    await expect(acquireAdvisoryLock('postgres://x', () => client)).resolves.toBe(client);
    expect(calls.end).toBe(0);
  });
});

describe('createTelegramClient', () => {
  it('redacts bot tokens from error strings', () => {
    const raw = `request to https://api.telegram.org/bot${SECRET_TOKEN}/sendMessage failed`;
    const clean = redactBotToken(raw, SECRET_TOKEN);
    expect(clean).not.toContain(SECRET_TOKEN);
    expect(clean).toContain('[REDACTED_BOT_TOKEN]');
  });

  it('disables link previews on sendMessage and classifies 200, 403, 429, 500, and network errors', async () => {
    const payloads: Array<{ url: string; body: Record<string, unknown> }> = [];
    let callIdx = 0;
    const mockFetch: typeof fetch = async (url, init) => {
      payloads.push({
        url: String(url),
        body: JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>,
      });
      callIdx += 1;
      if (callIdx === 1) {
        return new Response(JSON.stringify({ ok: true, result: { message_id: 1 } }), {
          status: 200,
        });
      }
      if (callIdx === 2) {
        return new Response(
          JSON.stringify({ ok: false, description: 'Forbidden: bot was blocked by the user' }),
          { status: 403 },
        );
      }
      if (callIdx === 3) {
        return new Response(
          JSON.stringify({
            ok: false,
            description: 'Too Many Requests',
            parameters: { retry_after: 17 },
          }),
          { status: 429 },
        );
      }
      if (callIdx === 4) {
        return new Response(
          JSON.stringify({
            ok: false,
            description: `Upstream error with ${SECRET_TOKEN}`,
          }),
          { status: 500 },
        );
      }
      throw new Error(`network failure hitting /bot${SECRET_TOKEN}/sendMessage`);
    };

    const client = createTelegramClient({
      botToken: SECRET_TOKEN,
      baseUrl: 'https://tg.test',
      fetchImpl: mockFetch,
    });

    expect(await client.sendMessage('12345', 'hello')).toEqual({ ok: true });
    expect(payloads[0]?.body).toMatchObject({
      chat_id: '12345',
      text: 'hello',
      link_preview_options: { is_disabled: true },
    });

    expect(await client.sendMessage('12345', 'blocked')).toEqual({ ok: false, kind: 'blocked' });
    expect(await client.sendMessage('12345', 'rate')).toEqual({
      ok: false,
      kind: 'rate_limited',
      retryAfterSeconds: 17,
    });

    const err500 = await client.sendMessage('12345', 'err500');
    expect(err500).toMatchObject({ ok: false, kind: 'error', status: 500 });
    if (!err500.ok && err500.kind === 'error') {
      expect(err500.message).not.toContain(SECRET_TOKEN);
    }

    const netErr = await client.sendMessage('12345', 'net');
    expect(netErr).toMatchObject({ ok: false, kind: 'error', status: null });
    if (!netErr.ok && netErr.kind === 'error') {
      expect(netErr.message).not.toContain(SECRET_TOKEN);
    }
  });

  it('fetches getUpdates and redacts bot token if transport fails', async () => {
    const okClient = createTelegramClient({
      botToken: SECRET_TOKEN,
      baseUrl: 'https://tg.test',
      fetchImpl: async () =>
        new Response(
          JSON.stringify({
            ok: true,
            result: [
              {
                update_id: 99,
                message: { message_id: 1, text: '/help', chat: { id: 1, type: 'private' } },
              },
            ],
          }),
          { status: 200 },
        ),
    });
    const updates = await okClient.getUpdates(98, 1);
    expect(updates).toHaveLength(1);
    expect(updates[0]?.update_id).toBe(99);

    const failClient = createTelegramClient({
      botToken: SECRET_TOKEN,
      baseUrl: 'https://tg.test',
      fetchImpl: async () => {
        throw new Error(`boom https://tg.test/bot${SECRET_TOKEN}/getUpdates`);
      },
    });
    await expect(failClient.getUpdates(null, 1)).rejects.toThrow(/\[REDACTED_BOT_TOKEN\]/);
  });
});

describeDb('startNotifyWorker lifecycle and advisory lock', () => {
  const getPool = useDbSuite([
    'service_heartbeat',
    'tg_subscriptions',
    'tg_bind_tokens',
    'tg_consumed_nonces',
    'tg_notify_deliveries',
    'tg_notify_cursors',
  ]);

  it('acquires dedicated advisory lock, writes notify-worker heartbeat, rejects second instance with WorkerBusyError, and stops cleanly', async () => {
    const stubTelegram: TelegramClient = {
      getUpdates: async (_offset, _timeout, signal) =>
        new Promise((_, reject) => {
          if (signal?.aborted) {
            reject(signal.reason);
            return;
          }
          signal?.addEventListener('abort', () => reject(signal.reason), { once: true });
        }),
      sendMessage: async () => ({ ok: true }),
    };

    const env = {
      DATABASE_URL: databaseUrl,
      TELEGRAM_NOTIFY_BOT_TOKEN: SECRET_TOKEN,
      TELEGRAM_NOTIFY_BOT_USERNAME: 'OutrunNotifyBot',
      NOTIFY_PUBLIC_WEB_ORIGIN: 'https://outrun.build',
      NOTIFY_DISPATCH_INTERVAL_MS: '60000',
      NOTIFY_PROTECTION_SCAN_MS: '60000',
      NOTIFY_DAO_REWARDS_SCAN_MS: '60000',
      NOTIFY_DAO_PROPOSALS_SCAN_MS: '60000',
      NOTIFY_WORKER_SHUTDOWN_GRACE_MS: '2000',
    };

    const first = await startNotifyWorker({ env, telegram: stubTelegram });
    try {
      // Second instance must fail immediately with WorkerBusyError (exit 78 in main()).
      await expect(startNotifyWorker({ env, telegram: stubTelegram })).rejects.toBeInstanceOf(
        WorkerBusyError,
      );

      // Wait briefly for initial heartbeat tick to land in service_heartbeat.
      let foundHeartbeat = false;
      for (let i = 0; i < 20; i += 1) {
        const { rows } = await getPool().query<{ id: string }>(
          `SELECT id FROM service_heartbeat WHERE id = $1`,
          [NOTIFY_HEARTBEAT_ID],
        );
        if (rows.length === 1) {
          foundHeartbeat = true;
          break;
        }
        await new Promise((r) => setTimeout(r, 50));
      }
      expect(foundHeartbeat).toBe(true);
    } finally {
      await first.stop();
    }

    // After stop(), the advisory lock is released so a fresh worker can start immediately.
    const second = await startNotifyWorker({ env, telegram: stubTelegram });
    await second.stop();
  });
});
