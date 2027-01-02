import type { Pool } from 'pg';
import type { Hex } from 'viem';
import { privateKeyToAccount } from 'viem/accounts';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import { loadAccountApiConfig } from '../../src/account/config.ts';
import { type AccountServer, createAccountServer } from '../../src/account/server.ts';
import {
  NOTIFY_BIND_ACTION,
  NOTIFY_UNBIND_ACTION,
  notifyTypedDataDomain,
  BIND_TELEGRAM_NOTIFY_TYPES,
  generateBindToken,
  hashBindToken,
  UNBIND_TELEGRAM_NOTIFY_TYPES,
} from '../../src/notify/auth.ts';
import {
  consumeBindToken,
  deleteAllByChat,
  enqueueDeliveries,
  listAddressesByChat,
  markDeliveryDropped,
  markDeliveryRetry,
  markDeliverySent,
  scrubAddressDeliveries,
  unbindAddressByChat,
} from '../../src/notify/store.ts';
import { handleTelegramUpdate, type TelegramClient } from '../../src/notify/telegram.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

const NOTIFY_TABLES = [
  'tg_subscriptions',
  'tg_bind_tokens',
  'tg_consumed_nonces',
  'tg_notify_deliveries',
  'tg_notify_cursors',
] as const;

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
const describeDb = describe.skipIf(!databaseUrl);

const ACCOUNTS = [
  privateKeyToAccount('0x1111111111111111111111111111111111111111111111111111111111111111'),
  privateKeyToAccount('0x2222222222222222222222222222222222222222222222222222222222222222'),
  privateKeyToAccount('0x3333333333333333333333333333333333333333333333333333333333333333'),
  privateKeyToAccount('0x4444444444444444444444444444444444444444444444444444444444444444'),
  privateKeyToAccount('0x5555555555555555555555555555555555555555555555555555555555555555'),
  privateKeyToAccount('0x6666666666666666666666666666666666666666666666666666666666666666'),
];

const API_TOKEN = 'test-notify-bearer-token-0123456789';
const APP_DOMAIN = 'outrun.build';
const NOW_MS = 1_800_000_000_000;
const NOW_S = Math.floor(NOW_MS / 1000);

function nonceHex(seed: number): Hex {
  return `0x${seed.toString(16).padStart(64, '0')}` as Hex;
}

async function makeSignedBody(
  account: (typeof ACCOUNTS)[number],
  action: typeof NOTIFY_BIND_ACTION | typeof NOTIFY_UNBIND_ACTION,
  nonce: Hex,
) {
  const chainId = 11155111;
  const deadline = NOW_S + 300;
  const signature =
    action === NOTIFY_BIND_ACTION
      ? await account.signTypedData({
          domain: notifyTypedDataDomain(chainId),
          types: BIND_TELEGRAM_NOTIFY_TYPES,
          primaryType: 'BindTelegramNotify',
          message: {
            appDomain: APP_DOMAIN,
            account: account.address,
            action,
            nonce,
            deadline: BigInt(deadline),
          },
        })
      : await account.signTypedData({
          domain: notifyTypedDataDomain(chainId),
          types: UNBIND_TELEGRAM_NOTIFY_TYPES,
          primaryType: 'UnbindTelegramNotify',
          message: {
            appDomain: APP_DOMAIN,
            account: account.address,
            action,
            nonce,
            deadline: BigInt(deadline),
          },
        });
  return {
    account: account.address,
    appDomain: APP_DOMAIN,
    chainId,
    action,
    nonce,
    deadline,
    signature,
  };
}

describeDb('notify API, store invariants, and Telegram command handler', () => {
  const getPool = useDbSuite(NOTIFY_TABLES);
  let pool: Pool;
  let server: AccountServer;
  let serverOrigin: string;
  let baseUrl: string;
  let tokenCounter = 1;

  beforeAll(async () => {
    pool = getPool();
    const config = loadAccountApiConfig({
      ACCOUNT_API_TOKEN: API_TOKEN,
      ACCOUNT_APP_DOMAIN: APP_DOMAIN,
      TELEGRAM_NOTIFY_BOT_USERNAME: 'OutrunNotifyBot',
      ACCOUNT_ALLOWED_CHAIN_IDS: '11155111,84532',
    });
    server = createAccountServer({
      pool,
      config,
      nowMs: () => NOW_MS,
      generateToken: () => generateBindToken(),
    });
    const port = await server.start(0, '127.0.0.1');
    serverOrigin = `http://127.0.0.1:${port}`;
    baseUrl = `${serverOrigin}/v1/notify`;
  });

  beforeEach(() => {
    tokenCounter += 100;
  });

  afterAll(async () => {
    await server.close();
  });

  it('requires bearer token and returns privacy-minimal { bound } on status lookup', async () => {
    const unauth = await fetch(`${serverOrigin}/v1/account/health`);
    expect(unauth.status).toBe(401);

    const health = await fetch(`${serverOrigin}/v1/account/health`, {
      headers: { authorization: `Bearer ${API_TOKEN}` },
    });
    expect(health.status).toBe(200);
    expect(await health.json()).toEqual({ ok: true, notifyEnabled: true });

    const statusRes = await fetch(`${baseUrl}/accounts/${ACCOUNTS[0]!.address}`, {
      headers: { authorization: `Bearer ${API_TOKEN}` },
    });
    expect(statusRes.status).toBe(200);
    const json = (await statusRes.json()) as Record<string, unknown>;
    expect(json).toEqual({ bound: false });
    expect('chatId' in json || 'boundAt' in json).toBe(false);
  });

  it('enforces single-use bind tokens, private-chat-only /start, 1:1 overwrite, max-5-per-chat, and unbind replay prevention', async () => {
    const sent: Array<{ chatId: string; text: string }> = [];
    const telegram: TelegramClient = {
      getUpdates: async () => [],
      sendMessage: async (chatId, text) => {
        sent.push({ chatId, text });
        return { ok: true };
      },
    };

    // 1) Mint bind token for ACCOUNTS[0]
    const bindPayload = await makeSignedBody(
      ACCOUNTS[0]!,
      NOTIFY_BIND_ACTION,
      nonceHex(tokenCounter + 1),
    );
    const mintRes = await fetch(`${baseUrl}/bind-tokens`, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${API_TOKEN}`,
        'content-type': 'application/json',
      },
      body: JSON.stringify(bindPayload),
    });
    expect(mintRes.status).toBe(201);
    const { deepLinkUrl } = (await mintRes.json()) as { deepLinkUrl: string };
    const token = new URL(deepLinkUrl).searchParams.get('start')!;
    expect(token).toHaveLength(32);

    // Replaying same bind nonce must fail with 409 NONCE_REUSED
    const replayBind = await fetch(`${baseUrl}/bind-tokens`, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${API_TOKEN}`,
        'content-type': 'application/json',
      },
      body: JSON.stringify(bindPayload),
    });
    expect(replayBind.status).toBe(409);

    // 2) Reject non-private (group) chat /start
    await handleTelegramUpdate(
      {
        update_id: 1,
        message: {
          message_id: 1,
          text: `/start ${token}`,
          chat: { id: 999999, type: 'group' },
        },
      },
      {
        pool,
        telegram,
        publicWebOrigin: 'https://outrun.build',
        maxAddressesPerChat: 5,
        nowMs: () => NOW_MS,
      },
    );
    expect(sent).toHaveLength(0);

    // 3) Private chat consumes token and binds address
    await handleTelegramUpdate(
      {
        update_id: 2,
        message: {
          message_id: 2,
          text: `/start ${token}`,
          chat: { id: 1001, type: 'private' },
        },
      },
      {
        pool,
        telegram,
        publicWebOrigin: 'https://outrun.build',
        maxAddressesPerChat: 5,
        nowMs: () => NOW_MS,
      },
    );
    expect(sent.at(-1)?.text).toContain('Bound');

    const boundStatus = await fetch(`${baseUrl}/accounts/${ACCOUNTS[0]!.address}`, {
      headers: { authorization: `Bearer ${API_TOKEN}` },
    });
    expect(await boundStatus.json()).toEqual({ bound: true });

    // Reusing the same token must be rejected as already consumed
    const reuseOutcome = await consumeBindToken(pool, {
      tokenHash: hashBindToken(token),
      chatId: '1002',
      nowMs: NOW_MS,
    });
    expect(reuseOutcome).toEqual({ status: 'consumed' });

    // 4) Unbind with EIP-712 proof, then re-bind, then replay old unbind proof (must fail 409!)
    const unbindPayload = await makeSignedBody(
      ACCOUNTS[0]!,
      NOTIFY_UNBIND_ACTION,
      nonceHex(tokenCounter + 2),
    );
    const unbindRes = await fetch(`${baseUrl}/unbind`, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${API_TOKEN}`,
        'content-type': 'application/json',
      },
      body: JSON.stringify(unbindPayload),
    });
    expect(unbindRes.status).toBe(200);
    expect(await listAddressesByChat(pool, '1001')).toEqual([]);

    // Re-bind ACCOUNTS[0] to chat 2002 (1:1 ownership)
    const rebindPayload = await makeSignedBody(
      ACCOUNTS[0]!,
      NOTIFY_BIND_ACTION,
      nonceHex(tokenCounter + 3),
    );
    const rebindMint = await fetch(`${baseUrl}/bind-tokens`, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${API_TOKEN}`,
        'content-type': 'application/json',
      },
      body: JSON.stringify(rebindPayload),
    });
    const rebindToken = new URL(
      ((await rebindMint.json()) as { deepLinkUrl: string }).deepLinkUrl,
    ).searchParams.get('start')!;
    const rebindOutcome = await consumeBindToken(pool, {
      tokenHash: hashBindToken(rebindToken),
      chatId: '2002',
      nowMs: NOW_MS,
    });
    expect(rebindOutcome).toMatchObject({ status: 'bound', replacedPreviousChat: false });

    // Replay previous unbind proof: MUST reject with 409 NONCE_REUSED and keep chat 2002 bound!
    const replayUnbind = await fetch(`${baseUrl}/unbind`, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${API_TOKEN}`,
        'content-type': 'application/json',
      },
      body: JSON.stringify(unbindPayload),
    });
    expect(replayUnbind.status).toBe(409);
    expect(await listAddressesByChat(pool, '2002')).toEqual([ACCOUNTS[0]!.address.toLowerCase()]);

    // 5) Enforce max 5 addresses per chat_id
    for (let i = 1; i <= 5; i += 1) {
      const payload = await makeSignedBody(
        ACCOUNTS[i]!,
        NOTIFY_BIND_ACTION,
        nonceHex(tokenCounter + 10 + i),
      );
      const res = await fetch(`${baseUrl}/bind-tokens`, {
        method: 'POST',
        headers: {
          authorization: `Bearer ${API_TOKEN}`,
          'content-type': 'application/json',
        },
        body: JSON.stringify(payload),
      });
      const tok = new URL(
        ((await res.json()) as { deepLinkUrl: string }).deepLinkUrl,
      ).searchParams.get('start')!;
      const outcome = await consumeBindToken(pool, {
        tokenHash: hashBindToken(tok),
        chatId: '2002',
        maxAddressesPerChat: 5,
        nowMs: NOW_MS,
      });
      if (i <= 4) {
        expect(outcome.status).toBe('bound');
      } else {
        expect(outcome).toEqual({ status: 'chat_limit_exceeded', maxAddresses: 5 });
      }
    }
  });

  it('scrubs PII (chat_id, message_text, addresses) on terminal delivery while retaining dedupe_key', async () => {
    const added = await enqueueDeliveries(pool, [
      {
        dedupeKey: 'unlock:11155111:1:0x1111111111111111111111111111111111111111:t0',
        priority: 0,
        chatId: '7777',
        messageText: 'secret alert',
        addresses: [ACCOUNTS[0]!.address.toLowerCase() as `0x${string}`],
      },
    ]);
    expect(added).toBe(1);
    await markDeliverySent(
      pool,
      'unlock:11155111:1:0x1111111111111111111111111111111111111111:t0',
      NOW_MS,
    );
    const { rows } = await pool.query<{
      status: string;
      chat_id: string | null;
      message_text: string | null;
      addresses: string[] | null;
    }>(
      `SELECT status, chat_id, message_text, addresses FROM tg_notify_deliveries WHERE dedupe_key = $1`,
      ['unlock:11155111:1:0x1111111111111111111111111111111111111111:t0'],
    );
    expect(rows[0]).toEqual({
      status: 'sent',
      chat_id: null,
      message_text: null,
      addresses: null,
    });

    // Re-enqueuing same dedupe_key is idempotent (0 inserted)
    const dup = await enqueueDeliveries(pool, [
      {
        dedupeKey: 'unlock:11155111:1:0x1111111111111111111111111111111111111111:t0',
        priority: 0,
        chatId: '7777',
        messageText: 'secret alert',
      },
    ]);
    expect(dup).toBe(0);
  });

  it('never resurrects or rewrites a terminal delivery (status guards)', async () => {
    const key = 'unlock:11155111:9:guard:t0';
    await enqueueDeliveries(pool, [
      { dedupeKey: key, priority: 0, chatId: '8888', messageText: 'x' },
    ]);
    await markDeliverySent(pool, key, NOW_MS);
    await markDeliveryRetry(pool, key, 'late error', NOW_MS + 1000, 5);
    await markDeliveryDropped(pool, key, 'late drop');
    const { rows } = await pool.query<{ status: string; attempts: number }>(
      `SELECT status, attempts FROM tg_notify_deliveries WHERE dedupe_key = $1`,
      [key],
    );
    expect(rows[0]).toEqual({ status: 'sent', attempts: 1 });
  });

  it('concurrent scrubs of different addresses on one delivery do not lose an update', async () => {
    const addrA = ACCOUNTS[0]!.address.toLowerCase() as `0x${string}`;
    const addrB = ACCOUNTS[1]!.address.toLowerCase() as `0x${string}`;
    const key = 'unlock:11155111:5:race:t0';
    await enqueueDeliveries(pool, [
      { dedupeKey: key, priority: 0, chatId: '9999', messageText: 'x', addresses: [addrA, addrB] },
    ]);
    const c1 = await pool.connect();
    const c2 = await pool.connect();
    try {
      await c1.query('BEGIN');
      await scrubAddressDeliveries(c1, addrA as never);
      await c2.query('BEGIN');
      // Blocks on c1's row lock; after c1 commits Postgres re-evaluates against the new row.
      const second = scrubAddressDeliveries(c2, addrB as never);
      await new Promise((r) => setTimeout(r, 150));
      await c1.query('COMMIT');
      await second;
      await c2.query('COMMIT');
    } finally {
      c1.release();
      c2.release();
    }
    const { rows } = await pool.query<{
      status: string;
      chat_id: string | null;
      message_text: string | null;
      addresses: string[] | null;
    }>(
      `SELECT status, chat_id, message_text, addresses FROM tg_notify_deliveries WHERE dedupe_key = $1`,
      [key],
    );
    expect(rows[0]).toEqual({
      status: 'dropped',
      chat_id: null,
      message_text: null,
      addresses: null,
    });
  });

  it('scrubs queued deliveries on unbind, re-bind move, and /stop', async () => {
    const addrA = ACCOUNTS[0]!.address.toLowerCase() as `0x${string}`;
    const addrB = ACCOUNTS[1]!.address.toLowerCase() as `0x${string}`;
    const seedSub = async (address: string, chatId: string, seed: number) => {
      await pool.query(
        `INSERT INTO tg_subscriptions (address, chat_id, app_domain, chain_id, nonce, deadline, signature, sig_version)
         VALUES ($1, $2, $3, 11155111, $4, $5, $6, 1)`,
        [address, chatId, APP_DOMAIN, nonceHex(seed), NOW_S + 300, `0x${'aa'.repeat(65)}`],
      );
    };

    await seedSub(addrA, '3001', 501);
    await seedSub(addrB, '3001', 502);
    await enqueueDeliveries(pool, [
      {
        dedupeKey: 'group-msg',
        priority: 0,
        chatId: '3001',
        messageText: 'secret alert',
        addresses: [addrA, addrB],
      },
    ]);

    // Unbinding A leaves B covered by the same queued delivery.
    expect(await unbindAddressByChat(pool, '3001', addrA)).toBe(true);
    let row = (
      await pool.query<{ status: string; addresses: string[] | null }>(
        `SELECT status, addresses FROM tg_notify_deliveries WHERE dedupe_key = 'group-msg'`,
      )
    ).rows[0];
    expect(row).toEqual({ status: 'pending', addresses: [addrB] });

    // Unbinding the last address scrubs the delivery immediately.
    expect(await unbindAddressByChat(pool, '3001', addrB)).toBe(true);
    const scrubbed = (
      await pool.query<{
        status: string;
        chat_id: string | null;
        message_text: string | null;
        addresses: string[] | null;
        last_error: string | null;
      }>(
        `SELECT status, chat_id, message_text, addresses, last_error
         FROM tg_notify_deliveries WHERE dedupe_key = 'group-msg'`,
      )
    ).rows[0];
    expect(scrubbed).toEqual({
      status: 'dropped',
      chat_id: null,
      message_text: null,
      addresses: null,
      last_error: 'address_removed',
    });

    // /stop scrubs every pending delivery for that chat.
    await seedSub(addrA, '3002', 503);
    await enqueueDeliveries(pool, [
      {
        dedupeKey: 'stop-msg',
        priority: 0,
        chatId: '3002',
        messageText: 'secret',
        addresses: [addrA],
      },
    ]);
    expect(await deleteAllByChat(pool, '3002')).toBe(1);
    const stopRow = (
      await pool.query(
        `SELECT status, chat_id, message_text, addresses, last_error
         FROM tg_notify_deliveries WHERE dedupe_key = 'stop-msg'`,
      )
    ).rows[0];
    expect(stopRow).toEqual({
      status: 'dropped',
      chat_id: null,
      message_text: null,
      addresses: null,
      last_error: 'chat_removed',
    });

    // Re-binding an address to a new chat scrubs pending deliveries queued for the previous chat.
    await seedSub(addrA, '3003', 504);
    await enqueueDeliveries(pool, [
      {
        dedupeKey: 'move-msg',
        priority: 0,
        chatId: '3003',
        messageText: 'old chat alert',
        addresses: [addrA],
      },
    ]);
    const token = generateBindToken();
    await pool.query(
      `INSERT INTO tg_bind_tokens (
         token_hash, address, app_domain, chain_id, nonce, deadline, signature, sig_version, expires_at
       )
       VALUES ($1, $2, $3, 11155111, $4, $5, $6, 1, $7)`,
      [
        hashBindToken(token),
        addrA,
        APP_DOMAIN,
        nonceHex(505),
        NOW_S + 300,
        `0x${'aa'.repeat(65)}`,
        new Date(NOW_MS + 300_000).toISOString(),
      ],
    );
    const moved = await consumeBindToken(pool, {
      tokenHash: hashBindToken(token),
      chatId: '3004',
      nowMs: NOW_MS,
    });
    expect(moved.status).toBe('bound');
    const moveRow = (
      await pool.query(
        `SELECT status, chat_id, message_text, addresses
         FROM tg_notify_deliveries WHERE dedupe_key = 'move-msg'`,
      )
    ).rows[0];
    expect(moveRow).toEqual({
      status: 'dropped',
      chat_id: null,
      message_text: null,
      addresses: null,
    });
  });
});
