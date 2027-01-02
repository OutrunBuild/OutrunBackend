import { privateKeyToAccount } from 'viem/accounts';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import { loadAccountApiConfig } from '../../src/account/config.ts';
import { createAccountServer, type AccountServer } from '../../src/account/server.ts';
import {
  MemoryRateLimitStore,
  RateLimitBackendError,
  type RateLimitStore,
} from '../../src/http/rate-limit.ts';
import {
  CREATE_REFERRAL_CODE_TYPES,
  REFERRAL_CREATE_ACTION,
  referralTypedDataDomain,
} from '../../src/referral/auth.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
const describeDb = describe.skipIf(!databaseUrl);

const TOKEN = 'test-referral-api-token-at-least-32-chars';
const APP_DOMAIN = 'outrun.build';
const ACCOUNT_A = privateKeyToAccount(
  '0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80',
);
const ACCOUNT_B = privateKeyToAccount(
  '0x59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d',
);

async function signPayload(
  account: ReturnType<typeof privateKeyToAccount>,
  overrides: {
    appDomain?: string;
    chainId?: number;
    deadline?: number;
    nonce?: `0x${string}`;
  } = {},
) {
  const appDomain = overrides.appDomain ?? APP_DOMAIN;
  const chainId = overrides.chainId ?? 11155111;
  const deadline = overrides.deadline ?? Math.floor(Date.now() / 1000) + 300;
  const nonce = overrides.nonce ?? (`0x${'cc'.repeat(32)}` as `0x${string}`);
  const signature = await account.signTypedData({
    domain: referralTypedDataDomain(chainId),
    types: CREATE_REFERRAL_CODE_TYPES,
    primaryType: 'CreateReferralCode',
    message: {
      appDomain,
      account: account.address,
      action: REFERRAL_CREATE_ACTION,
      nonce,
      deadline: BigInt(deadline),
    },
  });
  return {
    account: account.address,
    appDomain,
    chainId,
    action: REFERRAL_CREATE_ACTION,
    nonce,
    deadline,
    signature,
  };
}

describeDb('account HTTP API server (referral routes)', () => {
  const getPool = useDbSuite(['referral_codes']);
  let server: AccountServer;
  let baseUrl: string;
  let limiter: MemoryRateLimitStore;

  beforeAll(async () => {
    limiter = new MemoryRateLimitStore(60_000);
    const config = loadAccountApiConfig({
      ACCOUNT_API_TOKEN: TOKEN,
      ACCOUNT_APP_DOMAIN: APP_DOMAIN,
      ACCOUNT_RATE_IP_MAX: '20',
      ACCOUNT_RATE_ADDRESS_MAX: '10',
      ACCOUNT_RATE_GLOBAL_MAX: '100',
    });
    server = createAccountServer({ pool: getPool(), config, rateLimitStore: limiter });
    const port = await server.start(0, '127.0.0.1');
    baseUrl = `http://127.0.0.1:${port}`;
  });

  beforeEach(() => {
    limiter.reset();
  });

  afterAll(async () => {
    await server.close();
  });

  const authHeaders = (extra: Record<string, string> = {}) => ({
    authorization: `Bearer ${TOKEN}`,
    ...extra,
  });

  it('rejects unauthenticated requests, responds to /v1/account/health, and returns 503 on /v1/notify/* when Telegram bot is unconfigured', async () => {
    const noAuth = await fetch(`${baseUrl}/v1/account/health`);
    expect(noAuth.status).toBe(401);

    const wrongAuth = await fetch(`${baseUrl}/v1/account/health`, {
      headers: { authorization: 'Bearer wrong-token' },
    });
    expect(wrongAuth.status).toBe(401);

    const ok = await fetch(`${baseUrl}/v1/account/health`, { headers: authHeaders() });
    expect(ok.status).toBe(200);
    expect(await ok.json()).toEqual({ ok: true, notifyEnabled: false });

    const notifyDisabled = await fetch(`${baseUrl}/v1/notify/accounts/${ACCOUNT_A.address}`, {
      headers: authHeaders(),
    });
    expect(notifyDisabled.status).toBe(503);
  });

  it('creates a short code with EIP-712 proof, serves idempotently, caches hits, and never caches 404', async () => {
    // Unknown account returns null (not 404)
    const beforeAcct = await fetch(`${baseUrl}/v1/referral/accounts/${ACCOUNT_A.address}`, {
      headers: authHeaders(),
    });
    expect(beforeAcct.status).toBe(200);
    expect(await beforeAcct.json()).toEqual({
      code: null,
      address: ACCOUNT_A.address,
      createdAt: null,
    });

    // Missing code returns 404
    const missing = await fetch(`${baseUrl}/v1/referral/codes/K9X2M7P4`, {
      headers: authHeaders(),
    });
    expect(missing.status).toBe(404);

    // Create code -> 201
    const payload = await signPayload(ACCOUNT_A);
    const createdRes = await fetch(`${baseUrl}/v1/referral/codes`, {
      method: 'POST',
      headers: authHeaders({ 'content-type': 'application/json' }),
      body: JSON.stringify(payload),
    });
    expect(createdRes.status).toBe(201);
    const createdBody = (await createdRes.json()) as {
      code: string;
      address: string;
      createdAt: string;
      created: boolean;
    };
    expect(createdBody.created).toBe(true);
    expect(createdBody.address).toBe(ACCOUNT_A.address);
    expect(createdBody.code).toMatch(/^[0-9A-HJKMNP-TV-Z]{8}$/);

    // Second POST is idempotent -> 200 with same code
    const repeatRes = await fetch(`${baseUrl}/v1/referral/codes`, {
      method: 'POST',
      headers: authHeaders({ 'content-type': 'application/json' }),
      body: JSON.stringify(payload),
    });
    expect(repeatRes.status).toBe(200);
    const repeatBody = (await repeatRes.json()) as typeof createdBody;
    expect(repeatBody.created).toBe(false);
    expect(repeatBody.code).toBe(createdBody.code);

    // Lowercase lookup normalizes and resolves from cache/DB
    const lookupRes = await fetch(
      `${baseUrl}/v1/referral/codes/${createdBody.code.toLowerCase()}`,
      { headers: authHeaders() },
    );
    expect(lookupRes.status).toBe(200);
    expect(await lookupRes.json()).toEqual({
      code: createdBody.code,
      address: ACCOUNT_A.address,
      createdAt: createdBody.createdAt,
    });

    // Account lookup now returns the code
    const afterAcct = await fetch(
      `${baseUrl}/v1/referral/accounts/${ACCOUNT_A.address.toLowerCase()}`,
      { headers: authHeaders() },
    );
    expect(afterAcct.status).toBe(200);
    expect(await afterAcct.json()).toEqual({
      code: createdBody.code,
      address: ACCOUNT_A.address,
      createdAt: createdBody.createdAt,
    });
  });

  it('rejects expired signatures, wrong appDomain, unsupported chainId, and invalid signature', async () => {
    const expired = await signPayload(ACCOUNT_A, {
      deadline: Math.floor(Date.now() / 1000) - 10,
    });
    const expiredRes = await fetch(`${baseUrl}/v1/referral/codes`, {
      method: 'POST',
      headers: authHeaders({ 'content-type': 'application/json' }),
      body: JSON.stringify(expired),
    });
    expect(expiredRes.status).toBe(401);
    expect(((await expiredRes.json()) as { error: { code: string } }).error.code).toBe(
      'EXPIRED_SIGNATURE',
    );

    const wrongDomain = await signPayload(ACCOUNT_A, { appDomain: 'phishing.invalid' });
    const domainRes = await fetch(`${baseUrl}/v1/referral/codes`, {
      method: 'POST',
      headers: authHeaders({ 'content-type': 'application/json' }),
      body: JSON.stringify(wrongDomain),
    });
    expect(domainRes.status).toBe(401);
    expect(((await domainRes.json()) as { error: { code: string } }).error.code).toBe(
      'INVALID_SIGNATURE',
    );

    const wrongChain = await signPayload(ACCOUNT_A, { chainId: 999_999 });
    const chainRes = await fetch(`${baseUrl}/v1/referral/codes`, {
      method: 'POST',
      headers: authHeaders({ 'content-type': 'application/json' }),
      body: JSON.stringify(wrongChain),
    });
    expect(chainRes.status).toBe(400);

    const forged = await signPayload(ACCOUNT_A);
    forged.account = ACCOUNT_B.address;
    // Repeated forged submissions must not exhaust ACCOUNT_B's per-account rate-limit bucket
    for (let i = 0; i < 12; i += 1) {
      const forgedRes = await fetch(`${baseUrl}/v1/referral/codes`, {
        method: 'POST',
        headers: authHeaders({
          'content-type': 'application/json',
          'x-forwarded-for': `203.0.113.${i + 1}`,
        }),
        body: JSON.stringify(forged),
      });
      expect(forgedRes.status).toBe(401);
    }
    const legitimate = await signPayload(ACCOUNT_B);
    const okRes = await fetch(`${baseUrl}/v1/referral/codes`, {
      method: 'POST',
      headers: authHeaders({
        'content-type': 'application/json',
        'x-forwarded-for': '198.51.100.1',
      }),
      body: JSON.stringify(legitimate),
    });
    expect(okRes.status).toBe(201);
  });

  it('fails closed with 503 when shared rate-limit backend is unavailable', async () => {
    const brokenLimiter: RateLimitStore = {
      async consumeMany() {
        throw new RateLimitBackendError('redis down');
      },
      async consume() {
        throw new RateLimitBackendError('redis down');
      },
    };
    const config = loadAccountApiConfig({
      ACCOUNT_API_TOKEN: TOKEN,
      ACCOUNT_APP_DOMAIN: APP_DOMAIN,
    });
    const isolated = createAccountServer({
      pool: getPool(),
      config,
      rateLimitStore: brokenLimiter,
    });
    const port = await isolated.start(0, '127.0.0.1');
    try {
      const payload = await signPayload(ACCOUNT_A);
      const res = await fetch(`http://127.0.0.1:${port}/v1/referral/codes`, {
        method: 'POST',
        headers: authHeaders({ 'content-type': 'application/json' }),
        body: JSON.stringify(payload),
      });
      expect(res.status).toBe(503);
      expect(((await res.json()) as { error: { code: string } }).error.code).toBe(
        'RATE_LIMIT_UNAVAILABLE',
      );
    } finally {
      await isolated.close();
    }
  });
});
