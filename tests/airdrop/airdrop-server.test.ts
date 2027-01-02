import type { Logger } from 'pino';
import { describe, expect, it, vi } from 'vitest';

import { createAirdropServer } from '../../src/airdrop/server.ts';
import { RateLimiter } from '../../src/http/rate-limit.ts';
import { AirdropError } from '../../src/airdrop/errors.ts';
import type { AirdropConfig } from '../../src/airdrop/config.ts';
import type { AirdropService, VerifiedRateLimitSubject } from '../../src/airdrop/service.ts';
import {
  API_TOKEN,
  FIXTURE_EVM_0,
  FIXTURE_SOLANA,
  buildConfig,
  deferred,
} from '../helpers/airdrop-fixtures.ts';

const EVM_1 = '0x1111111111111111111111111111111111111111' as `0x${string}`;
const EVM_2 = '0x2222222222222222222222222222222222222222' as `0x${string}`;
const SOLANA_1 = FIXTURE_SOLANA;
const SOLANA_2 = 'FAe4sisG95oZ42w7buUn5qEE4TAnfTTFPiguZUHmhiF2';

type OnVerified = (subject: VerifiedRateLimitSubject) => void | Promise<void>;

function evmSubject(body: unknown): VerifiedRateLimitSubject {
  const record = body !== null && typeof body === 'object' ? (body as Record<string, unknown>) : {};
  return typeof record.account === 'string' ? { evmAddress: record.account } : {};
}

function bindingSubject(body: unknown): VerifiedRateLimitSubject {
  const record = body !== null && typeof body === 'object' ? (body as Record<string, unknown>) : {};
  const subject: VerifiedRateLimitSubject = {};
  if (typeof record.evmAddress === 'string') subject.evmAddress = record.evmAddress;
  if (typeof record.solanaAddress === 'string') subject.solanaAddress = record.solanaAddress;
  return subject;
}

function makeConfig(rateLimit?: Partial<AirdropConfig['rateLimit']>): AirdropConfig {
  return buildConfig(EVM_1, EVM_2, {
    apiToken: API_TOKEN,
    apiPort: 0,
    rateLimit: {
      windowMs: 60_000,
      globalMax: 100,
      perAddressMax: 100,
      perSolanaMax: 100,
      ...rateLimit,
    },
  });
}

interface FakeService {
  service: AirdropService;
  calls: {
    getConfig: ReturnType<typeof vi.fn>;
    getAccount: ReturnType<typeof vi.fn>;
    getAccountVouchers: ReturnType<typeof vi.fn>;
    getSolanaAccount: ReturnType<typeof vi.fn>;
    lookupSolanaBinding: ReturnType<typeof vi.fn>;
    authorizeMerkle: ReturnType<typeof vi.fn>;
    reportMerkleClaim: ReturnType<typeof vi.fn>;
    bindSolana: ReturnType<typeof vi.fn>;
    authorizeVoucher: ReturnType<typeof vi.fn>;
    reportVoucherClaim: ReturnType<typeof vi.fn>;
  };
}

function fakeService(
  overrides: Partial<Record<keyof FakeService['calls'], unknown>> = {},
): FakeService {
  const calls = {
    getConfig: vi.fn(async () => ({ tokenSymbol: 'crUUSD', claimChains: [] })),
    getAccount: vi.fn(async (address: string) => ({ account: address, eligible: true })),
    getAccountVouchers: vi.fn(async (body: unknown, options?: { onVerified?: OnVerified }) => {
      await options?.onVerified?.(evmSubject(body));
      return {
        environment: 'testnet',
        poolId: '1',
        account: evmSubject(body).evmAddress ?? EVM_1,
        solanaVouchers: [],
      };
    }),
    getSolanaAccount: vi.fn(async (address: string) => ({ solanaAddress: address })),
    lookupSolanaBinding: vi.fn(async (body: unknown, options?: { onVerified?: OnVerified }) => {
      const record =
        body !== null && typeof body === 'object' ? (body as Record<string, unknown>) : {};
      const solanaAddress =
        typeof record.solanaAddress === 'string' ? record.solanaAddress : SOLANA_1;
      await options?.onVerified?.({ solanaAddress });
      return {
        environment: 'testnet',
        poolId: '1',
        solanaAddress,
        bound: false,
        binding: null,
        voucher: null,
      };
    }),
    authorizeMerkle: vi.fn(async (body: unknown, options?: { onVerified?: OnVerified }) => {
      await options?.onVerified?.(evmSubject(body));
      return { ok: true, route: 'merkle', body };
    }),
    reportMerkleClaim: vi.fn(
      async (body: unknown, options?: { reserveReport?: () => Promise<void> }) => {
        await options?.reserveReport?.();
        return { ok: true, route: 'merkle-claim', body };
      },
    ),
    bindSolana: vi.fn(async (body: unknown, options?: { onVerified?: OnVerified }) => {
      await options?.onVerified?.(bindingSubject(body));
      return { ok: true, route: 'bind', body };
    }),
    authorizeVoucher: vi.fn(async (body: unknown, options?: { onVerified?: OnVerified }) => {
      await options?.onVerified?.(evmSubject(body));
      return { ok: true, route: 'voucher', body };
    }),
    reportVoucherClaim: vi.fn(
      async (body: unknown, options?: { reserveReport?: () => Promise<void> }) => {
        await options?.reserveReport?.();
        return {
          ok: true,
          route: 'voucher-claim',
          body,
        };
      },
    ),
  };
  for (const [name, impl] of Object.entries(overrides)) {
    calls[name as keyof FakeService['calls']].mockImplementation(impl as never);
  }
  return {
    service: { config: makeConfig(), pool: {}, ...calls } as unknown as AirdropService,
    calls,
  };
}

function fakeLog(): Logger & {
  infos: Array<Record<string, unknown>>;
  errors: Array<Record<string, unknown>>;
} {
  const infos: Array<Record<string, unknown>> = [];
  const errors: Array<Record<string, unknown>> = [];
  return {
    infos,
    errors,
    info: (object: Record<string, unknown>) => {
      infos.push(object);
    },
    error: (object: Record<string, unknown>) => {
      errors.push(object);
    },
    warn: () => {},
  } as unknown as Logger & {
    infos: Array<Record<string, unknown>>;
    errors: Array<Record<string, unknown>>;
  };
}

async function withServer(
  fake: FakeService,
  config: AirdropConfig,
  run: (baseUrl: string, server: ReturnType<typeof createAirdropServer>) => Promise<void>,
  log?: Logger,
): Promise<void> {
  const server = createAirdropServer({ service: fake.service, config, logger: log });
  const port = await server.start(0, '127.0.0.1');
  try {
    await run(`http://127.0.0.1:${port}`, server);
  } finally {
    await server.close();
  }
}

function authHeaders(extra: Record<string, string> = {}): Record<string, string> {
  return { authorization: `Bearer ${API_TOKEN}`, ...extra };
}

async function post(
  baseUrl: string,
  path: string,
  body: unknown,
  headers: Record<string, string> = authHeaders(),
): Promise<Response> {
  return await fetch(`${baseUrl}${path}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...headers },
    body: JSON.stringify(body),
  });
}

describe('RateLimiter', () => {
  it('validates its window and performs atomic multi-key accounting', () => {
    expect(() => new RateLimiter(0)).toThrow(/positive number/);
    expect(() => new RateLimiter(Number.NaN)).toThrow(/positive number/);
    expect(() => new RateLimiter(-1)).toThrow(/positive number/);
    let now = 0;
    const limiter = new RateLimiter(10_000, () => now);
    expect(
      limiter.consumeMany([
        { key: 'a', max: 2 },
        { key: 'b', max: 1 },
      ]),
    ).toEqual({ allowed: true, retryAfterSeconds: 0 });
    expect(limiter.hasCapacity([{ key: 'a', max: 2 }])).toEqual({
      allowed: true,
      retryAfterSeconds: 0,
    });
    expect(
      limiter.consumeMany([
        { key: 'a', max: 2 },
        { key: 'b', max: 1 },
      ]).allowed,
    ).toBe(false);
    // Failed multi-key consume must not consume 'a'.
    expect(limiter.hasCapacity([{ key: 'a', max: 2 }])).toEqual({
      allowed: true,
      retryAfterSeconds: 0,
    });
    expect(limiter.consume('a', 2).allowed).toBe(true);
    expect(limiter.consume('a', 2).allowed).toBe(false);
    now = 3000;
    expect(limiter.hasCapacity([{ key: 'a', max: 2 }])).toEqual({
      allowed: false,
      retryAfterSeconds: 7,
    });
    expect(
      limiter.consumeMany([
        { key: 'a', max: 2 },
        { key: 'a', max: 2 },
      ]).allowed,
    ).toBe(false);
    now = 10_001;
    expect(limiter.consume('a', 2).allowed).toBe(true);
    limiter.reset();
    expect(limiter.hasCapacity([{ key: 'a', max: 1 }]).allowed).toBe(true);

    let clock = 0;
    const capped = new RateLimiter(10_000, () => clock, 2);
    expect(capped.consume('k1', 5).allowed).toBe(true);
    expect(capped.consume('k2', 5).allowed).toBe(true);
    expect(capped.consume('k3', 5).allowed).toBe(true);
    clock += 1;
    expect(capped.consume('k1', 5).allowed).toBe(true);
    const longKey = 'x'.repeat(300);
    expect(capped.consume(longKey, 1).allowed).toBe(true);
    expect(capped.consume(longKey, 1).allowed).toBe(false);

    clock = 0;
    const mixedWindows = new RateLimiter(1_000, () => clock, 2);
    expect(
      mixedWindows.consumeMany([{ key: 'lookup-nonce', max: 1, windowMs: 10_000 }]).allowed,
    ).toBe(true);
    expect(mixedWindows.consume('short-window', 1).allowed).toBe(true);
    clock = 2_000;
    expect(mixedWindows.consume('new-bucket', 1).allowed).toBe(true);
    expect(
      mixedWindows.consumeMany([{ key: 'lookup-nonce', max: 1, windowMs: 10_000 }]).allowed,
    ).toBe(false);
  });
});

describe('claim HTTP routes and auth', () => {
  it('requires bearer tokens, omits CORS and decodes path parameters safely', async () => {
    const fake = fakeService();
    const config = makeConfig();
    await withServer(fake, config, async (baseUrl) => {
      const unauthorized = await fetch(`${baseUrl}/v1/airdrop/config`);
      expect(unauthorized.status).toBe(401);
      expect(unauthorized.headers.get('access-control-allow-origin')).toBeNull();
      const unauthorizedBody = (await unauthorized.json()) as {
        error: { code: string };
        requestId: string;
      };
      expect(unauthorizedBody.error.code).toBe('UNAUTHORIZED');
      expect(unauthorizedBody.requestId).toBeTruthy();

      for (const headers of [
        { authorization: 'Bearer wrong' },
        { authorization: `Bearer ${'x'.repeat(API_TOKEN.length)}` },
        { authorization: `Basic ${API_TOKEN}` },
      ]) {
        const response = await fetch(`${baseUrl}/v1/airdrop/config`, { headers });
        expect(response.status).toBe(401);
      }
      const options = await fetch(`${baseUrl}/v1/airdrop/config`, { method: 'OPTIONS' });
      expect(options.status).toBe(401);
      const unauthNotFound = await fetch(`${baseUrl}/v1/airdrop/missing`);
      expect(unauthNotFound.status).toBe(401);

      const ok = await fetch(`${baseUrl}/v1/airdrop/config`, { headers: authHeaders() });
      expect(ok.status).toBe(200);
      expect(ok.headers.get('access-control-allow-origin')).toBeNull();
      expect(await ok.json()).toEqual({ tokenSymbol: 'crUUSD', claimChains: [] });
      expect(fake.calls.getConfig).toHaveBeenCalledOnce();

      const accountRes = await fetch(`${baseUrl}/v1/airdrop/accounts/${EVM_1}`, {
        headers: authHeaders(),
      });
      expect(accountRes.status).toBe(200);
      expect(fake.calls.getAccount).toHaveBeenCalledWith(EVM_1);

      const encodedRes = await fetch(`${baseUrl}/v1/airdrop/accounts/%30x1111`, {
        headers: authHeaders(),
      });
      expect(encodedRes.status).toBe(200);
      expect(fake.calls.getAccount).toHaveBeenCalledWith('0x1111');

      const solanaRes = await fetch(`${baseUrl}/v1/airdrop/solana/${SOLANA_1}`, {
        headers: authHeaders(),
      });
      expect(solanaRes.status).toBe(200);
      expect(fake.calls.getSolanaAccount).toHaveBeenCalledWith(SOLANA_1);

      for (const path of ['/v1/airdrop/accounts/%zz', '/v1/airdrop/solana/%zz']) {
        const bad = await fetch(`${baseUrl}${path}`, { headers: authHeaders() });
        expect(bad.status).toBe(400);
        const body = (await bad.json()) as { error: { code: string } };
        expect(body.error.code).toBe('INVALID_REQUEST');
      }

      const unknownGet = await fetch(`${baseUrl}/v1/airdrop/unknown`, { headers: authHeaders() });
      expect(unknownGet.status).toBe(404);
      const unknownPost = await post(baseUrl, '/v1/airdrop/unknown', {});
      expect(unknownPost.status).toBe(404);
      const put = await fetch(`${baseUrl}/v1/airdrop/config`, {
        method: 'PUT',
        headers: authHeaders(),
      });
      expect(put.status).toBe(404);
    });
  });

  it('coalesces concurrent account reads for the same address', async () => {
    const gate = deferred<{ account: string; eligible: boolean }>();
    const started = deferred<void>();
    const fake = fakeService({
      getAccount: async () => {
        started.resolve();
        return await gate.promise;
      },
    });
    await withServer(fake, makeConfig(), async (baseUrl) => {
      const first = fetch(`${baseUrl}/v1/airdrop/accounts/${EVM_1}`, {
        headers: authHeaders(),
      });
      await started.promise;
      const second = fetch(`${baseUrl}/v1/airdrop/accounts/${EVM_1}`, {
        headers: authHeaders(),
      });
      await new Promise((resolve) => setTimeout(resolve, 50));
      gate.resolve({ account: EVM_1, eligible: true });
      const responses = await Promise.all([first, second]);
      expect(responses.map((response) => response.status)).toEqual([200, 200]);
      expect(fake.calls.getAccount).toHaveBeenCalledOnce();
    });
  });

  it('fails fast when the in-flight handler bound is reached', async () => {
    const gate = deferred<{ account: string; eligible: boolean }>();
    const started = deferred<void>();
    const fake = fakeService({
      getAccount: async () => {
        started.resolve();
        return await gate.promise;
      },
    });
    await withServer(fake, { ...makeConfig(), maxInFlight: 1 }, async (baseUrl) => {
      const first = fetch(`${baseUrl}/v1/airdrop/accounts/${EVM_1}`, {
        headers: authHeaders(),
      });
      await started.promise;
      const busy = await fetch(`${baseUrl}/v1/airdrop/accounts/${EVM_2}`, {
        headers: authHeaders(),
      });
      expect(busy.status).toBe(429);
      expect(busy.headers.get('retry-after')).toBe('1');
      gate.resolve({ account: EVM_1, eligible: true });
      expect((await first).status).toBe(200);
    });
  });

  it('bounds unauthenticated request flood and suppresses repeated unauthorized audit logs', async () => {
    const fake = fakeService();
    const log = fakeLog();
    await withServer(
      fake,
      makeConfig(),
      async (baseUrl) => {
        for (let index = 0; index < 30; index += 1) {
          const response = await fetch(`${baseUrl}/v1/airdrop/config`, {
            headers: { 'x-forwarded-for': '203.0.113.10' },
          });
          expect(response.status).toBe(401);
        }
        const limited = await fetch(`${baseUrl}/v1/airdrop/config`, {
          headers: { 'x-forwarded-for': '203.0.113.10' },
        });
        expect(limited.status).toBe(429);
        expect(limited.headers.get('retry-after')).toBeTruthy();
        expect(((await limited.json()) as { error: { code: string } }).error.code).toBe(
          'RATE_LIMITED',
        );
      },
      log,
    );
    expect(log.infos).toHaveLength(30);
  });

  it('validates POST bodies and forwards all POST routes', async () => {
    const fake = fakeService();
    const config = makeConfig();
    await withServer(fake, config, async (baseUrl) => {
      const empty = await fetch(`${baseUrl}/v1/airdrop/merkle/authorizations`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', ...authHeaders() },
        body: '   ',
      });
      expect(empty.status).toBe(400);
      expect(((await empty.json()) as { error: { code: string } }).error.code).toBe(
        'INVALID_REQUEST',
      );
      const malformed = await fetch(`${baseUrl}/v1/airdrop/merkle/authorizations`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', ...authHeaders() },
        body: '{bad',
      });
      expect(malformed.status).toBe(400);
      const tooLarge = await fetch(`${baseUrl}/v1/airdrop/merkle/authorizations`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', ...authHeaders() },
        body: JSON.stringify({ account: EVM_1, padding: 'x'.repeat(70_000) }),
      });
      expect(tooLarge.status).toBe(400);
      expect(((await tooLarge.json()) as { error: { message: string } }).error.message).toMatch(
        /too large/,
      );

      const routes: Array<[string, keyof FakeService['calls'], unknown]> = [
        ['/v1/airdrop/merkle/authorizations', 'authorizeMerkle', { account: EVM_1 }],
        ['/v1/airdrop/merkle/claims', 'reportMerkleClaim', { account: EVM_1, txHash: '0x' }],
        [
          '/v1/airdrop/solana/bindings',
          'bindSolana',
          { evmAddress: EVM_1, solanaAddress: SOLANA_1 },
        ],
        ['/v1/airdrop/vouchers/authorizations', 'authorizeVoucher', { account: EVM_1 }],
        ['/v1/airdrop/vouchers/claims', 'reportVoucherClaim', { account: EVM_1 }],
      ];
      for (const [path, method, body] of routes) {
        const response = await post(baseUrl, path, body);
        expect(response.status, path).toBe(200);
        expect(fake.calls[method].mock.calls[0]?.[0]).toEqual(body);
      }
    });
  });

  it('rejects replayed wallet lookup nonces while allowing fresh ones', async () => {
    const fake = fakeService();
    const deadline = Math.floor(Date.now() / 1_000) + 300;
    const nonce = `0x${'11'.repeat(32)}`;
    await withServer(fake, makeConfig(), async (baseUrl) => {
      const body = {
        account: EVM_1,
        chainId: 11155111,
        nonce,
        deadline,
      };
      expect((await post(baseUrl, '/v1/airdrop/accounts/vouchers', body)).status).toBe(200);
      const replayed = await post(baseUrl, '/v1/airdrop/accounts/vouchers', body);
      expect(replayed.status).toBe(429);
      expect(((await replayed.json()) as { error: { code: string } }).error.code).toBe(
        'RATE_LIMITED',
      );
      expect(
        (
          await post(baseUrl, '/v1/airdrop/accounts/vouchers', {
            ...body,
            nonce: `0x${'12'.repeat(32)}`,
          })
        ).status,
      ).toBe(200);
    });
  });

  it('maps AirdropError envelopes, retry headers and scrubbed internal errors', async () => {
    const config = makeConfig();
    const log = fakeLog();
    const pending = fakeService({
      authorizeMerkle: async () => {
        throw new AirdropError('TX_PENDING', 'transaction is not finalized yet', { block: '1' });
      },
      bindSolana: async () => {
        throw new AirdropError('CHAIN_LOCK_CONFLICT', 'locked', { lockedChainId: 84532 });
      },
      authorizeVoucher: async () => {
        throw new AirdropError('RATE_LIMITED', 'slow down', { retryAfter: 5 });
      },
      reportVoucherClaim: async () => {
        throw new AirdropError('RATE_LIMITED', 'slow down', { retryAfter: 'abc' });
      },
      reportMerkleClaim: async () => {
        throw new Error('boom https://rpc.example/key-1234567890123456?apikey=secret');
      },
    });
    await withServer(
      pending,
      config,
      async (baseUrl) => {
        const pendingRes = await post(baseUrl, '/v1/airdrop/merkle/authorizations', {});
        expect(pendingRes.status).toBe(202);
        const pendingBody = (await pendingRes.json()) as {
          error: { code: string; message: string; details: Record<string, unknown> };
          requestId: string;
        };
        expect(pendingBody.error).toEqual({
          code: 'TX_PENDING',
          message: 'transaction is not finalized yet',
          details: { block: '1' },
        });
        expect(pendingBody.requestId).toBeTruthy();

        const lockRes = await post(baseUrl, '/v1/airdrop/solana/bindings', {});
        expect(lockRes.status).toBe(409);
        const lockBody = (await lockRes.json()) as {
          error: { code: string; details: { lockedChainId: number } };
        };
        expect(lockBody.error.code).toBe('CHAIN_LOCK_CONFLICT');
        expect(lockBody.error.details.lockedChainId).toBe(84532);

        const rateLimited = await post(baseUrl, '/v1/airdrop/vouchers/authorizations', {});
        expect(rateLimited.status).toBe(429);
        expect(rateLimited.headers.get('retry-after')).toBe('5');
        const badRate = await post(baseUrl, '/v1/airdrop/vouchers/claims', {});
        expect(badRate.status).toBe(429);
        expect(badRate.headers.get('retry-after')).toBe('1');

        const crash = await post(baseUrl, '/v1/airdrop/merkle/claims', {});
        expect(crash.status).toBe(500);
        const crashBody = (await crash.json()) as {
          error: { code: string; message: string };
          requestId: string;
        };
        expect(crashBody.error.code).toBe('INTERNAL_ERROR');
        expect(crashBody.error.message).toBe('internal error');
        expect(log.errors).toHaveLength(1);
        expect(String(log.errors[0]?.error)).not.toContain('secret');
        expect(String(log.errors[0]?.error)).not.toContain('key-1234567890123456');
        expect(String(log.infos.at(-1)?.path)).toBe('/v1/airdrop/merkle/claims');
        expect(log.infos.at(-1)).toMatchObject({ status: 500, errorCode: 'INTERNAL_ERROR' });
        expect(JSON.stringify(log.infos)).not.toContain(API_TOKEN);
      },
      log,
    );
  });
});

describe('claim HTTP rate limiting', () => {
  it('does not charge subject buckets for pre-verification failures or GET routes', async () => {
    const victim = FIXTURE_EVM_0;
    let mode: 'invalid' | 'ok' = 'invalid';
    const fake = fakeService({
      authorizeMerkle: async (body: unknown, options?: { onVerified?: OnVerified }) => {
        if (mode === 'invalid') {
          throw new AirdropError('INVALID_SIGNATURE', 'invalid');
        }
        await options?.onVerified?.(evmSubject(body));
        return { ok: true };
      },
    });
    const config = makeConfig({ perAddressMax: 2, globalMax: 100 });
    await withServer(fake, config, async (baseUrl) => {
      for (let index = 0; index < 6; index += 1) {
        const res = await post(baseUrl, '/v1/airdrop/merkle/authorizations', {
          account: victim,
        });
        expect(res.status).toBe(400);
      }
      expect(fake.calls.authorizeMerkle).toHaveBeenCalledTimes(6);
      const get = await fetch(`${baseUrl}/v1/airdrop/accounts/${victim}`, {
        headers: authHeaders(),
      });
      expect(get.status).toBe(200);

      mode = 'ok';
      const first = await post(baseUrl, '/v1/airdrop/merkle/authorizations', { account: victim });
      expect(first.status).toBe(200);
      const second = await post(baseUrl, '/v1/airdrop/merkle/authorizations', {
        account: victim.toUpperCase().replace('0X', '0x'),
      });
      expect(second.status).toBe(200);
      const before = fake.calls.authorizeMerkle.mock.calls.length;
      const limited = await post(baseUrl, '/v1/airdrop/vouchers/authorizations', {
        account: victim,
      });
      expect(limited.status).toBe(429);
      expect(limited.headers.get('retry-after')).toBeTruthy();
      expect(fake.calls.authorizeMerkle.mock.calls.length).toBe(before);
      expect(fake.calls.authorizeVoucher).toHaveBeenCalledTimes(1);
      const getAfter = await fetch(`${baseUrl}/v1/airdrop/accounts/${victim}`, {
        headers: authHeaders(),
      });
      expect(getAfter.status).toBe(200);
    });
  });

  it('exempts failures before verification and charges post-verification failures', async () => {
    const codes = [
      'INVALID_REQUEST',
      'INVALID_SIGNATURE',
      'INTENT_EXPIRED',
      'CONFIG_MISMATCH',
      'RPC_UNAVAILABLE',
      'SIGNER_UNAVAILABLE',
      'UNAUTHORIZED',
      'NOT_FOUND',
      'CHAIN_NOT_SUPPORTED',
    ];
    let shouldThrow = true;
    let currentCode = 'INVALID_SIGNATURE';
    const fake = fakeService({
      authorizeMerkle: async (body: unknown, options?: { onVerified?: OnVerified }) => {
        if (shouldThrow) throw new AirdropError(currentCode as never, 'nope');
        await options?.onVerified?.(evmSubject(body));
        return { ok: true };
      },
    });
    const config = makeConfig({ perAddressMax: 1, globalMax: 1000 });
    await withServer(fake, config, async (baseUrl) => {
      let index = 0;
      for (const code of codes) {
        currentCode = code;
        shouldThrow = true;
        index += 1;
        const account = `0x${(index + 0x1000).toString(16).padStart(40, '0')}`;
        const failed = await post(baseUrl, '/v1/airdrop/merkle/authorizations', { account });
        expect(failed.status).not.toBe(200);
        shouldThrow = false;
        const retry = await post(baseUrl, '/v1/airdrop/merkle/authorizations', { account });
        expect(retry.status, code).toBe(200);
        shouldThrow = true;
      }
    });
    let firstAttempt = true;
    const postVerifyError = fakeService({
      authorizeMerkle: async (body: unknown, options?: { onVerified?: OnVerified }) => {
        await options?.onVerified?.(evmSubject(body));
        if (firstAttempt) {
          firstAttempt = false;
          throw new AirdropError('ALREADY_CLAIMED', 'claimed');
        }
        return { ok: true };
      },
    });
    await withServer(postVerifyError, config, async (baseUrl) => {
      const first = await post(baseUrl, '/v1/airdrop/merkle/authorizations', {
        account: EVM_2,
      });
      expect(first.status).toBe(409);
      const blocked = await post(baseUrl, '/v1/airdrop/merkle/authorizations', {
        account: EVM_2,
      });
      expect(blocked.status).toBe(429);
      expect(postVerifyError.calls.authorizeMerkle).toHaveBeenCalledTimes(2);
    });
  });

  it('does not charge subject buckets for unsigned claim report routes', async () => {
    const fake = fakeService();
    const config = makeConfig({ perAddressMax: 2, globalMax: 1000 });
    const victim = FIXTURE_EVM_0;
    await withServer(fake, config, async (baseUrl) => {
      for (let index = 0; index < 5; index += 1) {
        const merkle = await post(baseUrl, '/v1/airdrop/merkle/claims', {
          account: victim,
          chainId: 11155111,
          txHash: `0x${index.toString(16).padStart(64, '0')}`,
        });
        expect(merkle.status).toBe(200);
        const voucher = await post(baseUrl, '/v1/airdrop/vouchers/claims', {
          account: victim,
          chainId: 11155111,
          voucherId: `0x${(index + 16).toString(16).padStart(64, '0')}`,
        });
        expect(voucher.status).toBe(200);
      }
      expect(fake.calls.reportMerkleClaim).toHaveBeenCalledTimes(5);
      expect(fake.calls.reportVoucherClaim).toHaveBeenCalledTimes(5);

      const merkleAuth = await post(baseUrl, '/v1/airdrop/merkle/authorizations', {
        account: victim,
      });
      expect(merkleAuth.status).toBe(200);
      const bind = await post(baseUrl, '/v1/airdrop/solana/bindings', {
        evmAddress: victim,
        solanaAddress: SOLANA_1,
      });
      expect(bind.status).toBe(200);
    });
  });

  it('atomically reserves report cooldowns by validated chain field and account', async () => {
    const fake = fakeService();
    const config = makeConfig({ reportCooldownMs: 60_000, globalMax: 1000 });
    const victim = FIXTURE_EVM_0;
    const sameTx = `0x${'ab'.repeat(32)}`;
    await withServer(fake, config, async (baseUrl) => {
      const first = await post(baseUrl, '/v1/airdrop/merkle/claims', {
        account: victim,
        chainId: 11155111,
        targetChainId: 84532,
        txHash: sameTx,
      });
      expect(first.status).toBe(200);

      const attempts = await Promise.all(
        Array.from({ length: 4 }, (_, index) =>
          post(baseUrl, '/v1/airdrop/merkle/claims', {
            account: victim,
            chainId: 11155111,
            targetChainId: index % 2 === 0 ? 84532 : 11155111,
            txHash: sameTx,
          }),
        ),
      );
      expect(attempts.map((response) => response.status)).toEqual([429, 429, 429, 429]);

      const otherAccount = await post(baseUrl, '/v1/airdrop/merkle/claims', {
        account: EVM_1,
        chainId: 11155111,
        txHash: sameTx,
      });
      expect(otherAccount.status).toBe(200);
    });
  });

  it('consumes EVM and Solana buckets atomically and enforces per-Solana limits', async () => {
    const fake = fakeService();
    const config = makeConfig({ perAddressMax: 100, perSolanaMax: 1, globalMax: 1000 });
    await withServer(fake, config, async (baseUrl) => {
      const first = await post(baseUrl, '/v1/airdrop/solana/bindings', {
        evmAddress: EVM_1,
        solanaAddress: SOLANA_1,
      });
      expect(first.status).toBe(200);
      const blockedBind = await post(baseUrl, '/v1/airdrop/solana/bindings', {
        evmAddress: EVM_2,
        solanaAddress: SOLANA_1,
      });
      expect(blockedBind.status).toBe(429);
      expect(fake.calls.bindSolana).toHaveBeenCalledTimes(2);
      // EVM_2 was not charged because the atomic subject charge failed on the Solana bucket.
      const evmOk = await post(baseUrl, '/v1/airdrop/merkle/authorizations', { account: EVM_2 });
      expect(evmOk.status).toBe(200);
    });
  });

  it('charges only verified binding subjects and ignores extra account fields', async () => {
    const fake = fakeService();
    const victim = FIXTURE_EVM_0;
    const config = makeConfig({ perAddressMax: 1, perSolanaMax: 1, globalMax: 1000 });
    await withServer(fake, config, async (baseUrl) => {
      const bind = await post(baseUrl, '/v1/airdrop/solana/bindings', {
        evmAddress: EVM_1,
        solanaAddress: SOLANA_1,
        account: victim,
      });
      expect(bind.status).toBe(200);
      expect(fake.calls.bindSolana).toHaveBeenCalledTimes(1);

      const victimAuth = await post(baseUrl, '/v1/airdrop/merkle/authorizations', {
        account: victim,
      });
      expect(victimAuth.status).toBe(200);

      const blockedEvm = await post(baseUrl, '/v1/airdrop/solana/bindings', {
        evmAddress: EVM_1,
        solanaAddress: SOLANA_2,
      });
      expect(blockedEvm.status).toBe(429);
      const blockedSolana = await post(baseUrl, '/v1/airdrop/solana/bindings', {
        evmAddress: EVM_2,
        solanaAddress: SOLANA_1,
      });
      expect(blockedSolana.status).toBe(429);
      expect(fake.calls.bindSolana).toHaveBeenCalledTimes(3);
    });
  });

  it('keeps Solana lookup replay buckets case-sensitive', async () => {
    const fake = fakeService({
      lookupSolanaBinding: async (body: unknown, options?: { onVerified?: OnVerified }) => {
        const record =
          body !== null && typeof body === 'object' ? (body as Record<string, unknown>) : {};
        const solanaAddress =
          typeof record.solanaAddress === 'string' ? record.solanaAddress : SOLANA_1;
        await options?.onVerified?.({ solanaAddress });
        return { solanaAddress, bound: false, binding: null, voucher: null };
      },
    });
    const deadline = Math.floor(Date.now() / 1_000) + 300;
    const nonce = `0x${'21'.repeat(32)}`;
    const config = makeConfig({ perSolanaMax: 100, globalMax: 1000 });
    await withServer(fake, config, async (baseUrl) => {
      // Base58 is case-sensitive: two different addresses that only differ in
      // case must not share one lookup nonce bucket.
      expect(
        (
          await post(baseUrl, '/v1/airdrop/solana/lookup', {
            solanaAddress: SOLANA_1,
            nonce,
            deadline,
          })
        ).status,
      ).toBe(200);
      expect(
        (
          await post(baseUrl, '/v1/airdrop/solana/lookup', {
            solanaAddress: SOLANA_1.toLowerCase(),
            nonce,
            deadline,
          })
        ).status,
      ).toBe(200);
    });
  });

  it('charges only the verified merkle account and ignores extra solanaAddress fields', async () => {
    const fake = fakeService();
    const config = makeConfig({ perAddressMax: 1, perSolanaMax: 1, globalMax: 1000 });
    await withServer(fake, config, async (baseUrl) => {
      const auth = await post(baseUrl, '/v1/airdrop/merkle/authorizations', {
        account: EVM_1,
        solanaAddress: SOLANA_1,
      });
      expect(auth.status).toBe(200);
      const again = await post(baseUrl, '/v1/airdrop/merkle/authorizations', {
        account: EVM_1,
        solanaAddress: SOLANA_2,
      });
      expect(again.status).toBe(429);
      expect(fake.calls.authorizeMerkle).toHaveBeenCalledTimes(2);
      const bind = await post(baseUrl, '/v1/airdrop/solana/bindings', {
        evmAddress: EVM_2,
        solanaAddress: SOLANA_1,
      });
      expect(bind.status).toBe(200);
    });
  });

  it('applies independent read and write global buckets and leaves unknown routes 404', async () => {
    const fake = fakeService();
    const config = makeConfig({ globalMax: 3 });
    await withServer(fake, config, async (baseUrl) => {
      for (let index = 0; index < 5; index += 1) {
        const unauth = await fetch(`${baseUrl}/v1/airdrop/config`);
        expect(unauth.status).toBe(401);
      }
      expect((await fetch(`${baseUrl}/v1/airdrop/config`, { headers: authHeaders() })).status).toBe(
        200,
      );
      expect(
        (await fetch(`${baseUrl}/v1/airdrop/accounts/${EVM_1}`, { headers: authHeaders() })).status,
      ).toBe(200);
      const unknown = await post(baseUrl, '/v1/airdrop/unknown', {});
      expect(unknown.status).toBe(404);
      expect((await fetch(`${baseUrl}/v1/airdrop/config`, { headers: authHeaders() })).status).toBe(
        200,
      );
      expect(fake.calls.getConfig).toHaveBeenCalledTimes(2);
      const limited = await fetch(`${baseUrl}/v1/airdrop/config`, { headers: authHeaders() });
      expect(limited.status).toBe(429);
      expect(limited.headers.get('retry-after')).toBeTruthy();
      const writeStillAvailable = await post(baseUrl, '/v1/airdrop/unknown', {});
      expect(writeStillAvailable.status).toBe(404);
      expect(fake.calls.getConfig).toHaveBeenCalledTimes(2);
    });
  });
});

describe('claim HTTP lifecycle and logging', () => {
  it('waits for in-flight handlers on close', async () => {
    const gate = deferred<{ account: string; eligible: boolean }>();
    const started = deferred<void>();
    const fake = fakeService({
      getAccount: async () => {
        started.resolve();
        return await gate.promise;
      },
    });
    const log = fakeLog();
    const config = makeConfig();
    const server = createAirdropServer({ service: fake.service, config, logger: log });
    const port = await server.start(0, '127.0.0.1');
    const baseUrl = `http://127.0.0.1:${port}`;
    const pendingFetch = fetch(`${baseUrl}/v1/airdrop/accounts/${EVM_1}`, {
      headers: authHeaders(),
    });
    await started.promise;
    let closeResolved = false;
    const closing = server.close().then(() => {
      closeResolved = true;
    });
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(closeResolved).toBe(false);
    gate.resolve({ account: EVM_1, eligible: true });
    const response = await pendingFetch;
    expect(response.status).toBe(200);
    await closing;
    expect(closeResolved).toBe(true);
  });

  it('truncates logged paths for both success and error requests', async () => {
    const log = fakeLog();
    const fake = fakeService({
      getAccount: async () => {
        throw new Error('boom');
      },
    });
    const config = makeConfig();
    await withServer(
      fake,
      config,
      async (baseUrl) => {
        const longPath = `/v1/airdrop/accounts/${'b'.repeat(300)}`;
        const response = await fetch(`${baseUrl}${longPath}`, { headers: authHeaders() });
        expect(response.status).toBe(500);
        const path = String(log.infos.at(-1)?.path);
        expect(path.length).toBeLessThanOrEqual(128);
        expect(path.startsWith('/v1/airdrop/accounts/')).toBe(true);
        expect(String(log.errors.at(-1)?.path).length).toBeLessThanOrEqual(128);
        expect(JSON.stringify(log.infos)).not.toContain(API_TOKEN);
        expect(JSON.stringify(log.errors)).not.toContain(API_TOKEN);
      },
      log,
    );
  });
});
