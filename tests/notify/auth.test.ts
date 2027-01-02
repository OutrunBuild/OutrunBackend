import { describe, expect, it } from 'vitest';
import { privateKeyToAccount } from 'viem/accounts';
import type { Hex } from 'viem';

import {
  NOTIFY_BIND_ACTION,
  NOTIFY_UNBIND_ACTION,
  notifyTypedDataDomain,
  BIND_TELEGRAM_NOTIFY_TYPES,
  generateBindToken,
  hashBindToken,
  isValidBindToken,
  UNBIND_TELEGRAM_NOTIFY_TYPES,
  validateNotifyProof,
} from '../../src/notify/auth.ts';
import { loadAccountApiConfig } from '../../src/account/config.ts';
import { loadNotifyWorkerConfig } from '../../src/notify/config.ts';

const TEST_ACCOUNT = privateKeyToAccount(
  '0x1111111111111111111111111111111111111111111111111111111111111111',
);
const OTHER_ACCOUNT = privateKeyToAccount(
  '0x2222222222222222222222222222222222222222222222222222222222222222',
);

const ALLOWED_CHAINS = new Set([1, 8453, 11155111, 84532]);
const APP_DOMAIN = 'outrun.build';
const NOW = 1_800_000_000;
const NONCE = `0x${'ab'.repeat(32)}` as Hex;

async function signBind(
  overrides: Partial<{ deadline: number; appDomain: string; chainId: number; nonce: Hex }> = {},
) {
  const chainId = overrides.chainId ?? 11155111;
  const appDomain = overrides.appDomain ?? APP_DOMAIN;
  const deadline = overrides.deadline ?? NOW + 300;
  const nonce = overrides.nonce ?? NONCE;
  const signature = await TEST_ACCOUNT.signTypedData({
    domain: notifyTypedDataDomain(chainId),
    types: BIND_TELEGRAM_NOTIFY_TYPES,
    primaryType: 'BindTelegramNotify',
    message: {
      appDomain,
      account: TEST_ACCOUNT.address,
      action: NOTIFY_BIND_ACTION,
      nonce,
      deadline: BigInt(deadline),
    },
  });
  return {
    account: TEST_ACCOUNT.address.toLowerCase() as `0x${string}`,
    appDomain,
    chainId,
    action: NOTIFY_BIND_ACTION as typeof NOTIFY_BIND_ACTION,
    nonce,
    deadline,
    signature,
  };
}

async function signUnbind(overrides: Partial<{ deadline: number; nonce: Hex }> = {}) {
  const chainId = 11155111;
  const deadline = overrides.deadline ?? NOW + 300;
  const nonce = overrides.nonce ?? (`0x${'cd'.repeat(32)}` as Hex);
  const signature = await TEST_ACCOUNT.signTypedData({
    domain: notifyTypedDataDomain(chainId),
    types: UNBIND_TELEGRAM_NOTIFY_TYPES,
    primaryType: 'UnbindTelegramNotify',
    message: {
      appDomain: APP_DOMAIN,
      account: TEST_ACCOUNT.address,
      action: NOTIFY_UNBIND_ACTION,
      nonce,
      deadline: BigInt(deadline),
    },
  });
  return {
    account: TEST_ACCOUNT.address.toLowerCase() as `0x${string}`,
    appDomain: APP_DOMAIN,
    chainId,
    action: NOTIFY_UNBIND_ACTION as typeof NOTIFY_UNBIND_ACTION,
    nonce,
    deadline,
    signature,
  };
}

describe('notify auth & config', () => {
  it('generates 32-char base64url tokens safe for Telegram /start payload (<64 chars)', () => {
    const token = generateBindToken();
    expect(token).toHaveLength(32);
    expect(isValidBindToken(token)).toBe(true);
    expect(hashBindToken(token)).toMatch(/^[0-9a-f]{64}$/);
    expect(isValidBindToken('short')).toBe(false);
    expect(isValidBindToken('a'.repeat(32) + '=')).toBe(false);
  });

  it('validates valid bind and unbind EIP-712 proofs', async () => {
    const bindProof = await signBind();
    const bindRes = await validateNotifyProof(bindProof, {
      expectedAction: NOTIFY_BIND_ACTION,
      expectedAppDomain: APP_DOMAIN,
      allowedChainIds: ALLOWED_CHAINS,
      nowSeconds: NOW,
    });
    expect(bindRes.ok).toBe(true);

    const unbindProof = await signUnbind();
    const unbindRes = await validateNotifyProof(unbindProof, {
      expectedAction: NOTIFY_UNBIND_ACTION,
      expectedAppDomain: APP_DOMAIN,
      allowedChainIds: ALLOWED_CHAINS,
      nowSeconds: NOW,
    });
    expect(unbindRes.ok).toBe(true);
  });

  it('rejects wrong action, wrong domain, disallowed chain, expired/skewed deadline, and wrong signer', async () => {
    const valid = await signBind();

    const wrongAction = await validateNotifyProof(valid, {
      expectedAction: NOTIFY_UNBIND_ACTION,
      expectedAppDomain: APP_DOMAIN,
      allowedChainIds: ALLOWED_CHAINS,
      nowSeconds: NOW,
    });
    expect(wrongAction).toMatchObject({ ok: false, code: 'INVALID_REQUEST' });

    const wrongDomain = await validateNotifyProof(await signBind({ appDomain: 'evil.example' }), {
      expectedAction: NOTIFY_BIND_ACTION,
      expectedAppDomain: APP_DOMAIN,
      allowedChainIds: ALLOWED_CHAINS,
      nowSeconds: NOW,
    });
    expect(wrongDomain).toMatchObject({ ok: false, code: 'INVALID_SIGNATURE' });

    const wrongChain = await validateNotifyProof(await signBind({ chainId: 999999 }), {
      expectedAction: NOTIFY_BIND_ACTION,
      expectedAppDomain: APP_DOMAIN,
      allowedChainIds: ALLOWED_CHAINS,
      nowSeconds: NOW,
    });
    expect(wrongChain).toMatchObject({ ok: false, code: 'INVALID_REQUEST' });

    const expired = await validateNotifyProof(await signBind({ deadline: NOW - 1 }), {
      expectedAction: NOTIFY_BIND_ACTION,
      expectedAppDomain: APP_DOMAIN,
      allowedChainIds: ALLOWED_CHAINS,
      nowSeconds: NOW,
    });
    expect(expired).toMatchObject({ ok: false, code: 'EXPIRED_SIGNATURE' });

    const tooFar = await validateNotifyProof(await signBind({ deadline: NOW + 601 }), {
      expectedAction: NOTIFY_BIND_ACTION,
      expectedAppDomain: APP_DOMAIN,
      allowedChainIds: ALLOWED_CHAINS,
      nowSeconds: NOW,
    });
    expect(tooFar).toMatchObject({ ok: false, code: 'INVALID_REQUEST' });

    const wrongSigner = await validateNotifyProof(
      { ...valid, account: OTHER_ACCOUNT.address.toLowerCase() as `0x${string}` },
      {
        expectedAction: NOTIFY_BIND_ACTION,
        expectedAppDomain: APP_DOMAIN,
        allowedChainIds: ALLOWED_CHAINS,
        nowSeconds: NOW,
      },
    );
    expect(wrongSigner).toMatchObject({ ok: false, code: 'INVALID_SIGNATURE' });
  });

  it('normalizes loopback hosts and rejects non-loopback or malformed ones', () => {
    const base = {
      ACCOUNT_API_TOKEN: '0123456789abcdef',
      ACCOUNT_APP_DOMAIN: 'outrun.build',
      TELEGRAM_NOTIFY_BOT_USERNAME: 'OutrunNotifyBot',
    };
    expect(loadAccountApiConfig({ ...base, ACCOUNT_API_HOST: '[::1]' }).apiHost).toBe('::1');
    expect(loadAccountApiConfig({ ...base, ACCOUNT_API_HOST: '::1' }).apiHost).toBe('::1');
    expect(loadAccountApiConfig({ ...base, ACCOUNT_API_HOST: 'localhost' }).apiHost).toBe(
      'localhost',
    );
    for (const host of ['[::1', '::2', '127.0.0.1.evil.com', '[0.0.0.0]']) {
      expect(() => loadAccountApiConfig({ ...base, ACCOUNT_API_HOST: host })).toThrow(/loopback/);
    }
  });

  it('validates API and Worker env config strictly', () => {
    const apiCfg = loadAccountApiConfig({
      ACCOUNT_API_TOKEN: '0123456789abcdef',
      ACCOUNT_APP_DOMAIN: 'outrun.build',
      TELEGRAM_NOTIFY_BOT_USERNAME: '@OutrunNotifyBot',
    });
    expect(apiCfg.notify?.botUsername).toBe('OutrunNotifyBot');
    expect(apiCfg.apiPort).toBe(4178);

    const referralOnlyCfg = loadAccountApiConfig({
      ACCOUNT_API_TOKEN: '0123456789abcdef',
      ACCOUNT_APP_DOMAIN: 'outrun.build',
    });
    expect(referralOnlyCfg.notify).toBeNull();

    expect(() =>
      loadAccountApiConfig({
        ACCOUNT_API_TOKEN: 'short',
        ACCOUNT_APP_DOMAIN: 'outrun.build',
        TELEGRAM_NOTIFY_BOT_USERNAME: 'OutrunNotifyBot',
      }),
    ).toThrow(/at least 16/);

    const workerCfg = loadNotifyWorkerConfig({
      TELEGRAM_NOTIFY_BOT_TOKEN: '123456:ABCDEF',
      TELEGRAM_NOTIFY_BOT_USERNAME: 'OutrunNotifyBot',
      NOTIFY_PUBLIC_WEB_ORIGIN: 'https://outrun.build/',
    });
    expect(workerCfg.publicWebOrigin).toBe('https://outrun.build');
    expect(workerCfg.proposalDustBps).toBe(1);
    expect(workerCfg.proposalDailyCap).toBe(3);
  });

  it('rejects non-loopback host, out-of-range port, weak production token, and invalid Redis URL', () => {
    const base = {
      ACCOUNT_API_TOKEN: '0123456789abcdef',
      ACCOUNT_APP_DOMAIN: 'outrun.build',
      TELEGRAM_NOTIFY_BOT_USERNAME: 'OutrunNotifyBot',
    };
    expect(() => loadAccountApiConfig({ ...base, ACCOUNT_API_HOST: '0.0.0.0' })).toThrow(
      /bind loopback/,
    );
    expect(() => loadAccountApiConfig({ ...base, ACCOUNT_API_PORT: '70000' })).toThrow(/<= 65535/);
    expect(() =>
      loadAccountApiConfig({ ...base, NODE_ENV: 'production', ACCOUNT_API_TOKEN: 'a'.repeat(16) }),
    ).toThrow(/at least 32 bytes/);
    expect(() =>
      loadAccountApiConfig({
        ...base,
        NODE_ENV: 'production',
        ACCOUNT_API_TOKEN: 'a'.repeat(32),
        UPSTASH_REDIS_REST_URL: 'http://redis.example.test',
        UPSTASH_REDIS_REST_TOKEN: 'token',
      }),
    ).toThrow(/must use https/);
    expect(() =>
      loadAccountApiConfig({
        ...base,
        UPSTASH_REDIS_REST_URL: 'redis',
        UPSTASH_REDIS_REST_TOKEN: 'token',
      }),
    ).toThrow(/must be a valid URL/);
  });
});
