import { createHash, randomBytes } from 'node:crypto';

import { getAddress, isAddress, verifyTypedData, zeroAddress, type Hex } from 'viem';

export const NOTIFY_DOMAIN_NAME = 'OutrunNotify';
export const NOTIFY_DOMAIN_VERSION = '1';
export const NOTIFY_BIND_ACTION = 'BIND_TELEGRAM_NOTIFY';
export const NOTIFY_UNBIND_ACTION = 'UNBIND_TELEGRAM_NOTIFY';
export const NOTIFY_MAX_DEADLINE_SKEW_SECONDS = 600;
export const DEFAULT_ALLOWED_NOTIFY_CHAIN_IDS = [1, 8453, 56, 11155111, 84532, 421614] as const;

export const NOTIFY_BIND_TOKEN_BYTES = 24;
export const NOTIFY_BIND_TOKEN_LENGTH = 32;
export const NOTIFY_BIND_TOKEN_PATTERN = /^[A-Za-z0-9_-]{32}$/;
export const NOTIFY_BIND_TOKEN_TTL_SECONDS = 300;
export const NOTIFY_MAX_ADDRESSES_PER_CHAT = 5;

export type NotifyAction = typeof NOTIFY_BIND_ACTION | typeof NOTIFY_UNBIND_ACTION;

export const BIND_TELEGRAM_NOTIFY_TYPES = {
  BindTelegramNotify: [
    { name: 'appDomain', type: 'string' },
    { name: 'account', type: 'address' },
    { name: 'action', type: 'string' },
    { name: 'nonce', type: 'bytes32' },
    { name: 'deadline', type: 'uint256' },
  ],
} as const;

export const UNBIND_TELEGRAM_NOTIFY_TYPES = {
  UnbindTelegramNotify: [
    { name: 'appDomain', type: 'string' },
    { name: 'account', type: 'address' },
    { name: 'action', type: 'string' },
    { name: 'nonce', type: 'bytes32' },
    { name: 'deadline', type: 'uint256' },
  ],
} as const;

export type NormalizedAddress = `0x${string}`;

export interface NotifyProof {
  account: NormalizedAddress;
  appDomain: string;
  chainId: number;
  action: NotifyAction;
  nonce: Hex;
  deadline: number;
  signature: Hex;
}

const BYTES32_RE = /^0x[0-9a-fA-F]{64}$/;
const ECDSA_SIG_RE = /^0x[0-9a-fA-F]{130}$/;

export function normalizeEvmAddress(raw: string | null | undefined): NormalizedAddress | null {
  if (typeof raw !== 'string') return null;
  const trimmed = raw.trim();
  if (!/^0x[0-9a-fA-F]{40}$/.test(trimmed) || !isAddress(trimmed)) return null;
  const lower = trimmed.toLowerCase() as NormalizedAddress;
  if (lower === zeroAddress) return null;
  return lower;
}

export function checksumEvmAddress(address: NormalizedAddress): `0x${string}` {
  return getAddress(address);
}

export function isValidBytes32Hex(raw: string): raw is Hex {
  return BYTES32_RE.test(raw);
}

export function isValidEcdsaSignature(raw: string): raw is Hex {
  return ECDSA_SIG_RE.test(raw);
}

export function generateBindToken(): string {
  return randomBytes(NOTIFY_BIND_TOKEN_BYTES).toString('base64url');
}

export function isValidBindToken(raw: string): boolean {
  return NOTIFY_BIND_TOKEN_PATTERN.test(raw);
}

export function hashBindToken(token: string): string {
  return createHash('sha256').update(token, 'utf8').digest('hex');
}

export function hashChatIdForLog(chatId: string): string {
  return createHash('sha256').update(chatId, 'utf8').digest('hex').slice(0, 12);
}

export function notifyTypedDataDomain(chainId: number) {
  return {
    name: NOTIFY_DOMAIN_NAME,
    version: NOTIFY_DOMAIN_VERSION,
    chainId,
  } as const;
}

export async function verifyNotifySignature(proof: NotifyProof): Promise<boolean> {
  const account = normalizeEvmAddress(proof.account);
  if (account === null) return false;
  if (!Number.isSafeInteger(proof.chainId) || proof.chainId <= 0) return false;
  if (!Number.isSafeInteger(proof.deadline) || proof.deadline <= 0) return false;
  if (!isValidBytes32Hex(proof.nonce) || !isValidEcdsaSignature(proof.signature)) return false;
  const checksummed = checksumEvmAddress(account);
  const message = {
    appDomain: proof.appDomain,
    account: checksummed,
    action: proof.action,
    nonce: proof.nonce.toLowerCase() as Hex,
    deadline: BigInt(proof.deadline),
  };
  try {
    if (proof.action === NOTIFY_BIND_ACTION) {
      return await verifyTypedData({
        address: checksummed,
        domain: notifyTypedDataDomain(proof.chainId),
        types: BIND_TELEGRAM_NOTIFY_TYPES,
        primaryType: 'BindTelegramNotify',
        message,
        signature: proof.signature.toLowerCase() as Hex,
      });
    }
    return await verifyTypedData({
      address: checksummed,
      domain: notifyTypedDataDomain(proof.chainId),
      types: UNBIND_TELEGRAM_NOTIFY_TYPES,
      primaryType: 'UnbindTelegramNotify',
      message,
      signature: proof.signature.toLowerCase() as Hex,
    });
  } catch {
    return false;
  }
}

export type NotifyProofValidationResult =
  | { ok: true; proof: NotifyProof }
  | {
      ok: false;
      code: 'INVALID_REQUEST' | 'EXPIRED_SIGNATURE' | 'INVALID_SIGNATURE';
      message: string;
    };

export async function validateNotifyProof(
  proof: NotifyProof,
  options: {
    expectedAction: NotifyAction;
    expectedAppDomain: string;
    allowedChainIds: ReadonlySet<number>;
    nowSeconds?: number | undefined;
    maxSkewSeconds?: number | undefined;
  },
): Promise<NotifyProofValidationResult> {
  const account = normalizeEvmAddress(proof.account);
  if (account === null) {
    return { ok: false, code: 'INVALID_REQUEST', message: 'invalid EVM account address' };
  }
  if (proof.action !== options.expectedAction) {
    return { ok: false, code: 'INVALID_REQUEST', message: 'unexpected signature action' };
  }
  if (proof.appDomain !== options.expectedAppDomain) {
    return { ok: false, code: 'INVALID_SIGNATURE', message: 'appDomain does not match' };
  }
  if (!options.allowedChainIds.has(proof.chainId)) {
    return { ok: false, code: 'INVALID_REQUEST', message: 'chainId is not allowed' };
  }
  if (!isValidBytes32Hex(proof.nonce)) {
    return { ok: false, code: 'INVALID_REQUEST', message: 'nonce must be 32-byte hex' };
  }
  if (!isValidEcdsaSignature(proof.signature)) {
    return { ok: false, code: 'INVALID_REQUEST', message: 'signature must be 65-byte hex' };
  }
  const nowSeconds = options.nowSeconds ?? Math.floor(Date.now() / 1000);
  const maxSkewSeconds = options.maxSkewSeconds ?? NOTIFY_MAX_DEADLINE_SKEW_SECONDS;
  if (!Number.isSafeInteger(proof.deadline) || proof.deadline < nowSeconds) {
    return { ok: false, code: 'EXPIRED_SIGNATURE', message: 'signature deadline has passed' };
  }
  if (proof.deadline > nowSeconds + maxSkewSeconds) {
    return {
      ok: false,
      code: 'INVALID_REQUEST',
      message: 'signature deadline exceeds maximum allowed window',
    };
  }
  const normalized: NotifyProof = {
    account,
    appDomain: proof.appDomain,
    chainId: proof.chainId,
    action: proof.action,
    nonce: proof.nonce.toLowerCase() as Hex,
    deadline: proof.deadline,
    signature: proof.signature.toLowerCase() as Hex,
  };
  const valid = await verifyNotifySignature(normalized);
  if (!valid) {
    return {
      ok: false,
      code: 'INVALID_SIGNATURE',
      message: 'EIP-712 signature verification failed',
    };
  }
  return { ok: true, proof: normalized };
}
