import { getAddress, isAddress, verifyTypedData, zeroAddress, type Hex } from 'viem';

export const REFERRAL_DOMAIN_NAME = 'OutrunReferral';
export const REFERRAL_DOMAIN_VERSION = '1';
export const REFERRAL_CREATE_ACTION = 'CREATE_REFERRAL_CODE';
export const REFERRAL_MAX_DEADLINE_SKEW_SECONDS = 600;
export const DEFAULT_ALLOWED_REFERRAL_CHAIN_IDS = [1, 8453, 56, 11155111, 84532, 421614] as const;

export const CREATE_REFERRAL_CODE_TYPES = {
  CreateReferralCode: [
    { name: 'appDomain', type: 'string' },
    { name: 'account', type: 'address' },
    { name: 'action', type: 'string' },
    { name: 'nonce', type: 'bytes32' },
    { name: 'deadline', type: 'uint256' },
  ],
} as const;

export type NormalizedAddress = `0x${string}`;

export interface CreateReferralCodeMessage {
  appDomain: string;
  account: NormalizedAddress;
  action: typeof REFERRAL_CREATE_ACTION;
  nonce: Hex;
  deadline: number;
}

export interface CreateReferralCodeProof {
  account: NormalizedAddress;
  appDomain: string;
  chainId: number;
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

export function referralTypedDataDomain(chainId: number) {
  return {
    name: REFERRAL_DOMAIN_NAME,
    version: REFERRAL_DOMAIN_VERSION,
    chainId,
  } as const;
}

export async function verifyCreateReferralCodeSignature(
  proof: CreateReferralCodeProof,
): Promise<boolean> {
  const account = normalizeEvmAddress(proof.account);
  if (account === null) return false;
  if (!Number.isSafeInteger(proof.chainId) || proof.chainId <= 0) return false;
  if (!Number.isSafeInteger(proof.deadline) || proof.deadline <= 0) return false;
  if (!isValidBytes32Hex(proof.nonce) || !isValidEcdsaSignature(proof.signature)) return false;
  try {
    return await verifyTypedData({
      address: checksumEvmAddress(account),
      domain: referralTypedDataDomain(proof.chainId),
      types: CREATE_REFERRAL_CODE_TYPES,
      primaryType: 'CreateReferralCode',
      message: {
        appDomain: proof.appDomain,
        account: checksumEvmAddress(account),
        action: REFERRAL_CREATE_ACTION,
        nonce: proof.nonce.toLowerCase() as Hex,
        deadline: BigInt(proof.deadline),
      },
      signature: proof.signature.toLowerCase() as Hex,
    });
  } catch {
    return false;
  }
}

export type ProofValidationResult =
  | { ok: true; proof: CreateReferralCodeProof }
  | {
      ok: false;
      code: 'INVALID_REQUEST' | 'EXPIRED_SIGNATURE' | 'INVALID_SIGNATURE';
      message: string;
    };

export async function validateCreateReferralCodeProof(
  proof: CreateReferralCodeProof,
  options: {
    expectedAppDomain: string;
    allowedChainIds: ReadonlySet<number>;
    nowSeconds?: number | undefined;
    maxSkewSeconds?: number | undefined;
  },
): Promise<ProofValidationResult> {
  const account = normalizeEvmAddress(proof.account);
  if (account === null) {
    return { ok: false, code: 'INVALID_REQUEST', message: 'invalid EVM account address' };
  }
  if (proof.appDomain !== options.expectedAppDomain) {
    return { ok: false, code: 'INVALID_SIGNATURE', message: 'appDomain does not match' };
  }
  if (!options.allowedChainIds.has(proof.chainId)) {
    return { ok: false, code: 'INVALID_REQUEST', message: 'chainId is not allowed' };
  }
  if (!isValidBytes32Hex(proof.nonce)) {
    return { ok: false, code: 'INVALID_REQUEST', message: 'nonce must be a 32-byte hex string' };
  }
  if (!isValidEcdsaSignature(proof.signature)) {
    return {
      ok: false,
      code: 'INVALID_SIGNATURE',
      message: 'signature must be a 65-byte hex string',
    };
  }
  const nowSec = options.nowSeconds ?? Math.floor(Date.now() / 1000);
  const maxSkew = options.maxSkewSeconds ?? REFERRAL_MAX_DEADLINE_SKEW_SECONDS;
  if (!Number.isSafeInteger(proof.deadline) || proof.deadline < nowSec) {
    return { ok: false, code: 'EXPIRED_SIGNATURE', message: 'signature deadline has expired' };
  }
  if (proof.deadline > nowSec + maxSkew) {
    return {
      ok: false,
      code: 'INVALID_REQUEST',
      message: `deadline exceeds max window (${maxSkew}s)`,
    };
  }
  const normalized: CreateReferralCodeProof = {
    account,
    appDomain: proof.appDomain,
    chainId: proof.chainId,
    nonce: proof.nonce.toLowerCase() as Hex,
    deadline: proof.deadline,
    signature: proof.signature.toLowerCase() as Hex,
  };
  const valid = await verifyCreateReferralCodeSignature(normalized);
  if (!valid) {
    return { ok: false, code: 'INVALID_SIGNATURE', message: 'invalid EIP-712 signature' };
  }
  return { ok: true, proof: normalized };
}
