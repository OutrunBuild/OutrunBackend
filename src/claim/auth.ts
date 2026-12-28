import { createPublicKey, verify as verifyEd25519 } from 'node:crypto';

import { hashTypedData, verifyMessage, verifyTypedData, type Hex } from 'viem';

import type { EvmAddress } from './chains.ts';

export const AIRDROP_DOMAIN_NAME = 'OutrunAirdrop';
export const AIRDROP_DOMAIN_VERSION = '1';
export const DISTRIBUTOR_DOMAIN_NAME = 'GenesisCreditDistributor';
export const DISTRIBUTOR_DOMAIN_VERSION = '1';

export const CLAIM_CHAIN_INTENT_TYPES = {
  ClaimChainIntent: [
    { name: 'appDomain', type: 'string' },
    { name: 'environment', type: 'string' },
    { name: 'campaignId', type: 'uint256' },
    { name: 'account', type: 'address' },
    { name: 'targetChainId', type: 'uint256' },
    { name: 'nonce', type: 'bytes32' },
    { name: 'deadline', type: 'uint256' },
  ],
} as const;

export const VOUCHER_AUTHORIZATION_INTENT_TYPES = {
  VoucherAuthorizationIntent: [
    { name: 'appDomain', type: 'string' },
    { name: 'environment', type: 'string' },
    { name: 'poolId', type: 'uint256' },
    { name: 'voucherId', type: 'bytes32' },
    { name: 'account', type: 'address' },
    { name: 'targetChainId', type: 'uint256' },
    { name: 'nonce', type: 'bytes32' },
    { name: 'deadline', type: 'uint256' },
  ],
} as const;

export const AIRDROP_ACCOUNT_LOOKUP_TYPES = {
  AirdropAccountLookup: [
    { name: 'appDomain', type: 'string' },
    { name: 'environment', type: 'string' },
    { name: 'account', type: 'address' },
    { name: 'nonce', type: 'bytes32' },
    { name: 'deadline', type: 'uint256' },
  ],
} as const;

export const MERKLE_CLAIM_TYPES = {
  MerkleClaim: [
    { name: 'campaignId', type: 'uint256' },
    { name: 'credit', type: 'address' },
    { name: 'account', type: 'address' },
    { name: 'deadline', type: 'uint256' },
  ],
} as const;

export const VOUCHER_CLAIM_TYPES = {
  VoucherClaim: [
    { name: 'poolId', type: 'uint256' },
    { name: 'voucherId', type: 'bytes32' },
    { name: 'credit', type: 'address' },
    { name: 'account', type: 'address' },
    { name: 'amount', type: 'uint256' },
    { name: 'deadline', type: 'uint256' },
  ],
} as const;

export interface ClaimChainIntentMessage {
  appDomain: string;
  environment: string;
  campaignId: bigint;
  account: EvmAddress;
  targetChainId: number;
  nonce: Hex;
  deadline: number;
}

export interface VoucherAuthorizationIntentMessage {
  appDomain: string;
  environment: string;
  poolId: bigint;
  voucherId: Hex;
  account: EvmAddress;
  targetChainId: number;
  nonce: Hex;
  deadline: number;
}

export interface AirdropAccountLookupMessage {
  appDomain: string;
  environment: string;
  account: EvmAddress;
  nonce: Hex;
  deadline: number;
}

export function airdropDomain(targetChainId: number) {
  return {
    name: AIRDROP_DOMAIN_NAME,
    version: AIRDROP_DOMAIN_VERSION,
    chainId: targetChainId,
  } as const;
}

export function distributorDomain(chainId: number, verifyingContract: EvmAddress) {
  return {
    name: DISTRIBUTOR_DOMAIN_NAME,
    version: DISTRIBUTOR_DOMAIN_VERSION,
    chainId,
    verifyingContract,
  } as const;
}

export async function verifyClaimChainIntent(
  message: ClaimChainIntentMessage,
  signature: Hex,
): Promise<boolean> {
  try {
    return await verifyTypedData({
      address: message.account,
      domain: airdropDomain(message.targetChainId),
      types: CLAIM_CHAIN_INTENT_TYPES,
      primaryType: 'ClaimChainIntent',
      message: {
        appDomain: message.appDomain,
        environment: message.environment,
        campaignId: message.campaignId,
        account: message.account,
        targetChainId: BigInt(message.targetChainId),
        nonce: message.nonce,
        deadline: BigInt(message.deadline),
      },
      signature,
    });
  } catch {
    return false;
  }
}

export async function verifyVoucherAuthorizationIntent(
  message: VoucherAuthorizationIntentMessage,
  signature: Hex,
): Promise<boolean> {
  try {
    return await verifyTypedData({
      address: message.account,
      domain: airdropDomain(message.targetChainId),
      types: VOUCHER_AUTHORIZATION_INTENT_TYPES,
      primaryType: 'VoucherAuthorizationIntent',
      message: {
        appDomain: message.appDomain,
        environment: message.environment,
        poolId: message.poolId,
        voucherId: message.voucherId,
        account: message.account,
        targetChainId: BigInt(message.targetChainId),
        nonce: message.nonce,
        deadline: BigInt(message.deadline),
      },
      signature,
    });
  } catch {
    return false;
  }
}

export async function verifyAirdropAccountLookup(
  message: AirdropAccountLookupMessage,
  chainId: number,
  signature: Hex,
): Promise<boolean> {
  try {
    return await verifyTypedData({
      address: message.account,
      domain: airdropDomain(chainId),
      types: AIRDROP_ACCOUNT_LOOKUP_TYPES,
      primaryType: 'AirdropAccountLookup',
      message: {
        appDomain: message.appDomain,
        environment: message.environment,
        account: message.account,
        nonce: message.nonce,
        deadline: BigInt(message.deadline),
      },
      signature,
    });
  } catch {
    return false;
  }
}

export function buildBindingMessage(input: {
  appDomain: string;
  environment: string;
  poolId: bigint;
  solanaAddress: string;
  evmAddress: EvmAddress;
  targetChainId: number;
  nonce: Hex;
  deadline: number;
}): string {
  return [
    'OutrunAirdropBinding',
    'version=1',
    `appDomain=${input.appDomain}`,
    `environment=${input.environment}`,
    `poolId=${input.poolId.toString()}`,
    `solanaAddress=${input.solanaAddress}`,
    `evmAddress=${input.evmAddress.toLowerCase()}`,
    `targetChainId=${input.targetChainId}`,
    `nonce=${input.nonce.toLowerCase()}`,
    `deadline=${input.deadline}`,
  ].join('\n');
}

export function buildSolanaLookupMessage(input: {
  appDomain: string;
  environment: string;
  poolId: bigint;
  solanaAddress: string;
  nonce: Hex;
  deadline: number;
}): string {
  return [
    'OutrunAirdropLookup',
    'version=1',
    `appDomain=${input.appDomain}`,
    `environment=${input.environment}`,
    `poolId=${input.poolId.toString()}`,
    `solanaAddress=${input.solanaAddress}`,
    `nonce=${input.nonce.toLowerCase()}`,
    `deadline=${input.deadline}`,
  ].join('\n');
}

export async function verifyBindingEvmSignature(
  message: string,
  evmAddress: EvmAddress,
  signature: Hex,
): Promise<boolean> {
  try {
    return await verifyMessage({ address: evmAddress, message, signature });
  } catch {
    return false;
  }
}

const ED25519_SPKI_PREFIX = Buffer.from('302a300506032b6570032100', 'hex');

export function verifyEd25519Signature(
  message: string,
  solanaPubkey: Uint8Array,
  signature: Uint8Array,
): boolean {
  if (solanaPubkey.length !== 32 || signature.length !== 64) return false;
  try {
    const key = createPublicKey({
      key: Buffer.concat([ED25519_SPKI_PREFIX, Buffer.from(solanaPubkey)]),
      format: 'der',
      type: 'spki',
    });
    return verifyEd25519(null, Buffer.from(message, 'utf8'), key, Buffer.from(signature));
  } catch {
    return false;
  }
}

export interface BindingProof {
  appDomain: string;
  environment: string;
  poolId: bigint;
  solanaAddress: string;
  evmAddress: EvmAddress;
  targetChainId: number;
  nonce: Hex;
  deadline: number;
  evmSignature: Hex;
  solanaSignature: Hex;
}

export async function verifyBindingProof(
  input: BindingProof,
  solanaPubkey: Uint8Array,
): Promise<boolean> {
  if (!isValidSignature65(input.evmSignature) || !isValidSolanaSignature(input.solanaSignature)) {
    return false;
  }
  const message = buildBindingMessage(input);
  if (!(await verifyBindingEvmSignature(message, input.evmAddress, input.evmSignature))) {
    return false;
  }
  return verifyEd25519Signature(
    message,
    solanaPubkey,
    Buffer.from(input.solanaSignature.slice(2), 'hex'),
  );
}

export function merkleClaimDigest(input: {
  chainId: number;
  verifyingContract: EvmAddress;
  campaignId: bigint;
  credit: EvmAddress;
  account: EvmAddress;
  deadline: number;
}): Hex {
  return hashTypedData({
    domain: distributorDomain(input.chainId, input.verifyingContract),
    types: MERKLE_CLAIM_TYPES,
    primaryType: 'MerkleClaim',
    message: {
      campaignId: input.campaignId,
      credit: input.credit,
      account: input.account,
      deadline: BigInt(input.deadline),
    },
  });
}

export function voucherClaimDigest(input: {
  chainId: number;
  verifyingContract: EvmAddress;
  poolId: bigint;
  voucherId: Hex;
  credit: EvmAddress;
  account: EvmAddress;
  amount: bigint;
  deadline: number;
}): Hex {
  return hashTypedData({
    domain: distributorDomain(input.chainId, input.verifyingContract),
    types: VOUCHER_CLAIM_TYPES,
    primaryType: 'VoucherClaim',
    message: {
      poolId: input.poolId,
      voucherId: input.voucherId,
      credit: input.credit,
      account: input.account,
      amount: input.amount,
      deadline: BigInt(input.deadline),
    },
  });
}

export function isValidEvmAddress(value: unknown): value is EvmAddress {
  return typeof value === 'string' && /^0x[0-9a-fA-F]{40}$/.test(value);
}

export function normalizeEvmAddress(value: string): EvmAddress {
  return value.toLowerCase() as EvmAddress;
}

export function isValidBytes32(value: unknown): value is Hex {
  return typeof value === 'string' && /^0x[0-9a-fA-F]{64}$/.test(value);
}

export function isValidSignature65(value: unknown): value is Hex {
  return typeof value === 'string' && /^0x[0-9a-fA-F]{130}$/.test(value);
}

export function isValidSolanaSignature(value: unknown): value is Hex {
  return typeof value === 'string' && /^0x[0-9a-fA-F]{128}$/.test(value);
}
