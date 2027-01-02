import { createHash } from 'node:crypto';

import type { Pool, PoolClient } from 'pg';
import type { Logger } from 'pino';
import { decodeAbiParameters, keccak256, recoverAddress, stringToHex, type Hex } from 'viem';

import {
  buildSolanaLookupMessage,
  isValidBytes32,
  isValidEvmAddress,
  isValidSignature65,
  isValidSolanaSignature,
  merkleClaimDigest,
  normalizeEvmAddress,
  verifyAirdropAccountLookup,
  verifyBindingProof,
  verifyClaimChainIntent,
  verifyEd25519Signature,
  verifyVoucherAuthorizationIntent,
  voucherClaimDigest,
} from './auth.ts';
import {
  isBlockRangeLimitError,
  isPrunedHistoryError,
  type ChainLog,
  type ChainValidationState,
  type ChainReader,
  type ChainConfigState,
  type MerkleCampaignView,
  type TxReceipt,
  type VoucherPoolView,
} from './chain.ts';
import {
  campaignStatus,
  chainStatus,
  defaultTargetChainId,
  type AirdropChainStatus,
  type EvmAddress,
} from './chains.ts';
import {
  TOKEN_DECIMALS,
  TOKEN_SYMBOL,
  type AirdropChainConfig,
  type AirdropPolicyConfig,
} from './config.ts';
import { AirdropError, type AirdropErrorCode } from './errors.ts';
import { decodeSolanaAddress, voucherIdFor } from './merkle.ts';
import { isDefinitiveSignerFailure, signAirdropRequest, type AirdropSigner } from './signer.ts';
import {
  acquireChainLease,
  activateSnapshot,
  applyReconcileChunk,
  findAccountClaimState,
  findActiveSnapshot,
  findBinding,
  findAirdropRecord,
  findEligibleAllocation,
  findEligibleAllocations,
  findIntent,
  findLatestAuthorizationIntent,
  findLock,
  findSolanaAllocation,
  findSolanaAllocationByVoucherId,
  findSolanaAllocationsByVoucherIds,
  findVoucherRecord,
  importValidatedSnapshot,
  insertBinding,
  insertAirdropRecord,
  insertIntent,
  insertVoucherRecord,
  listFinalizedCheckpoints,
  listUncheckpointedActiveAnchors,
  listSolanaVoucherRowsForEvm,
  orphanStaleRecordAnchors,
  readSyncStateRecord,
  recoverReconcileReorg,
  recordSignedAuthorization,
  releaseChainLease,
  storeIntentResponse,
  type ChainLockRecord,
  type BindingRecord,
  type SnapshotRow,
  type SolanaAllocationRecord,
} from './store.ts';
import { loadValidatedSnapshot } from './manifest.ts';
import { errorMessageOf } from '../redact.ts';

interface StartupIssue {
  code: AirdropErrorCode;
  message: string;
  chainId?: number;
}

interface AirdropServiceDeps {
  config: AirdropPolicyConfig;
  pool: Pool;
  evmSigner: AirdropSigner;
  voucherSigner: AirdropSigner;
  readers: ReadonlyMap<number, ChainReader>;
  nowSeconds?: (() => number) | undefined;
  logger?: Logger | undefined;
  startupCacheMs?: number | undefined;
  configStatusTimeoutMs?: number | undefined;
}

interface AirdropConfigResponse {
  environment: 'testnet';
  appDomain: string;
  tokenSymbol: string;
  decimals: number;
  campaignId: string;
  campaignStatus: AirdropChainStatus;
  poolId: string;
  claimChains: Array<{
    key: AirdropChainConfig['key'];
    chainId: number;
    displayName: string;
    enabled: true;
    status: AirdropChainStatus;
    distributor: EvmAddress;
    credit: EvmAddress;
    startTime: number;
    endTime: number;
    capWei: string;
  }>;
  solana: {
    enabled: boolean;
    wallet: 'phantom';
    status: AirdropChainStatus;
    claimChainId: number | null;
    poolId: string;
    capWei: string;
  };
}

interface ClaimAllocationView {
  amountUsd: string;
  amountWei: string;
  tier: string;
  primaryChain: string;
  protocols: string[];
}

interface SolanaAllocationView {
  amountUsd: string;
  amountWei: string;
  tier: string;
  protocols: string[];
}

interface SolanaVoucherView {
  solanaAddress: string;
  voucherId: string;
  amountUsd: string;
  amountWei: string;
  tier: string;
  protocols: string[];
  claimChainId: number;
  status: 'unclaimed' | 'claimed';
  txHash: string | null;
}

interface ClaimAccountResponse {
  environment: string;
  campaignId: string;
  snapshotUtc: string | null;
  account: string;
  eligible: boolean;
  claimable: boolean;
  reasonCode: string | null;
  allocation: ClaimAllocationView | null;
  defaultTargetChainId: number | null;
  lock: { targetChainId: number; lockedAt: string } | null;
  claimed: { status: 'unclaimed' | 'claimed'; chainId: number | null; txHash: string | null };
}

interface AccountVouchersResponse {
  environment: string;
  poolId: string;
  account: EvmAddress;
  solanaVouchers: SolanaVoucherView[];
}

interface SolanaAccountResponse {
  environment: string;
  poolId: string;
  solanaAddress: string;
  eligible: boolean;
  allocation: SolanaAllocationView | null;
}

interface SolanaBindingLookupResponse {
  environment: string;
  poolId: string;
  solanaAddress: string;
  bound: boolean;
  binding: {
    evmAddress: EvmAddress;
    claimChainId: number;
    boundAt: string;
  } | null;
  voucher: {
    voucherId: Hex;
    claimChainId: number;
    status: 'unclaimed' | 'claimed';
    txHash: Hex | null;
  } | null;
}

export interface MerkleAuthorizationResponse {
  lock: {
    campaignId: string;
    account: EvmAddress;
    targetChainId: number;
    lockedAt: string;
  };
  authorization: {
    mode: 'merkle_signer';
    chainId: number;
    campaignId: string;
    verifyingContract: EvmAddress;
    credit: EvmAddress;
    account: EvmAddress;
    amountUsd: string;
    amountWei: string;
    merkleProof: Hex[];
    deadline: number;
    signature: Hex;
  };
}

export interface MerkleClaimResponse {
  campaignId: string;
  account: EvmAddress;
  chainId: number;
  status: 'claimed';
  txHash: Hex;
  blockNumber: string;
  amountWei: string;
}

export interface SolanaBindingResponse {
  binding: {
    poolId: string;
    solanaAddress: string;
    evmAddress: EvmAddress;
    claimChainId: number;
    voucherId: Hex;
    amountUsd: string;
    amountWei: string;
    boundAt: string;
  };
}

export interface VoucherAuthorizationResponse {
  authorization: {
    mode: 'voucher';
    chainId: number;
    poolId: string;
    voucherId: Hex;
    verifyingContract: EvmAddress;
    credit: EvmAddress;
    account: EvmAddress;
    amountUsd: string;
    amountWei: string;
    deadline: number;
    signature: Hex;
  };
}

export interface VoucherClaimResponse {
  poolId: string;
  voucherId: Hex;
  account: EvmAddress;
  chainId: number;
  status: 'claimed';
  txHash: Hex;
  blockNumber: string;
  amountWei: string;
}

interface ReconcileResponse {
  chains: Array<{
    chainId: number;
    fromBlock: string;
    toBlock: string;
    merkleEvents: number;
    voucherEvents: number;
  }>;
}

const MERKLE_CLAIMED_TOPIC = keccak256(
  stringToHex('MerkleClaimed(uint256,address,address,address,uint256)'),
);
const VOUCHER_CLAIMED_TOPIC = keccak256(
  stringToHex('VoucherClaimed(uint256,bytes32,address,address,address,uint256)'),
);
const ZERO_ADDRESS = '0x0000000000000000000000000000000000000000';
const MAX_DEADLINE_SECONDS = 900;
const MAX_LOOKUP_DEADLINE_SECONDS = 600;
const AUTH_REUSE_MARGIN_SECONDS = 120;
const MIN_LOG_BLOCK_RANGE = 100n;
const MAX_LOG_CHUNKS_PER_ROUND = 50;
const DEFAULT_CONFIG_STATUS_TIMEOUT_MS = 4000;

function invokeSettled<T>(run: () => Promise<T>): Promise<T> {
  try {
    return run();
  } catch (error) {
    return Promise.reject(error);
  }
}

function withTimeout<T>(promise: Promise<T>, timeoutMs: number, onTimeout: () => T): Promise<T> {
  return new Promise<T>((resolvePromise) => {
    let settled = false;
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      resolvePromise(onTimeout());
    }, timeoutMs);
    promise.then(
      (value) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolvePromise(value);
      },
      () => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolvePromise(onTimeout());
      },
    );
  });
}

function mapInfraError(error: unknown): unknown {
  if (error instanceof AirdropError) return error;
  const code =
    error !== null && typeof error === 'object' ? (error as { code?: unknown }).code : undefined;
  const message = error instanceof Error ? error.message : '';
  if (
    code === '57014' ||
    code === '55P03' ||
    code === '40P01' ||
    code === '40001' ||
    /timeout exceeded when trying to connect/i.test(message)
  ) {
    return new AirdropError('RATE_LIMITED', 'airdrop service is busy; retry', { retryAfter: 1 });
  }
  return error;
}

async function beginClaimTx(client: PoolClient): Promise<void> {
  await client.query('BEGIN');
  await client.query(`SET LOCAL statement_timeout = '15s'`);
  await client.query(`SET LOCAL lock_timeout = '10s'`);
}

function sha256Hex(value: string | Buffer): string {
  return createHash('sha256').update(value).digest('hex');
}

function canonicalize(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(canonicalize);
  if (value !== null && typeof value === 'object') {
    const record = value as Record<string, unknown>;
    const sorted: Record<string, unknown> = {};
    for (const key of Object.keys(record).sort()) {
      if (record[key] !== undefined) sorted[key] = canonicalize(record[key]);
    }
    return sorted;
  }
  return value;
}

function requestHash(value: unknown): string {
  return sha256Hex(JSON.stringify(canonicalize(value)));
}

function requireRecordBody(body: unknown): Record<string, unknown> {
  if (body === null || typeof body !== 'object' || Array.isArray(body)) {
    throw new AirdropError('INVALID_REQUEST', 'request body must be a JSON object');
  }
  return body as Record<string, unknown>;
}

function readString(body: Record<string, unknown>, key: string): string {
  const value = body[key];
  if (typeof value !== 'string' || value.length === 0) {
    throw new AirdropError('INVALID_REQUEST', `${key} must be a non-empty string`);
  }
  return value;
}

function readInteger(body: Record<string, unknown>, key: string): number {
  const value = body[key];
  if (typeof value === 'number' && Number.isInteger(value)) return value;
  if (typeof value === 'string' && /^-?[0-9]{1,16}$/.test(value)) return Number(value);
  throw new AirdropError('INVALID_REQUEST', `${key} must be an integer`);
}

function readBigIntRef(body: Record<string, unknown>, key: string): bigint {
  const value = body[key];
  if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) {
    return BigInt(value);
  }
  if (typeof value === 'string' && /^[0-9]{1,78}$/.test(value)) return BigInt(value);
  throw new AirdropError('INVALID_REQUEST', `${key} must be a decimal integer string`);
}

function readAddress(body: Record<string, unknown>, key: string): EvmAddress {
  const value = readString(body, key);
  if (!isValidEvmAddress(value))
    throw new AirdropError('INVALID_REQUEST', `${key} is not an address`);
  return normalizeEvmAddress(value);
}

function readBytes32(body: Record<string, unknown>, key: string): Hex {
  const value = readString(body, key);
  if (!isValidBytes32(value)) {
    throw new AirdropError('INVALID_REQUEST', `${key} must be a bytes32 hex string`);
  }
  return value.toLowerCase() as Hex;
}

function readSignature65(body: Record<string, unknown>, key: string): Hex {
  const value = readString(body, key);
  if (!isValidSignature65(value)) {
    throw new AirdropError('INVALID_REQUEST', `${key} must be a 65-byte signature`);
  }
  return value.toLowerCase() as Hex;
}

function parseDeadline(body: Record<string, unknown>, nowSeconds: number): number {
  const deadline = readInteger(body, 'deadline');
  if (deadline <= nowSeconds) {
    throw new AirdropError('INTENT_EXPIRED', 'intent deadline has expired', { deadline });
  }
  if (deadline > nowSeconds + MAX_DEADLINE_SECONDS) {
    throw new AirdropError('INVALID_REQUEST', 'intent deadline exceeds the 15 minute window', {
      deadline,
    });
  }
  return deadline;
}

function parseLookupDeadline(body: Record<string, unknown>, nowSeconds: number): number {
  const deadline = readInteger(body, 'deadline');
  if (deadline <= nowSeconds) {
    throw new AirdropError('INTENT_EXPIRED', 'lookup deadline has expired', { deadline });
  }
  if (deadline > nowSeconds + MAX_LOOKUP_DEADLINE_SECONDS) {
    throw new AirdropError('INVALID_REQUEST', 'lookup deadline exceeds the 10 minute window', {
      deadline,
    });
  }
  return deadline;
}

function topicToAddress(topic: Hex): EvmAddress {
  return `0x${topic.slice(-40)}`.toLowerCase() as EvmAddress;
}

function isZeroAddress(address: string): boolean {
  return address.toLowerCase() === ZERO_ADDRESS;
}

async function verifyStoredBinding(
  binding: BindingRecord,
  allocation: SolanaAllocationRecord,
  appDomain: string,
  targetChainId: number,
  evmAddress: EvmAddress,
): Promise<boolean> {
  if (
    binding.appDomain !== appDomain ||
    binding.targetChainId !== targetChainId ||
    binding.evmAddress !== evmAddress ||
    binding.nonce === null ||
    binding.deadline === null ||
    binding.evmSignature === null ||
    binding.solanaSignature === null
  ) {
    return false;
  }
  return await verifyBindingProof(
    {
      appDomain: binding.appDomain,
      environment: binding.environment,
      poolId: binding.poolId,
      solanaAddress: allocation.solanaAddress,
      evmAddress: binding.evmAddress,
      targetChainId: binding.targetChainId,
      nonce: binding.nonce as Hex,
      deadline: binding.deadline,
      evmSignature: binding.evmSignature,
      solanaSignature: binding.solanaSignature,
    },
    allocation.solanaPubkey,
  );
}

function asRecord(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

function sameLowerString(value: unknown, expected: string): boolean {
  return typeof value === 'string' && value.toLowerCase() === expected.toLowerCase();
}

interface ReusableAuthorization {
  deadline: number;
  signature: Hex;
}

async function reusableMerkleAuthorization(input: {
  responseJson: unknown;
  campaignId: bigint;
  chain: AirdropChainConfig;
  account: EvmAddress;
  amountWei: bigint;
  minDeadline: number;
  expectedSigner: EvmAddress;
}): Promise<ReusableAuthorization | null> {
  const authorization = asRecord(asRecord(input.responseJson)?.authorization);
  if (authorization === null) return null;
  const deadline = authorization.deadline;
  const signatureValue = authorization.signature;
  if (
    typeof deadline !== 'number' ||
    !Number.isSafeInteger(deadline) ||
    deadline <= input.minDeadline ||
    typeof signatureValue !== 'string' ||
    !isValidSignature65(signatureValue)
  ) {
    return null;
  }
  if (
    authorization.mode !== 'merkle_signer' ||
    authorization.chainId !== input.chain.chainId ||
    String(authorization.campaignId) !== input.campaignId.toString() ||
    !sameLowerString(authorization.verifyingContract, input.chain.distributor) ||
    !sameLowerString(authorization.credit, input.chain.credit) ||
    !sameLowerString(authorization.account, input.account) ||
    String(authorization.amountWei) !== input.amountWei.toString()
  ) {
    return null;
  }
  const signature = signatureValue.toLowerCase() as Hex;
  let recovered: string;
  try {
    recovered = await recoverAddress({
      hash: merkleClaimDigest({
        chainId: input.chain.chainId,
        verifyingContract: input.chain.distributor,
        campaignId: input.campaignId,
        credit: input.chain.credit,
        account: input.account,
        deadline,
      }),
      signature,
    });
  } catch {
    return null;
  }
  if (recovered.toLowerCase() !== input.expectedSigner.toLowerCase()) return null;
  return { deadline, signature };
}

async function reusableVoucherAuthorization(input: {
  responseJson: unknown;
  chain: AirdropChainConfig;
  poolId: bigint;
  voucherId: Hex;
  account: EvmAddress;
  amountWei: bigint;
  minDeadline: number;
  expectedSigner: EvmAddress;
}): Promise<ReusableAuthorization | null> {
  const authorization = asRecord(asRecord(input.responseJson)?.authorization);
  if (authorization === null) return null;
  const deadline = authorization.deadline;
  const signatureValue = authorization.signature;
  if (
    typeof deadline !== 'number' ||
    !Number.isSafeInteger(deadline) ||
    deadline <= input.minDeadline ||
    typeof signatureValue !== 'string' ||
    !isValidSignature65(signatureValue)
  ) {
    return null;
  }
  if (
    authorization.mode !== 'voucher' ||
    authorization.chainId !== input.chain.chainId ||
    String(authorization.poolId) !== input.poolId.toString() ||
    !sameLowerString(authorization.voucherId, input.voucherId) ||
    !sameLowerString(authorization.verifyingContract, input.chain.distributor) ||
    !sameLowerString(authorization.credit, input.chain.credit) ||
    !sameLowerString(authorization.account, input.account) ||
    String(authorization.amountWei) !== input.amountWei.toString()
  ) {
    return null;
  }
  const signature = signatureValue.toLowerCase() as Hex;
  let recovered: string;
  try {
    recovered = await recoverAddress({
      hash: voucherClaimDigest({
        chainId: input.chain.chainId,
        verifyingContract: input.chain.distributor,
        poolId: input.poolId,
        voucherId: input.voucherId,
        credit: input.chain.credit,
        account: input.account,
        amount: input.amountWei,
        deadline,
      }),
      signature,
    });
  } catch {
    return null;
  }
  if (recovered.toLowerCase() !== input.expectedSigner.toLowerCase()) return null;
  return { deadline, signature };
}

export interface VerifiedRateLimitSubject {
  evmAddress?: string;
  solanaAddress?: string;
}

interface ClaimReportOptions {
  reserveReport?: () => Promise<void>;
}

export interface AirdropService {
  readonly config: AirdropPolicyConfig;
  readonly pool: Pool;
  importSnapshot(
    globalDir: string,
    mode?: 'production' | 'fixture',
  ): Promise<{
    snapshotId: number;
    created: boolean;
    active: boolean;
  }>;
  seedFixture(
    globalDir: string,
  ): Promise<{ snapshotId: number; created: boolean; active: boolean }>;
  activateSnapshot(input: {
    snapshotId?: number | undefined;
    approvedBy: string;
    approvalRef: string;
  }): Promise<SnapshotRow>;
  validateStartup(): Promise<StartupIssue[]>;
  getConfig(): Promise<AirdropConfigResponse>;
  getAccount(address: string): Promise<ClaimAccountResponse>;
  getAccountVouchers(
    body: unknown,
    options?: { onVerified?: (subject: VerifiedRateLimitSubject) => void | Promise<void> },
  ): Promise<AccountVouchersResponse>;
  getSolanaAccount(address: string): Promise<SolanaAccountResponse>;
  lookupSolanaBinding(
    body: unknown,
    options?: { onVerified?: (subject: VerifiedRateLimitSubject) => void | Promise<void> },
  ): Promise<SolanaBindingLookupResponse>;
  authorizeMerkle(
    body: unknown,
    options?: { onVerified?: (subject: VerifiedRateLimitSubject) => void | Promise<void> },
  ): Promise<MerkleAuthorizationResponse>;
  reportMerkleClaim(body: unknown, options?: ClaimReportOptions): Promise<MerkleClaimResponse>;
  bindSolana(
    body: unknown,
    options?: { onVerified?: (subject: VerifiedRateLimitSubject) => void | Promise<void> },
  ): Promise<SolanaBindingResponse>;
  authorizeVoucher(
    body: unknown,
    options?: { onVerified?: (subject: VerifiedRateLimitSubject) => void | Promise<void> },
  ): Promise<VoucherAuthorizationResponse>;
  reportVoucherClaim(body: unknown, options?: ClaimReportOptions): Promise<VoucherClaimResponse>;
  reconcile(): Promise<ReconcileResponse>;
}

interface MerklePrepared {
  snapshot: SnapshotRow;
  allocation: Awaited<ReturnType<typeof findEligibleAllocation>> & object;
  chain: AirdropChainConfig;
  existingLock: ChainLockRecord | null;
  deadline: number;
  nonce: Hex;
  account: EvmAddress;
}

export function createAirdropService(deps: AirdropServiceDeps): AirdropService {
  const { config, pool, evmSigner, voucherSigner, readers } = deps;
  const nowSeconds = deps.nowSeconds ?? (() => Math.floor(Date.now() / 1000));
  const startupCacheMs = deps.startupCacheMs ?? 0;
  const configStatusTimeoutMs = deps.configStatusTimeoutMs ?? DEFAULT_CONFIG_STATUS_TIMEOUT_MS;
  const log = deps.logger;
  let startupCacheValid = false;
  let startupCacheAt = 0;
  let startupInFlight: Promise<StartupIssue[]> | null = null;
  let configCache: { at: number; value: AirdropConfigResponse } | null = null;
  let configInFlight: Promise<AirdropConfigResponse> | null = null;
  let configCacheGeneration = 0;
  const chainCampaignCache = new Map<
    number,
    { at: number; value: { campaign: MerkleCampaignView; paused: boolean } }
  >();
  const chainCampaignInFlight = new Map<
    number,
    Promise<{ campaign: MerkleCampaignView; paused: boolean }>
  >();
  let chainCampaignCacheGeneration = 0;
  const environment = config.environment;
  const chainById = new Map<number, AirdropChainConfig>(
    config.chains.map((chain) => [chain.chainId, chain]),
  );
  const trackedChains = config.chains.filter((chain) => chain.tracked);
  const enabledChains = config.chains.filter((chain) => chain.enabled);
  const voucherChain = config.chains.find((chain) => chain.voucherPool !== undefined);
  let startupIssues: StartupIssue[] = [];

  const requireReader = (chainId: number): ChainReader => {
    const reader = readers.get(chainId);
    if (reader === undefined) {
      throw new AirdropError('RPC_UNAVAILABLE', `no RPC reader for chain ${chainId}`, { chainId });
    }
    return reader;
  };

  const signerAddresses = async (): Promise<{
    evmAddress: EvmAddress;
    voucherAddress: EvmAddress;
  }> => {
    try {
      const evmAddress = await evmSigner.getAddress();
      const voucherAddress = await voucherSigner.getAddress();
      return { evmAddress, voucherAddress };
    } catch {
      throw new AirdropError('SIGNER_UNAVAILABLE', 'signer address is unavailable');
    }
  };

  const checkCampaignConfig = async (
    chain: AirdropChainConfig,
    campaign: MerkleCampaignView,
    snapshot: Pick<SnapshotRow, 'merkleRoot' | 'evmTotalWei'> | null,
    evmAddress: EvmAddress | null,
  ): Promise<StartupIssue[]> => {
    const issues: StartupIssue[] = [];
    if (campaign.credit !== chain.credit) {
      issues.push({
        code: 'CONFIG_MISMATCH',
        chainId: chain.chainId,
        message: 'campaign credit does not match configured credit',
      });
    }
    if (!campaign.requireSigner) {
      issues.push({
        code: 'CONFIG_MISMATCH',
        chainId: chain.chainId,
        message: 'campaign requireSigner must be true',
      });
    }
    if (evmAddress !== null && campaign.signer !== evmAddress) {
      issues.push({
        code: 'CONFIG_MISMATCH',
        chainId: chain.chainId,
        message: 'campaign signer does not match the configured signer provider',
      });
    }
    if (campaign.startTime !== chain.startTime || campaign.endTime !== chain.endTime) {
      issues.push({
        code: 'CONFIG_MISMATCH',
        chainId: chain.chainId,
        message: 'campaign time window does not match configuration',
      });
    }
    if (campaign.cap !== chain.capWei) {
      issues.push({
        code: 'CONFIG_MISMATCH',
        chainId: chain.chainId,
        message: 'campaign cap does not match configuration',
      });
    }
    if (snapshot !== null) {
      if (campaign.merkleRoot.toLowerCase() !== snapshot.merkleRoot.toLowerCase()) {
        issues.push({
          code: 'CONFIG_MISMATCH',
          chainId: chain.chainId,
          message: 'campaign merkleRoot does not match the active snapshot',
        });
      }
      if (campaign.cap !== snapshot.evmTotalWei) {
        issues.push({
          code: 'CONFIG_MISMATCH',
          chainId: chain.chainId,
          message: 'campaign cap does not equal the active snapshot EVM total',
        });
      }
    }
    return issues;
  };

  const checkVoucherPoolConfig = (
    chain: AirdropChainConfig,
    voucherPool: VoucherPoolView,
    snapshot: Pick<SnapshotRow, 'solanaPoolId' | 'solanaTotalWei'> | null,
    voucherAddress: EvmAddress | null,
  ): StartupIssue[] => {
    const poolConfig = chain.voucherPool;
    if (poolConfig === undefined) return [];
    const issues: StartupIssue[] = [];
    if (voucherPool.credit !== chain.credit) {
      issues.push({
        code: 'CONFIG_MISMATCH',
        chainId: chain.chainId,
        message: 'VoucherPool credit does not match configured credit',
      });
    }
    if (voucherAddress !== null && voucherPool.signer !== voucherAddress) {
      issues.push({
        code: 'CONFIG_MISMATCH',
        chainId: chain.chainId,
        message: 'VoucherPool signer does not match the configured signer provider',
      });
    }
    if (voucherPool.startTime !== chain.startTime || voucherPool.endTime !== chain.endTime) {
      issues.push({
        code: 'CONFIG_MISMATCH',
        chainId: chain.chainId,
        message: 'VoucherPool time window does not match configuration',
      });
    }
    if (voucherPool.cap !== poolConfig.capWei) {
      issues.push({
        code: 'CONFIG_MISMATCH',
        chainId: chain.chainId,
        message: 'VoucherPool cap does not match configuration',
      });
    }
    if (voucherPool.maxClaimAmount !== poolConfig.maxClaimAmountWei) {
      issues.push({
        code: 'CONFIG_MISMATCH',
        chainId: chain.chainId,
        message: 'VoucherPool maxClaimAmount does not match configuration',
      });
    }
    if (snapshot !== null) {
      if (poolConfig.poolId !== snapshot.solanaPoolId) {
        issues.push({
          code: 'CONFIG_MISMATCH',
          chainId: chain.chainId,
          message: 'VoucherPool id does not match the active snapshot',
        });
      }
      if (voucherPool.cap !== snapshot.solanaTotalWei) {
        issues.push({
          code: 'CONFIG_MISMATCH',
          chainId: chain.chainId,
          message: 'VoucherPool cap does not equal the active snapshot Solana total',
        });
      }
    }
    return issues;
  };

  const validateChain = async (
    chain: AirdropChainConfig,
    snapshot: SnapshotRow | null,
    addresses: { evmAddress: EvmAddress; voucherAddress: EvmAddress } | null,
  ): Promise<StartupIssue[]> => {
    const issues: StartupIssue[] = [];
    const reader = readers.get(chain.chainId);
    if (reader === undefined) {
      issues.push({
        code: 'RPC_UNAVAILABLE',
        chainId: chain.chainId,
        message: 'no RPC reader configured for tracked chain',
      });
      return issues;
    }
    if (!chain.enabled) {
      try {
        await reader.isReachable();
      } catch {
        issues.push({
          code: 'RPC_UNAVAILABLE',
          chainId: chain.chainId,
          message: 'RPC is unreachable',
        });
      }
      return issues;
    }
    if (isZeroAddress(chain.distributor) || isZeroAddress(chain.credit)) {
      issues.push({
        code: 'CONFIG_MISMATCH',
        chainId: chain.chainId,
        message: 'distributor and credit addresses must be non-zero',
      });
      return issues;
    }
    try {
      const [hasDistributor, hasCredit] = await Promise.all([
        reader.hasCode(chain.distributor),
        reader.hasCode(chain.credit),
      ]);
      if (!hasDistributor || !hasCredit) {
        issues.push({
          code: 'CONFIG_MISMATCH',
          chainId: chain.chainId,
          message: 'distributor or credit has no code',
        });
        return issues;
      }
      const state: ChainValidationState =
        reader.readValidationBundle !== undefined
          ? await reader.readValidationBundle({
              campaignId: config.campaignId,
              voucherPoolId: chain.voucherPool?.poolId,
              credit: chain.credit,
              minter: chain.distributor,
            })
          : {
              symbol: await reader.readSymbol(chain.credit),
              decimals: await reader.readDecimals(chain.credit),
              campaign: await reader.readCampaign(config.campaignId),
              voucherPool:
                chain.voucherPool === undefined
                  ? null
                  : await reader.readVoucherPool(chain.voucherPool.poolId),
              mintCap: await reader.readMintCap(chain.credit, chain.distributor),
              failed: {
                symbol: false,
                decimals: false,
                campaign: false,
                voucherPool: false,
                mintCap: false,
              },
            };
      const rpcReadFailed =
        state.failed.symbol ||
        state.failed.decimals ||
        state.failed.campaign ||
        state.failed.voucherPool ||
        state.failed.mintCap;
      const { symbol, decimals, campaign } = state;
      if (
        (symbol !== null && symbol !== TOKEN_SYMBOL) ||
        (decimals !== null && decimals !== TOKEN_DECIMALS)
      ) {
        issues.push({
          code: 'CONFIG_MISMATCH',
          chainId: chain.chainId,
          message: `credit metadata must be ${TOKEN_SYMBOL}/${TOKEN_DECIMALS}`,
        });
      }
      if (!state.failed.campaign && campaign === null) {
        issues.push({
          code: 'CONFIG_MISMATCH',
          chainId: chain.chainId,
          message: 'MerkleCampaign is missing on chain',
        });
      } else if (campaign !== null) {
        issues.push(
          ...(await checkCampaignConfig(chain, campaign, snapshot, addresses?.evmAddress ?? null)),
        );
      }
      let expectedMintCap = chain.capWei;
      if (chain.voucherPool !== undefined) {
        const voucherPool = state.voucherPool;
        if (!state.failed.voucherPool && voucherPool === null) {
          issues.push({
            code: 'CONFIG_MISMATCH',
            chainId: chain.chainId,
            message: 'VoucherPool is missing on chain',
          });
        } else if (voucherPool !== null) {
          issues.push(
            ...checkVoucherPoolConfig(
              chain,
              voucherPool,
              snapshot,
              addresses?.voucherAddress ?? null,
            ),
          );
        }
        expectedMintCap += chain.voucherPool.capWei;
      }
      const mintCap = state.mintCap;
      if (!state.failed.mintCap && mintCap !== null && mintCap < expectedMintCap) {
        issues.push({
          code: 'CONFIG_MISMATCH',
          chainId: chain.chainId,
          message: 'credit mintCap is below the chain campaign/pool caps',
        });
      }
      if (rpcReadFailed) {
        issues.push({
          code: 'RPC_UNAVAILABLE',
          chainId: chain.chainId,
          message: 'RPC read failed during startup validation',
        });
      }
    } catch {
      try {
        await reader.isReachable();
        issues.push({
          code: 'RPC_UNAVAILABLE',
          chainId: chain.chainId,
          message: 'RPC read failed during startup validation',
        });
      } catch {
        issues.push({
          code: 'RPC_UNAVAILABLE',
          chainId: chain.chainId,
          message: 'RPC is unreachable',
        });
      }
    }
    return issues;
  };

  const runValidateStartup = async (): Promise<StartupIssue[]> => {
    const issues: StartupIssue[] = [];
    let addresses: { evmAddress: EvmAddress; voucherAddress: EvmAddress } | null = null;
    try {
      addresses = await signerAddresses();
    } catch (error) {
      if (error instanceof AirdropError) {
        issues.push({ code: error.code, message: error.message });
      } else {
        issues.push({ code: 'SIGNER_UNAVAILABLE', message: 'signer address is unavailable' });
      }
    }
    if (addresses !== null) {
      if (addresses.evmAddress === addresses.voucherAddress) {
        issues.push({
          code: 'CONFIG_MISMATCH',
          message: 'EVM and voucher signers must be distinct',
        });
      }
      if (
        config.expectedEvmSignerAddress !== undefined &&
        config.expectedEvmSignerAddress !== addresses.evmAddress
      ) {
        issues.push({
          code: 'CONFIG_MISMATCH',
          message: 'EVM signer address does not match configured expected address',
        });
      }
      if (
        config.expectedVoucherSignerAddress !== undefined &&
        config.expectedVoucherSignerAddress !== addresses.voucherAddress
      ) {
        issues.push({
          code: 'CONFIG_MISMATCH',
          message: 'voucher signer address does not match configured expected address',
        });
      }
    }
    const snapshot = await findActiveSnapshot(pool, environment, config.campaignId);
    // Chain validation runs without signer address comparisons when the signer
    // is unavailable; a missing signer is already reported as SIGNER_UNAVAILABLE.
    const chainIssueGroups = await Promise.all(
      trackedChains.map((chain) => validateChain(chain, snapshot, addresses)),
    );
    for (const chainIssues of chainIssueGroups) issues.push(...chainIssues);
    startupIssues = issues;
    startupCacheValid = issues.length === 0;
    startupCacheAt = startupCacheValid ? Date.now() : 0;
    return issues;
  };

  const validateStartup = (): Promise<StartupIssue[]> => {
    if (startupInFlight !== null) return startupInFlight;
    const run = runValidateStartup();
    startupInFlight = run;
    const clear = (): void => {
      if (startupInFlight === run) startupInFlight = null;
    };
    run.then(clear, clear);
    return run;
  };

  const currentStartupIssues = async (): Promise<StartupIssue[]> => {
    if (startupCacheMs > 0 && startupCacheValid && Date.now() - startupCacheAt < startupCacheMs) {
      return startupIssues;
    }
    return await validateStartup();
  };

  const invalidateStartupCache = (): void => {
    startupCacheValid = false;
    startupCacheAt = 0;
    configCache = null;
    configCacheGeneration += 1;
    configInFlight = null;
    chainCampaignCacheGeneration += 1;
    chainCampaignCache.clear();
    chainCampaignInFlight.clear();
  };

  const assertSigningReady = async (): Promise<{
    evmAddress: EvmAddress;
    voucherAddress: EvmAddress;
  }> => {
    if (!config.signingEnabled) {
      throw new AirdropError('SIGNER_UNAVAILABLE', 'claim signing is disabled');
    }
    const issues = await currentStartupIssues();
    const signerIssue = issues.find((issue) => issue.code === 'SIGNER_UNAVAILABLE');
    if (signerIssue !== undefined) {
      throw new AirdropError('SIGNER_UNAVAILABLE', signerIssue.message);
    }
    const configIssue = issues.find((issue) => issue.code === 'CONFIG_MISMATCH');
    if (configIssue !== undefined) {
      throw new AirdropError('CONFIG_MISMATCH', configIssue.message, {
        chainId: configIssue.chainId ?? null,
      });
    }
    const rpcIssue = issues.find((issue) => issue.code === 'RPC_UNAVAILABLE');
    if (rpcIssue !== undefined) {
      throw new AirdropError('RPC_UNAVAILABLE', rpcIssue.message, {
        chainId: rpcIssue.chainId ?? null,
      });
    }
    return await signerAddresses();
  };

  const readChainCampaign = async (
    chain: AirdropChainConfig,
    pausedPromise?: Promise<boolean>,
  ): Promise<{ campaign: MerkleCampaignView; paused: boolean }> => {
    const reader = requireReader(chain.chainId);
    try {
      const [campaign, distributorPaused] =
        pausedPromise === undefined && reader.readCampaignWithPaused !== undefined
          ? await reader
              .readCampaignWithPaused(config.campaignId)
              .then((result) => [result.campaign, result.paused] as const)
          : await Promise.all([
              reader.readCampaign(config.campaignId),
              pausedPromise ?? reader.readDistributorPaused(),
            ]);
      if (campaign === null) {
        throw new AirdropError('CONFIG_MISMATCH', 'MerkleCampaign is missing on chain', {
          chainId: chain.chainId,
        });
      }
      return { campaign, paused: distributorPaused || campaign.paused };
    } catch (error) {
      if (error instanceof AirdropError) throw error;
      throw new AirdropError('RPC_UNAVAILABLE', 'RPC read failed', { chainId: chain.chainId });
    }
  };

  const readCachedChainCampaign = (
    chain: AirdropChainConfig,
  ): Promise<{ campaign: MerkleCampaignView; paused: boolean }> => {
    if (startupCacheMs <= 0) return readChainCampaign(chain);
    const cached = chainCampaignCache.get(chain.chainId);
    if (cached !== undefined && Date.now() - cached.at < startupCacheMs) {
      return Promise.resolve(cached.value);
    }
    const existing = chainCampaignInFlight.get(chain.chainId);
    if (existing !== undefined) return existing;
    const generation = chainCampaignCacheGeneration;
    const run = readChainCampaign(chain).then((value) => {
      if (generation === chainCampaignCacheGeneration) {
        chainCampaignCache.set(chain.chainId, { at: Date.now(), value });
      }
      return value;
    });
    chainCampaignInFlight.set(chain.chainId, run);
    const clear = (): void => {
      if (chainCampaignInFlight.get(chain.chainId) === run) {
        chainCampaignInFlight.delete(chain.chainId);
      }
    };
    run.then(clear, clear);
    return run;
  };

  const readChainVoucherPool = async (
    chain: AirdropChainConfig,
    pausedPromise?: Promise<boolean>,
  ) => {
    const reader = requireReader(chain.chainId);
    const poolConfig = chain.voucherPool;
    if (poolConfig === undefined) {
      throw new AirdropError('CHAIN_NOT_SUPPORTED', 'voucher pool is not configured');
    }
    try {
      const [voucherPool, distributorPaused] =
        pausedPromise === undefined && reader.readVoucherPoolWithPaused !== undefined
          ? await reader
              .readVoucherPoolWithPaused(poolConfig.poolId)
              .then((result) => [result.voucherPool, result.paused] as const)
          : await Promise.all([
              reader.readVoucherPool(poolConfig.poolId),
              pausedPromise ?? reader.readDistributorPaused(),
            ]);
      if (voucherPool === null) {
        throw new AirdropError('CONFIG_MISMATCH', 'VoucherPool is missing on chain', {
          chainId: chain.chainId,
        });
      }
      return { voucherPool, paused: distributorPaused || voucherPool.paused };
    } catch (error) {
      if (error instanceof AirdropError) throw error;
      throw new AirdropError('RPC_UNAVAILABLE', 'RPC read failed', { chainId: chain.chainId });
    }
  };

  const chainStatusForConfig = async (
    chain: AirdropChainConfig,
    pausedPromise?: Promise<boolean>,
  ): Promise<AirdropChainStatus> => {
    try {
      const { paused } = await readChainCampaign(chain, pausedPromise);
      return chainStatus(nowSeconds(), paused, chain.startTime, chain.endTime);
    } catch {
      return 'unavailable';
    }
  };

  const voucherStatusForConfig = async (
    pausedPromise?: Promise<boolean>,
  ): Promise<AirdropChainStatus> => {
    if (voucherChain === undefined || voucherChain.voucherPool === undefined) return 'unavailable';
    try {
      const { paused } = await readChainVoucherPool(voucherChain, pausedPromise);
      return chainStatus(nowSeconds(), paused, voucherChain.startTime, voucherChain.endTime);
    } catch {
      return 'unavailable';
    }
  };

  const solanaVouchersFor = async (evmAddress: EvmAddress): Promise<SolanaVoucherView[]> => {
    if (
      voucherChain === undefined ||
      !voucherChain.tracked ||
      voucherChain.voucherPool === undefined
    ) {
      return [];
    }
    const rows = await listSolanaVoucherRowsForEvm(pool, environment, evmAddress, config.poolId);
    return rows.map((row) => ({
      solanaAddress: row.solanaAddress,
      voucherId: row.voucherId,
      amountUsd: row.amountUsd,
      amountWei: row.amountWei.toString(),
      tier: row.tier,
      protocols: row.protocols,
      claimChainId: voucherChain.voucherPool!.claimChainId,
      status: row.txHash === null ? 'unclaimed' : 'claimed',
      txHash: row.txHash,
    }));
  };

  return {
    config,
    pool,
    async importSnapshot(globalDir, mode = 'production') {
      const snapshot = loadValidatedSnapshot(globalDir, mode);
      const result =
        mode === 'fixture'
          ? await importValidatedSnapshot(pool, environment, snapshot, {
              activate: true,
              approvedBy: 'fixture-seed',
              approvalRef: 'fixture-seed',
            })
          : await importValidatedSnapshot(pool, environment, snapshot, { activate: false });
      invalidateStartupCache();
      return result;
    },
    async seedFixture(globalDir) {
      return await this.importSnapshot(globalDir, 'fixture');
    },
    async activateSnapshot(input) {
      if (input.approvedBy.trim().length === 0 || input.approvalRef.trim().length === 0) {
        throw new AirdropError('INVALID_REQUEST', 'approvedBy and approvalRef are required');
      }
      const result = await activateSnapshot(pool, {
        environment,
        campaignId: config.campaignId,
        snapshotId: input.snapshotId,
        approvedBy: input.approvedBy,
        approvalRef: input.approvalRef,
      });
      invalidateStartupCache();
      return result;
    },
    validateStartup,
    getConfig(): Promise<AirdropConfigResponse> {
      if (
        startupCacheMs > 0 &&
        configCache !== null &&
        Date.now() - configCache.at < startupCacheMs
      ) {
        return Promise.resolve(configCache.value);
      }
      if (configInFlight !== null) return configInFlight;
      const generation = configCacheGeneration;
      const run = (async (): Promise<AirdropConfigResponse> => {
        const pausedByChain = new Map<number, Promise<boolean>>();
        const stateByChain = new Map<number, Promise<ChainConfigState>>();
        const pausedFor = (chain: AirdropChainConfig): Promise<boolean> => {
          let promise = pausedByChain.get(chain.chainId);
          if (promise === undefined) {
            promise = Promise.resolve().then(() => {
              const reader = requireReader(chain.chainId);
              return reader.readDistributorPaused();
            });
            promise.catch(() => {});
            pausedByChain.set(chain.chainId, promise);
          }
          return promise;
        };
        const stateFor = (chain: AirdropChainConfig): Promise<ChainConfigState> | null => {
          const reader = readers.get(chain.chainId);
          if (reader?.readConfigState === undefined) return null;
          let promise = stateByChain.get(chain.chainId);
          if (promise === undefined) {
            promise = reader.readConfigState({
              campaignId: config.campaignId,
              voucherPoolId: chain.voucherPool?.poolId,
            });
            promise.catch(() => {});
            stateByChain.set(chain.chainId, promise);
          }
          return promise;
        };
        const chainStatusFor = async (chain: AirdropChainConfig): Promise<AirdropChainStatus> => {
          const statePromise = stateFor(chain);
          if (statePromise === null) {
            return await chainStatusForConfig(chain, pausedFor(chain));
          }
          try {
            const state = await statePromise;
            if (state.paused === null || state.campaign === null) return 'unavailable';
            return chainStatus(
              nowSeconds(),
              state.paused || state.campaign.paused,
              chain.startTime,
              chain.endTime,
            );
          } catch {
            return 'unavailable';
          }
        };
        const voucherStatusFor = async (chain: AirdropChainConfig): Promise<AirdropChainStatus> => {
          const statePromise = stateFor(chain);
          if (statePromise === null) {
            return await voucherStatusForConfig(pausedFor(chain));
          }
          try {
            const state = await statePromise;
            if (state.paused === null || state.voucherPool === null) return 'unavailable';
            return chainStatus(
              nowSeconds(),
              state.paused || state.voucherPool.paused,
              chain.startTime,
              chain.endTime,
            );
          } catch {
            return 'unavailable';
          }
        };
        const solanaDisplayed =
          voucherChain !== undefined &&
          voucherChain.enabled &&
          voucherChain.voucherPool !== undefined;
        const [chainEntries, voucherStatus] = await Promise.all([
          Promise.all(
            enabledChains.map(async (chain) => {
              const status = await withTimeout(
                chainStatusFor(chain),
                configStatusTimeoutMs,
                () => 'unavailable' as const,
              );
              return { chain, status };
            }),
          ),
          solanaDisplayed
            ? withTimeout(
                voucherStatusFor(voucherChain!),
                configStatusTimeoutMs,
                () => 'unavailable' as const,
              )
            : Promise.resolve('unavailable' as const),
        ]);
        const enabledStatuses: AirdropChainStatus[] = chainEntries.map((entry) => entry.status);
        const chainItems: AirdropConfigResponse['claimChains'] = chainEntries.map(
          ({ chain, status }) => ({
            key: chain.key,
            chainId: chain.chainId,
            displayName: chain.displayName,
            enabled: true,
            status,
            distributor: chain.distributor,
            credit: chain.credit,
            startTime: chain.startTime,
            endTime: chain.endTime,
            capWei: chain.capWei.toString(),
          }),
        );
        const solana: AirdropConfigResponse['solana'] = solanaDisplayed
          ? {
              enabled: true,
              wallet: 'phantom',
              status: voucherStatus,
              claimChainId: voucherChain!.voucherPool!.claimChainId,
              poolId: voucherChain!.voucherPool!.poolId.toString(),
              capWei: voucherChain!.voucherPool!.capWei.toString(),
            }
          : {
              enabled: false,
              wallet: 'phantom',
              status: 'unavailable',
              claimChainId: null,
              poolId: config.poolId.toString(),
              capWei: '0',
            };
        const response: AirdropConfigResponse = {
          environment,
          appDomain: config.appDomain,
          tokenSymbol: TOKEN_SYMBOL,
          decimals: TOKEN_DECIMALS,
          campaignId: config.campaignId.toString(),
          campaignStatus: campaignStatus(enabledStatuses),
          poolId: config.poolId.toString(),
          claimChains: chainItems,
          solana,
        };
        if (startupCacheMs > 0 && generation === configCacheGeneration) {
          configCache = { at: Date.now(), value: response };
        }
        return response;
      })();
      configInFlight = run;
      const clear = (): void => {
        if (configInFlight === run) configInFlight = null;
      };
      run.then(clear, clear);
      return run;
    },
    async getAccount(addressInput) {
      if (!isValidEvmAddress(addressInput)) {
        throw new AirdropError('INVALID_REQUEST', 'account must be a valid EVM address');
      }
      const account = normalizeEvmAddress(addressInput);
      const enabledIds = enabledChains.map((chain) => chain.chainId);
      const fallbackDefault =
        enabledChains.find((chain) => chain.key === 'ethereum')?.chainId ?? enabledIds[0] ?? null;
      const { snapshot, allocation, lock, claimRecord } = await findAccountClaimState(
        pool,
        environment,
        config.campaignId,
        account,
      );
      if (snapshot === null) {
        return {
          environment,
          campaignId: config.campaignId.toString(),
          snapshotUtc: null,
          account,
          eligible: false,
          claimable: false,
          reasonCode: 'SNAPSHOT_NOT_ACTIVE',
          allocation: null,
          defaultTargetChainId: fallbackDefault,
          lock: null,
          claimed: { status: 'unclaimed', chainId: null, txHash: null },
        };
      }
      let claimed: ClaimAccountResponse['claimed'] =
        claimRecord === null
          ? { status: 'unclaimed', chainId: null, txHash: null }
          : { status: 'claimed', chainId: claimRecord.chainId, txHash: claimRecord.txHash };
      let rpcUnavailable = false;
      if (claimRecord === null && allocation !== null) {
        const outcomes = await Promise.allSettled(
          trackedChains.map(async (chain) => {
            const reader = readers.get(chain.chainId);
            if (reader === undefined) {
              throw new AirdropError('RPC_UNAVAILABLE', 'missing tracked chain reader', {
                chainId: chain.chainId,
              });
            }
            return await reader.readClaimed(config.campaignId, account);
          }),
        );
        for (let index = 0; index < trackedChains.length; index += 1) {
          const outcome = outcomes[index]!;
          if (outcome.status === 'fulfilled' && outcome.value > 0n) {
            claimed = { status: 'claimed', chainId: trackedChains[index]!.chainId, txHash: null };
            rpcUnavailable = false;
            break;
          }
          if (outcome.status === 'rejected') {
            rpcUnavailable = true;
          }
        }
      }
      let reasonCode: string | null = null;
      if (allocation === null) {
        reasonCode = 'ELIGIBILITY_NOT_FOUND';
      } else if (claimed.status === 'claimed') {
        reasonCode = 'ALREADY_CLAIMED';
      } else if (!config.signingEnabled) {
        reasonCode = 'SIGNER_UNAVAILABLE';
      } else if (rpcUnavailable) {
        reasonCode = 'RPC_UNAVAILABLE';
      } else {
        const pendingIssues = await currentStartupIssues();
        const startupReason = pendingIssues.some((issue) => issue.code === 'SIGNER_UNAVAILABLE')
          ? 'SIGNER_UNAVAILABLE'
          : pendingIssues.some((issue) => issue.code === 'CONFIG_MISMATCH')
            ? 'CONFIG_MISMATCH'
            : pendingIssues.some((issue) => issue.code === 'RPC_UNAVAILABLE')
              ? 'RPC_UNAVAILABLE'
              : null;
        if (startupReason !== null) {
          reasonCode = startupReason;
        } else {
          const targetChainId =
            lock?.targetChainId ??
            defaultTargetChainId(environment, allocation.primaryChain, enabledIds);
          if (targetChainId === null) {
            reasonCode = 'NO_ACTIVE_CHAIN';
          } else {
            const chain = chainById.get(targetChainId);
            if (chain === undefined || !chain.enabled) {
              reasonCode = lock !== null ? 'LOCKED_CHAIN_DISABLED' : 'NO_ACTIVE_CHAIN';
            } else {
              try {
                const { campaign, paused } = await readCachedChainCampaign(chain);
                const addresses = await signerAddresses();
                const issues = await checkCampaignConfig(
                  chain,
                  campaign,
                  snapshot,
                  addresses.evmAddress,
                );
                if (issues.length > 0) reasonCode = 'CONFIG_MISMATCH';
                else if (paused) reasonCode = 'CAMPAIGN_PAUSED';
                else if (chain.startTime !== 0 && nowSeconds() < campaign.startTime) {
                  reasonCode = 'CAMPAIGN_NOT_STARTED';
                } else if (chain.endTime !== 0 && nowSeconds() > campaign.endTime) {
                  reasonCode = 'CAMPAIGN_ENDED';
                } else if (campaign.minted + allocation.amountWei > campaign.cap) {
                  reasonCode = 'NO_ACTIVE_CHAIN';
                }
              } catch (error) {
                if (error instanceof AirdropError && error.code === 'SIGNER_UNAVAILABLE') {
                  reasonCode = 'SIGNER_UNAVAILABLE';
                } else if (error instanceof AirdropError && error.code === 'CONFIG_MISMATCH') {
                  reasonCode = 'CONFIG_MISMATCH';
                } else {
                  reasonCode = 'RPC_UNAVAILABLE';
                }
              }
            }
          }
        }
      }
      return {
        environment,
        campaignId: config.campaignId.toString(),
        snapshotUtc: snapshot.snapshotUtc,
        account,
        eligible: allocation !== null,
        claimable: reasonCode === null,
        reasonCode,
        allocation:
          allocation === null
            ? null
            : {
                amountUsd: allocation.amountUsd,
                amountWei: allocation.amountWei.toString(),
                tier: allocation.tier,
                primaryChain: allocation.primaryChain,
                protocols: allocation.protocols,
              },
        defaultTargetChainId:
          allocation === null
            ? fallbackDefault
            : (defaultTargetChainId(environment, allocation.primaryChain, enabledIds) ??
              fallbackDefault),
        lock: lock === null ? null : { targetChainId: lock.targetChainId, lockedAt: lock.lockedAt },
        claimed,
      };
    },
    async getAccountVouchers(bodyInput, options) {
      const body = requireRecordBody(bodyInput);
      const account = readAddress(body, 'account');
      const chainId = readInteger(body, 'chainId');
      if (!chainById.has(chainId)) {
        throw new AirdropError(
          'CHAIN_NOT_SUPPORTED',
          'chainId is not configured for claim lookups',
        );
      }
      const appDomain = readString(body, 'appDomain');
      const envLabel = readString(body, 'environment');
      const nonce = readBytes32(body, 'nonce');
      const now = nowSeconds();
      const deadline = parseLookupDeadline(body, now);
      const signature = readSignature65(body, 'signature');
      if (appDomain !== config.appDomain || envLabel !== environment) {
        throw new AirdropError(
          'INVALID_REQUEST',
          'appDomain/environment does not match configuration',
        );
      }
      if (
        !(await verifyAirdropAccountLookup(
          {
            appDomain,
            environment: envLabel,
            account,
            nonce,
            deadline,
          },
          chainId,
          signature,
        ))
      ) {
        throw new AirdropError('INVALID_SIGNATURE', 'invalid AirdropAccountLookup signature');
      }
      await options?.onVerified?.({ evmAddress: account });
      const snapshot = await findActiveSnapshot(pool, environment, config.campaignId);
      if (snapshot === null) {
        return {
          environment,
          poolId: config.poolId.toString(),
          account,
          solanaVouchers: [],
        };
      }
      return {
        environment,
        poolId: config.poolId.toString(),
        account,
        solanaVouchers: await solanaVouchersFor(account),
      };
    },
    async getSolanaAccount(addressInput) {
      if (typeof addressInput !== 'string' || addressInput.length === 0) {
        throw new AirdropError('INVALID_REQUEST', 'invalid Solana address');
      }
      let decoded;
      try {
        decoded = decodeSolanaAddress(addressInput);
      } catch {
        throw new AirdropError('INVALID_REQUEST', 'invalid Solana address');
      }
      const base: SolanaAccountResponse = {
        environment,
        poolId: config.poolId.toString(),
        solanaAddress: addressInput,
        eligible: false,
        allocation: null,
      };
      const snapshot = await findActiveSnapshot(pool, environment, config.campaignId);
      if (snapshot === null) return base;
      const allocation = await findSolanaAllocation(
        pool,
        environment,
        config.poolId,
        decoded.bytes,
      );
      if (allocation !== null) {
        base.eligible = true;
        base.allocation = {
          amountUsd: allocation.amountUsd,
          amountWei: allocation.amountWei.toString(),
          tier: allocation.tier,
          protocols: allocation.protocols,
        };
      }
      return base;
    },
    async lookupSolanaBinding(bodyInput, options) {
      const body = requireRecordBody(bodyInput);
      const poolId = readBigIntRef(body, 'poolId');
      if (poolId !== config.poolId) {
        throw new AirdropError('INVALID_REQUEST', 'poolId does not match configuration');
      }
      const solanaAddress = readString(body, 'solanaAddress');
      let decoded;
      try {
        decoded = decodeSolanaAddress(solanaAddress);
      } catch {
        throw new AirdropError('INVALID_REQUEST', 'invalid Solana address');
      }
      const appDomain = readString(body, 'appDomain');
      const envLabel = readString(body, 'environment');
      const nonce = readBytes32(body, 'nonce');
      const now = nowSeconds();
      const deadline = parseLookupDeadline(body, now);
      const solanaSignature = readString(body, 'solanaSignature');
      if (!isValidSolanaSignature(solanaSignature)) {
        throw new AirdropError(
          'INVALID_REQUEST',
          'solanaSignature must be a 64-byte hex signature',
        );
      }
      if (appDomain !== config.appDomain || envLabel !== environment) {
        throw new AirdropError(
          'INVALID_REQUEST',
          'appDomain/environment does not match configuration',
        );
      }
      const message = buildSolanaLookupMessage({
        appDomain,
        environment: envLabel,
        poolId,
        solanaAddress,
        nonce,
        deadline,
      });
      if (
        !verifyEd25519Signature(
          message,
          decoded.bytes,
          Buffer.from(solanaSignature.slice(2), 'hex'),
        )
      ) {
        throw new AirdropError('INVALID_SIGNATURE', 'invalid Solana lookup signature');
      }
      await options?.onVerified?.({ solanaAddress });
      const base: SolanaBindingLookupResponse = {
        environment,
        poolId: config.poolId.toString(),
        solanaAddress,
        bound: false,
        binding: null,
        voucher: null,
      };
      const snapshot = await findActiveSnapshot(pool, environment, config.campaignId);
      if (snapshot === null) return base;
      const binding = await findBinding(pool, environment, config.poolId, decoded.bytes);
      if (binding !== null) {
        const claimChainId =
          voucherChain?.tracked === true && voucherChain.voucherPool !== undefined
            ? voucherChain.voucherPool.claimChainId
            : undefined;
        if (claimChainId !== undefined) {
          base.bound = true;
          base.binding = {
            evmAddress: binding.evmAddress,
            claimChainId,
            boundAt: binding.createdAt,
          };
          const voucherId = voucherIdFor(config.poolId, decoded.hex);
          const record = await findVoucherRecord(pool, environment, config.poolId, voucherId);
          base.voucher = {
            voucherId,
            claimChainId,
            status: record === null ? 'unclaimed' : 'claimed',
            txHash: record === null ? null : record.txHash,
          };
        }
      }
      return base;
    },
    async authorizeMerkle(bodyInput, options): Promise<MerkleAuthorizationResponse> {
      const body = requireRecordBody(bodyInput);
      const addresses = await assertSigningReady();
      const campaignId = readBigIntRef(body, 'campaignId');
      if (campaignId !== config.campaignId) {
        throw new AirdropError('INVALID_REQUEST', 'campaignId does not match configuration');
      }
      const account = readAddress(body, 'account');
      const targetChainId = readInteger(body, 'targetChainId');
      const appDomain = readString(body, 'appDomain');
      const envLabel = readString(body, 'environment');
      const nonce = readBytes32(body, 'nonce');
      const now = nowSeconds();
      const deadline = parseDeadline(body, now);
      const signature = readSignature65(body, 'signature');
      if (appDomain !== config.appDomain || envLabel !== environment) {
        throw new AirdropError(
          'INVALID_REQUEST',
          'appDomain/environment does not match configuration',
        );
      }
      if (
        !(await verifyClaimChainIntent(
          {
            appDomain,
            environment: envLabel,
            campaignId,
            account,
            targetChainId,
            nonce,
            deadline,
          },
          signature,
        ))
      ) {
        throw new AirdropError('INVALID_SIGNATURE', 'invalid ClaimChainIntent signature');
      }
      await options?.onVerified?.({ evmAddress: account });
      const chain = chainById.get(targetChainId);
      if (chain === undefined || !chain.enabled) {
        throw new AirdropError('CHAIN_NOT_SUPPORTED', 'target chain is not enabled', {
          targetChainId,
        });
      }
      const hash = requestHash({
        campaignId: campaignId.toString(),
        account,
        targetChainId,
        appDomain,
        environment: envLabel,
        nonce,
        deadline,
        signature,
      });
      const snapshot = await findActiveSnapshot(pool, environment, config.campaignId);
      if (snapshot === null) {
        throw new AirdropError('SNAPSHOT_NOT_ACTIVE', 'snapshot is not active');
      }
      if (snapshot.campaignId !== campaignId) {
        throw new AirdropError('INVALID_REQUEST', 'campaignId does not match active snapshot');
      }
      const existingIntent = await findIntent(
        pool,
        environment,
        'merkle_authorize',
        account,
        nonce,
      );
      if (existingIntent !== null) {
        if (existingIntent.requestHash !== hash) {
          throw new AirdropError('INTENT_REPLAY', 'nonce reused with a different request');
        }
        if (existingIntent.responseJson !== null && existingIntent.responseJson !== undefined) {
          return existingIntent.responseJson as MerkleAuthorizationResponse;
        }
      }
      const allocation = await findEligibleAllocation(pool, environment, campaignId, account);
      if (allocation === null) {
        throw new AirdropError('ELIGIBILITY_NOT_FOUND', 'account has no claimable allocation');
      }
      const record = await findAirdropRecord(pool, environment, campaignId, account);
      if (record !== null) throw new AirdropError('ALREADY_CLAIMED', 'account already claimed');
      const existingLock = await findLock(pool, environment, campaignId, account);
      if (existingLock !== null && existingLock.targetChainId !== targetChainId) {
        throw new AirdropError('CHAIN_LOCK_CONFLICT', 'target chain is locked to another chain', {
          lockedChainId: existingLock.targetChainId,
        });
      }
      const { campaign, paused } = await readChainCampaign(chain);
      const configIssues = await checkCampaignConfig(
        chain,
        campaign,
        snapshot,
        addresses.evmAddress,
      );
      if (configIssues.length > 0) {
        throw new AirdropError('CONFIG_MISMATCH', configIssues[0]!.message, {
          chainId: chain.chainId,
        });
      }
      if (paused) throw new AirdropError('CAMPAIGN_PAUSED', 'campaign is paused');
      if (campaign.startTime !== 0 && now < campaign.startTime) {
        throw new AirdropError('CAMPAIGN_NOT_ACTIVE', 'campaign has not started');
      }
      if (campaign.endTime !== 0 && now > campaign.endTime) {
        throw new AirdropError('CAMPAIGN_NOT_ACTIVE', 'campaign has ended');
      }
      if (campaign.minted + allocation.amountWei > campaign.cap) {
        throw new AirdropError('CAMPAIGN_NOT_ACTIVE', 'campaign cap exhausted', {
          reason: 'CAP_EXCEEDED',
        });
      }
      await Promise.all(
        trackedChains.map(async (tracked) => {
          const reader = readers.get(tracked.chainId);
          if (reader === undefined) {
            throw new AirdropError('RPC_UNAVAILABLE', 'missing tracked chain reader', {
              chainId: tracked.chainId,
            });
          }
          let claimedAmount: bigint;
          try {
            claimedAmount = await reader.readClaimed(campaignId, account);
          } catch {
            throw new AirdropError('RPC_UNAVAILABLE', 'failed to read claimed state', {
              chainId: tracked.chainId,
            });
          }
          if (claimedAmount > 0n) {
            throw new AirdropError(
              'ALREADY_CLAIMED',
              'account already claimed on a tracked chain',
              {
                chainId: tracked.chainId,
              },
            );
          }
        }),
      );
      if (existingLock !== null) {
        const cachedIntent = await findLatestAuthorizationIntent(pool, {
          environment,
          action: 'merkle_authorize',
          actor: account,
          snapshotId: snapshot.id,
          chainId: targetChainId,
          voucherId: null,
          minDeadline: now + AUTH_REUSE_MARGIN_SECONDS,
        });
        if (cachedIntent !== null) {
          const reusable = await reusableMerkleAuthorization({
            responseJson: cachedIntent.responseJson,
            campaignId,
            chain,
            account,
            amountWei: allocation.amountWei,
            minDeadline: now + AUTH_REUSE_MARGIN_SECONDS,
            expectedSigner: addresses.evmAddress,
          });
          if (reusable !== null) {
            return {
              lock: {
                campaignId: campaignId.toString(),
                account,
                targetChainId,
                lockedAt: existingLock.lockedAt,
              },
              authorization: {
                mode: 'merkle_signer',
                chainId: chain.chainId,
                campaignId: campaignId.toString(),
                verifyingContract: chain.distributor,
                credit: chain.credit,
                account,
                amountUsd: allocation.amountUsd,
                amountWei: allocation.amountWei.toString(),
                merkleProof: allocation.proof,
                deadline: reusable.deadline,
                signature: reusable.signature,
              },
            };
          }
        }
      }
      let client: PoolClient | null = null;
      let prepared: MerklePrepared | null = null;
      let stored: MerkleAuthorizationResponse | null = null;
      try {
        client = await pool.connect();
        await beginClaimTx(client);
        const currentSnapshot = await findActiveSnapshot(client, environment, config.campaignId);
        if (currentSnapshot === null || currentSnapshot.id !== snapshot.id)
          throw new AirdropError('SNAPSHOT_NOT_ACTIVE', 'snapshot is not active');
        const currentIntent = await findIntent(
          client,
          environment,
          'merkle_authorize',
          account,
          nonce,
        );
        if (currentIntent !== null) {
          if (currentIntent.requestHash !== hash) {
            throw new AirdropError('INTENT_REPLAY', 'nonce reused with a different request');
          }
          if (currentIntent.responseJson !== null && currentIntent.responseJson !== undefined) {
            stored = currentIntent.responseJson as MerkleAuthorizationResponse;
          }
        }
        if (stored === null) {
          const currentAllocation = await findEligibleAllocation(
            client,
            environment,
            campaignId,
            account,
          );
          if (currentAllocation === null) {
            throw new AirdropError('ELIGIBILITY_NOT_FOUND', 'account has no claimable allocation');
          }
          const currentRecord = await findAirdropRecord(client, environment, campaignId, account);
          if (currentRecord !== null) {
            throw new AirdropError('ALREADY_CLAIMED', 'account already claimed');
          }
          const currentLock = await findLock(client, environment, campaignId, account);
          if (currentLock !== null && currentLock.targetChainId !== targetChainId) {
            throw new AirdropError(
              'CHAIN_LOCK_CONFLICT',
              'target chain is locked to another chain',
              {
                lockedChainId: currentLock.targetChainId,
              },
            );
          }
          if (currentLock === null) {
            const leased = await acquireChainLease(client, {
              environment,
              campaignId,
              account,
              targetChainId,
              nonce,
              deadline,
              nowSeconds: now,
            });
            if (!leased.ok) {
              throw new AirdropError(
                'CHAIN_LOCK_CONFLICT',
                'target chain is temporarily leased for another chain',
                {
                  lockedChainId: leased.existing.targetChainId,
                },
              );
            }
          }
          const intent = await insertIntent(client, {
            environment,
            action: 'merkle_authorize',
            actor: account,
            nonce,
            requestHash: hash,
            snapshotId: snapshot.id,
            manifestSha256: snapshot.manifestSha256,
            deadline,
            chainId: targetChainId,
            amountWei: currentAllocation.amountWei,
          });
          if (intent.requestHash !== hash) {
            throw new AirdropError('INTENT_REPLAY', 'nonce reused with a different request');
          }
          if (intent.responseJson !== null && intent.responseJson !== undefined) {
            stored = intent.responseJson as MerkleAuthorizationResponse;
          } else {
            prepared = {
              snapshot: currentSnapshot,
              allocation: currentAllocation,
              chain,
              existingLock: currentLock,
              deadline,
              nonce,
              account,
            };
          }
        }
        await client.query('COMMIT');
      } catch (error) {
        await client?.query('ROLLBACK').catch(() => {});
        throw mapInfraError(error);
      } finally {
        client?.release();
      }
      if (stored !== null) return stored;
      if (prepared === null) throw new Error('merkle authorization did not prepare');
      let signed: Hex;
      try {
        signed = await signAirdropRequest(evmSigner, {
          kind: 'merkle',
          appDomain,
          environment,
          campaignId: campaignId.toString(),
          account,
          targetChainId,
          nonce: prepared.nonce,
          deadline: prepared.deadline,
          userSignature: signature,
          chainId: prepared.chain.chainId,
          verifyingContract: prepared.chain.distributor,
          credit: prepared.chain.credit,
        });
      } catch (error) {
        if (prepared.existingLock === null && isDefinitiveSignerFailure(error)) {
          await releaseChainLease(pool, environment, campaignId, account, prepared.nonce).catch(
            () => {},
          );
        }
        throw new AirdropError('SIGNER_UNAVAILABLE', 'merkle signer failed');
      }
      try {
        const recorded = await recordSignedAuthorization<MerkleAuthorizationResponse>(
          pool,
          {
            environment,
            mode: 'merkle_signer',
            chainId: prepared.chain.chainId,
            account,
            voucherId: null,
            deadline: prepared.deadline,
            signature: signed,
            action: 'merkle_authorize',
            nonce: prepared.nonce,
            chainLock: {
              campaignId,
              targetChainId,
            },
          },
          (committedLock) => {
            if (committedLock === null) {
              throw new Error('chain lock was not committed with merkle authorization');
            }
            return {
              lock: {
                campaignId: campaignId.toString(),
                account,
                targetChainId,
                lockedAt: committedLock.lockedAt,
              },
              authorization: {
                mode: 'merkle_signer',
                chainId: prepared!.chain.chainId,
                campaignId: campaignId.toString(),
                verifyingContract: prepared!.chain.distributor,
                credit: prepared!.chain.credit,
                account,
                amountUsd: prepared!.allocation.amountUsd,
                amountWei: prepared!.allocation.amountWei.toString(),
                merkleProof: prepared!.allocation.proof,
                deadline: prepared!.deadline,
                signature: signed,
              },
            };
          },
        );
        return recorded.response;
      } catch (error) {
        throw mapInfraError(error);
      }
    },
    async reportMerkleClaim(bodyInput, options?: ClaimReportOptions) {
      const body = requireRecordBody(bodyInput);
      const campaignId = readBigIntRef(body, 'campaignId');
      if (campaignId !== config.campaignId) {
        throw new AirdropError('INVALID_REQUEST', 'campaignId does not match configuration');
      }
      const chainId = readInteger(body, 'chainId');
      const account = readAddress(body, 'account');
      const txHash = readBytes32(body, 'txHash');
      const chain = chainById.get(chainId);
      if (chain === undefined || !chain.tracked) {
        throw new AirdropError('CHAIN_NOT_SUPPORTED', 'chain is not tracked for this campaign');
      }
      const {
        snapshot,
        allocation,
        lock,
        claimRecord: existing,
      } = await findAccountClaimState(pool, environment, campaignId, account);
      if (snapshot === null)
        throw new AirdropError('SNAPSHOT_NOT_ACTIVE', 'snapshot is not active');
      if (allocation === null) {
        throw new AirdropError('ELIGIBILITY_NOT_FOUND', 'account has no claimable allocation');
      }
      if (lock === null || lock.targetChainId !== chainId) {
        throw new AirdropError('CHAIN_LOCK_CONFLICT', 'chain lock does not point to this chain');
      }
      if (existing !== null) {
        if (existing.txHash.toLowerCase() === txHash.toLowerCase()) {
          return {
            campaignId: campaignId.toString(),
            account,
            chainId: existing.chainId,
            status: 'claimed',
            txHash: existing.txHash,
            blockNumber: existing.blockNumber.toString(),
            amountWei: existing.amountWei.toString(),
          };
        }
        throw new AirdropError('ALREADY_CLAIMED', 'different txHash conflicts with recorded claim');
      }
      await options?.reserveReport?.();
      const reader = requireReader(chain.chainId);
      const [receiptResult, finalizedResult] = await Promise.allSettled([
        invokeSettled(() => reader.getReceipt(txHash)),
        invokeSettled(() => reader.getFinalizedBlock()),
      ]);
      if (receiptResult.status === 'rejected') {
        throw new AirdropError('RPC_UNAVAILABLE', 'failed to read transaction receipt');
      }
      const receipt = receiptResult.value;
      if (receipt === null)
        throw new AirdropError('TX_PENDING', 'transaction receipt is not available');
      if (receipt.transactionHash.toLowerCase() !== txHash.toLowerCase()) {
        throw new AirdropError(
          'TX_VERIFICATION_FAILED',
          'transaction receipt hash does not match the reported transaction',
        );
      }
      if (finalizedResult.status === 'rejected') {
        throw new AirdropError('RPC_UNAVAILABLE', 'failed to read finalized block');
      }
      const finalizedBlock = finalizedResult.value;
      if (receipt.blockNumber > finalizedBlock) {
        throw new AirdropError('TX_PENDING', 'transaction is not finalized yet');
      }
      if (reader.getBlockHash !== undefined) {
        if (receipt.blockHash === undefined) {
          throw new AirdropError(
            'TX_VERIFICATION_FAILED',
            'transaction receipt is missing its block hash',
          );
        }
        let canonicalBlockHash: Hex | null;
        try {
          canonicalBlockHash = await reader.getBlockHash(receipt.blockNumber);
        } catch {
          throw new AirdropError('RPC_UNAVAILABLE', 'failed to verify canonical block hash');
        }
        if (
          canonicalBlockHash === null ||
          canonicalBlockHash.toLowerCase() !== receipt.blockHash.toLowerCase()
        ) {
          throw new AirdropError(
            'TX_VERIFICATION_FAILED',
            'transaction receipt block hash does not match canonical finalized block',
          );
        }
      }
      if (receipt.status !== 'success') {
        throw new AirdropError('TX_VERIFICATION_FAILED', 'transaction reverted');
      }
      let matchedLogIndex: number | null = null;
      for (const chainLog of receipt.logs) {
        if (chainLog.address !== chain.distributor.toLowerCase()) continue;
        if (
          chainLog.topics.length !== 4 ||
          chainLog.topics[0]?.toLowerCase() !== MERKLE_CLAIMED_TOPIC
        )
          continue;
        if (BigInt(chainLog.topics[1]!) !== campaignId) continue;
        if (topicToAddress(chainLog.topics[2]!) !== chain.credit) continue;
        if (topicToAddress(chainLog.topics[3]!) !== account) continue;
        const [to, amount] = decodeAbiParameters(
          [{ type: 'address' }, { type: 'uint256' }],
          chainLog.data,
        );
        if (String(to).toLowerCase() !== account) continue;
        if (amount !== allocation.amountWei) continue;
        if (
          chainLog.transactionHash.toLowerCase() !== txHash.toLowerCase() ||
          chainLog.blockNumber !== receipt.blockNumber
        ) {
          throw new AirdropError(
            'TX_VERIFICATION_FAILED',
            'MerkleClaimed log does not belong to the reported transaction',
          );
        }
        if (
          receipt.blockHash !== undefined &&
          (chainLog.blockHash === undefined ||
            chainLog.blockHash.toLowerCase() !== receipt.blockHash.toLowerCase())
        ) {
          throw new AirdropError(
            'TX_VERIFICATION_FAILED',
            'MerkleClaimed log block hash does not match the transaction receipt',
          );
        }
        matchedLogIndex = chainLog.logIndex;
        break;
      }
      if (matchedLogIndex === null) {
        throw new AirdropError('TX_VERIFICATION_FAILED', 'MerkleClaimed event not verified');
      }
      let onChainClaimed: bigint;
      try {
        onChainClaimed = await reader.readClaimed(campaignId, account);
      } catch {
        throw new AirdropError('RPC_UNAVAILABLE', 'failed to read claimed state');
      }
      if (onChainClaimed !== allocation.amountWei) {
        throw new AirdropError(
          'TX_VERIFICATION_FAILED',
          'claimed readback does not match allocation',
        );
      }
      const result = await insertAirdropRecord(pool, {
        environment,
        campaignId,
        account,
        chainId,
        amountWei: allocation.amountWei,
        txHash,
        blockNumber: receipt.blockNumber,
        blockHash: receipt.blockHash ?? null,
        logIndex: matchedLogIndex,
      });
      if (!result.created && result.record.txHash.toLowerCase() !== txHash.toLowerCase()) {
        throw new AirdropError('ALREADY_CLAIMED', 'different txHash conflicts with recorded claim');
      }
      if (reader.getBlockHash !== undefined && receipt.blockHash !== undefined) {
        let recheckedBlockHash: Hex | null;
        try {
          recheckedBlockHash = await reader.getBlockHash(receipt.blockNumber);
        } catch {
          throw new AirdropError('RPC_UNAVAILABLE', 'failed to recheck canonical block hash');
        }
        if (recheckedBlockHash === null) {
          throw new AirdropError('RPC_UNAVAILABLE', 'canonical block hash is unavailable');
        }
        if (recheckedBlockHash.toLowerCase() !== receipt.blockHash.toLowerCase()) {
          await orphanStaleRecordAnchors(pool, environment, chain.chainId, {
            claims: [
              {
                campaignId,
                account,
                txHash: result.record.txHash,
                blockNumber: result.record.blockNumber,
                blockHash: result.record.blockHash ?? receipt.blockHash,
              },
            ],
            vouchers: [],
          });
          throw new AirdropError(
            'TX_PENDING',
            'transaction block was reorged before recording completed',
          );
        }
      }
      return {
        campaignId: campaignId.toString(),
        account,
        chainId,
        status: 'claimed',
        txHash: result.record.txHash,
        blockNumber: result.record.blockNumber.toString(),
        amountWei: result.record.amountWei.toString(),
      };
    },
    async bindSolana(bodyInput, options): Promise<SolanaBindingResponse> {
      const body = requireRecordBody(bodyInput);
      await assertSigningReady();
      const poolId = readBigIntRef(body, 'poolId');
      if (poolId !== config.poolId) {
        throw new AirdropError('INVALID_REQUEST', 'poolId does not match configuration');
      }
      const solanaAddress = readString(body, 'solanaAddress');
      let decoded;
      try {
        decoded = decodeSolanaAddress(solanaAddress);
      } catch {
        throw new AirdropError('INVALID_REQUEST', 'invalid Solana address');
      }
      const evmAddress = readAddress(body, 'evmAddress');
      const targetChainId = readInteger(body, 'targetChainId');
      const appDomain = readString(body, 'appDomain');
      const envLabel = readString(body, 'environment');
      const nonce = readBytes32(body, 'nonce');
      const now = nowSeconds();
      const deadline = parseDeadline(body, now);
      const evmSignature = readSignature65(body, 'evmSignature');
      const solanaSignatureRaw = readString(body, 'solanaSignature');
      if (!isValidSolanaSignature(solanaSignatureRaw)) {
        throw new AirdropError('INVALID_REQUEST', 'solanaSignature must be a 64-byte signature');
      }
      const solanaSignature = solanaSignatureRaw.toLowerCase() as Hex;
      if (appDomain !== config.appDomain || envLabel !== environment) {
        throw new AirdropError(
          'INVALID_REQUEST',
          'appDomain/environment does not match configuration',
        );
      }
      if (
        voucherChain === undefined ||
        !voucherChain.tracked ||
        voucherChain.voucherPool === undefined
      ) {
        throw new AirdropError('CHAIN_NOT_SUPPORTED', 'voucher claim chain is not configured');
      }
      if (targetChainId !== voucherChain.voucherPool.claimChainId) {
        throw new AirdropError(
          'CHAIN_NOT_SUPPORTED',
          'targetChainId must be the voucher claim chain',
        );
      }
      if (
        !(await verifyBindingProof(
          {
            appDomain,
            environment: envLabel,
            poolId,
            solanaAddress,
            evmAddress,
            targetChainId,
            nonce,
            deadline,
            evmSignature,
            solanaSignature,
          },
          decoded.bytes,
        ))
      ) {
        throw new AirdropError('INVALID_SIGNATURE', 'invalid binding signatures');
      }
      await options?.onVerified?.({ evmAddress, solanaAddress });
      const hash = requestHash({
        poolId: poolId.toString(),
        solanaAddress,
        evmAddress,
        targetChainId,
        appDomain,
        environment: envLabel,
        nonce,
        deadline,
        evmSignature,
        solanaSignature,
      });
      const snapshot = await findActiveSnapshot(pool, environment, config.campaignId);
      if (snapshot === null) {
        throw new AirdropError('SNAPSHOT_NOT_ACTIVE', 'snapshot is not active');
      }
      if (snapshot.solanaPoolId !== poolId) {
        throw new AirdropError('INVALID_REQUEST', 'poolId does not match active snapshot');
      }
      const existingIntent = await findIntent(pool, environment, 'solana_bind', evmAddress, nonce);
      if (existingIntent !== null) {
        if (existingIntent.requestHash !== hash) {
          throw new AirdropError('INTENT_REPLAY', 'nonce reused with a different request');
        }
        if (existingIntent.responseJson !== null && existingIntent.responseJson !== undefined) {
          return existingIntent.responseJson as SolanaBindingResponse;
        }
      }
      const allocation = await findSolanaAllocation(pool, environment, poolId, decoded.bytes);
      if (allocation === null) {
        throw new AirdropError('ELIGIBILITY_NOT_FOUND', 'Solana address is not eligible');
      }
      const { voucherPool, paused } = await readChainVoucherPool(voucherChain);
      if (paused) throw new AirdropError('VOUCHER_POOL_PAUSED', 'voucher pool is paused');
      if (voucherChain.startTime !== 0 && now < voucherPool.startTime) {
        throw new AirdropError('CAMPAIGN_NOT_ACTIVE', 'voucher pool has not started');
      }
      if (voucherChain.endTime !== 0 && now > voucherPool.endTime) {
        throw new AirdropError('CAMPAIGN_NOT_ACTIVE', 'voucher pool has ended');
      }
      if (voucherPool.credit !== voucherChain.credit) {
        throw new AirdropError('CONFIG_MISMATCH', 'voucher pool credit mismatch');
      }
      const addresses = await signerAddresses();
      if (voucherPool.signer !== addresses.voucherAddress) {
        throw new AirdropError('CONFIG_MISMATCH', 'voucher pool signer mismatch');
      }
      let client: PoolClient | null = null;
      let response: SolanaBindingResponse | null = null;
      try {
        client = await pool.connect();
        await beginClaimTx(client);
        const currentSnapshot = await findActiveSnapshot(client, environment, config.campaignId);
        if (currentSnapshot === null || currentSnapshot.id !== snapshot.id)
          throw new AirdropError('SNAPSHOT_NOT_ACTIVE', 'snapshot is not active');
        const currentIntent = await findIntent(
          client,
          environment,
          'solana_bind',
          evmAddress,
          nonce,
        );
        if (currentIntent !== null) {
          if (currentIntent.requestHash !== hash) {
            throw new AirdropError('INTENT_REPLAY', 'nonce reused with a different request');
          }
          if (currentIntent.responseJson !== null && currentIntent.responseJson !== undefined) {
            response = currentIntent.responseJson as SolanaBindingResponse;
          }
        }
        if (response === null) {
          const currentAllocation = await findSolanaAllocation(
            client,
            environment,
            poolId,
            decoded.bytes,
          );
          if (currentAllocation === null) {
            throw new AirdropError('ELIGIBILITY_NOT_FOUND', 'Solana address is not eligible');
          }
          const existingBinding = await findBinding(client, environment, poolId, decoded.bytes);
          let binding;
          if (existingBinding !== null) {
            if (existingBinding.evmAddress !== evmAddress) {
              throw new AirdropError(
                'SOLANA_BINDING_CONFLICT',
                'Solana address is bound to another EVM address',
              );
            }
            if (
              !(await verifyStoredBinding(
                existingBinding,
                currentAllocation,
                appDomain,
                targetChainId,
                evmAddress,
              ))
            ) {
              throw new AirdropError('CONFIG_MISMATCH', 'existing Solana binding proof is invalid');
            }
            binding = existingBinding;
          } else {
            binding = await insertBinding(client, {
              environment,
              poolId,
              solanaPubkey: decoded.bytes,
              evmAddress,
              base58Address: solanaAddress,
              appDomain,
              targetChainId,
              nonce,
              deadline,
              evmSignature,
              solanaSignature,
            });
            if (binding.evmAddress !== evmAddress) {
              throw new AirdropError(
                'SOLANA_BINDING_CONFLICT',
                'Solana address is bound to another EVM address',
              );
            }
          }
          const voucherId = voucherIdFor(poolId, decoded.hex);
          response = {
            binding: {
              poolId: poolId.toString(),
              solanaAddress,
              evmAddress,
              claimChainId: targetChainId,
              voucherId,
              amountUsd: currentAllocation.amountUsd,
              amountWei: currentAllocation.amountWei.toString(),
              boundAt: binding.createdAt,
            },
          };
          const intent = await insertIntent(client, {
            environment,
            action: 'solana_bind',
            actor: evmAddress,
            nonce,
            requestHash: hash,
            snapshotId: currentSnapshot.id,
            manifestSha256: currentSnapshot.manifestSha256,
            deadline,
            chainId: targetChainId,
            responseJson: response,
          });
          if (intent.requestHash !== hash) {
            throw new AirdropError('INTENT_REPLAY', 'nonce reused with a different request');
          }
          if (intent.responseJson === null || intent.responseJson === undefined) {
            await storeIntentResponse(
              client,
              { environment, action: 'solana_bind', actor: evmAddress, nonce },
              response,
            );
          }
        }
        await client.query('COMMIT');
      } catch (error) {
        await client?.query('ROLLBACK').catch(() => {});
        throw mapInfraError(error);
      } finally {
        client?.release();
      }
      if (response === null) throw new Error('solana binding did not prepare');
      return response;
    },
    async authorizeVoucher(bodyInput, options): Promise<VoucherAuthorizationResponse> {
      const body = requireRecordBody(bodyInput);
      const addresses = await assertSigningReady();
      const poolId = readBigIntRef(body, 'poolId');
      const voucherId = readBytes32(body, 'voucherId');
      const account = readAddress(body, 'account');
      const targetChainId = readInteger(body, 'targetChainId');
      const appDomain = readString(body, 'appDomain');
      const envLabel = readString(body, 'environment');
      const nonce = readBytes32(body, 'nonce');
      const now = nowSeconds();
      const deadline = parseDeadline(body, now);
      const signature = readSignature65(body, 'signature');
      if (appDomain !== config.appDomain || envLabel !== environment) {
        throw new AirdropError(
          'INVALID_REQUEST',
          'appDomain/environment does not match configuration',
        );
      }
      if (poolId !== config.poolId) {
        throw new AirdropError('INVALID_REQUEST', 'poolId does not match configuration');
      }
      if (
        voucherChain === undefined ||
        !voucherChain.enabled ||
        voucherChain.voucherPool === undefined
      ) {
        throw new AirdropError('CHAIN_NOT_SUPPORTED', 'voucher claim chain is not configured');
      }
      if (targetChainId !== voucherChain.voucherPool.claimChainId) {
        throw new AirdropError(
          'CHAIN_NOT_SUPPORTED',
          'targetChainId must be the voucher claim chain',
        );
      }
      if (
        !(await verifyVoucherAuthorizationIntent(
          {
            appDomain,
            environment: envLabel,
            poolId,
            voucherId,
            account,
            targetChainId,
            nonce,
            deadline,
          },
          signature,
        ))
      ) {
        throw new AirdropError('INVALID_SIGNATURE', 'invalid VoucherAuthorizationIntent signature');
      }
      await options?.onVerified?.({ evmAddress: account });
      const hash = requestHash({
        poolId: poolId.toString(),
        voucherId,
        account,
        targetChainId,
        appDomain,
        environment: envLabel,
        nonce,
        deadline,
        signature,
      });
      const snapshot = await findActiveSnapshot(pool, environment, config.campaignId);
      if (snapshot === null) {
        throw new AirdropError('SNAPSHOT_NOT_ACTIVE', 'snapshot is not active');
      }
      if (snapshot.solanaPoolId !== poolId) {
        throw new AirdropError('INVALID_REQUEST', 'poolId does not match active snapshot');
      }
      const existingIntent = await findIntent(
        pool,
        environment,
        'voucher_authorize',
        account,
        nonce,
      );
      if (existingIntent !== null) {
        if (existingIntent.requestHash !== hash) {
          throw new AirdropError('INTENT_REPLAY', 'nonce reused with a different request');
        }
        if (existingIntent.responseJson !== null && existingIntent.responseJson !== undefined) {
          return existingIntent.responseJson as VoucherAuthorizationResponse;
        }
      }
      const allocation = await findSolanaAllocationByVoucherId(
        pool,
        environment,
        poolId,
        voucherId,
      );
      if (allocation === null) {
        throw new AirdropError('VOUCHER_NOT_FOUND', 'voucherId does not match any allocation');
      }
      const binding = await findBinding(
        pool,
        environment,
        poolId,
        Buffer.from(allocation.solanaPubkeyHex.slice(2), 'hex'),
      );
      if (binding === null || binding.evmAddress !== account) {
        throw new AirdropError(
          'SOLANA_BINDING_CONFLICT',
          'voucher is not claimable by this account',
        );
      }
      if (!(await verifyStoredBinding(binding, allocation, appDomain, targetChainId, account))) {
        throw new AirdropError('CONFIG_MISMATCH', 'stored Solana binding proof is invalid');
      }
      const existingVoucher = await findVoucherRecord(pool, environment, poolId, voucherId);
      if (existingVoucher !== null) {
        throw new AirdropError('VOUCHER_ALREADY_USED', 'voucher is already claimed', {
          alreadyRecorded: true,
        });
      }
      const { voucherPool, paused } = await readChainVoucherPool(voucherChain);
      if (voucherPool.credit !== voucherChain.credit) {
        throw new AirdropError('CONFIG_MISMATCH', 'voucher pool credit mismatch');
      }
      if (voucherPool.signer !== addresses.voucherAddress) {
        throw new AirdropError('CONFIG_MISMATCH', 'voucher pool signer mismatch');
      }
      if (voucherPool.cap !== snapshot.solanaTotalWei) {
        throw new AirdropError('CONFIG_MISMATCH', 'voucher pool cap mismatch with snapshot');
      }
      if (paused) throw new AirdropError('VOUCHER_POOL_PAUSED', 'voucher pool is paused');
      if (voucherChain.startTime !== 0 && now < voucherPool.startTime) {
        throw new AirdropError('CAMPAIGN_NOT_ACTIVE', 'voucher pool has not started');
      }
      if (voucherChain.endTime !== 0 && now > voucherPool.endTime) {
        throw new AirdropError('CAMPAIGN_NOT_ACTIVE', 'voucher pool has ended');
      }
      if (allocation.amountWei > voucherPool.maxClaimAmount) {
        throw new AirdropError('CHAIN_NOT_SUPPORTED', 'voucher amount exceeds maxClaimAmount');
      }
      if (voucherPool.minted + allocation.amountWei > voucherPool.cap) {
        throw new AirdropError('CAMPAIGN_NOT_ACTIVE', 'voucher pool cap exhausted', {
          reason: 'CAP_EXCEEDED',
        });
      }
      const reader = requireReader(voucherChain.chainId);
      let used: boolean;
      try {
        used = await reader.readUsedVoucher(poolId, voucherId);
      } catch {
        throw new AirdropError('RPC_UNAVAILABLE', 'failed to read usedVoucher state');
      }
      if (used)
        throw new AirdropError('VOUCHER_ALREADY_USED', 'voucher is already used on chain', {
          usedOnChain: true,
        });
      const cachedIntent = await findLatestAuthorizationIntent(pool, {
        environment,
        action: 'voucher_authorize',
        actor: account,
        snapshotId: snapshot.id,
        chainId: targetChainId,
        voucherId,
        minDeadline: now + AUTH_REUSE_MARGIN_SECONDS,
      });
      if (cachedIntent !== null) {
        const reusable = await reusableVoucherAuthorization({
          responseJson: cachedIntent.responseJson,
          chain: voucherChain,
          poolId,
          voucherId,
          account,
          amountWei: allocation.amountWei,
          minDeadline: now + AUTH_REUSE_MARGIN_SECONDS,
          expectedSigner: addresses.voucherAddress,
        });
        if (reusable !== null) {
          return {
            authorization: {
              mode: 'voucher',
              chainId: voucherChain.chainId,
              poolId: poolId.toString(),
              voucherId,
              verifyingContract: voucherChain.distributor,
              credit: voucherChain.credit,
              account,
              amountUsd: allocation.amountUsd,
              amountWei: allocation.amountWei.toString(),
              deadline: reusable.deadline,
              signature: reusable.signature,
            },
          };
        }
      }
      let client: PoolClient | null = null;
      let prepared: {
        allocation: SolanaAllocationRecord;
        nonce: Hex;
        deadline: number;
      } | null = null;
      let stored: VoucherAuthorizationResponse | null = null;
      try {
        client = await pool.connect();
        await beginClaimTx(client);
        const currentSnapshot = await findActiveSnapshot(client, environment, config.campaignId);
        if (currentSnapshot === null || currentSnapshot.id !== snapshot.id)
          throw new AirdropError('SNAPSHOT_NOT_ACTIVE', 'snapshot is not active');
        const currentIntent = await findIntent(
          client,
          environment,
          'voucher_authorize',
          account,
          nonce,
        );
        if (currentIntent !== null) {
          if (currentIntent.requestHash !== hash) {
            throw new AirdropError('INTENT_REPLAY', 'nonce reused with a different request');
          }
          if (currentIntent.responseJson !== null && currentIntent.responseJson !== undefined) {
            stored = currentIntent.responseJson as VoucherAuthorizationResponse;
          }
        }
        if (stored === null) {
          const currentAllocation = await findSolanaAllocationByVoucherId(
            client,
            environment,
            poolId,
            voucherId,
          );
          if (currentAllocation === null) {
            throw new AirdropError('VOUCHER_NOT_FOUND', 'voucherId does not match any allocation');
          }
          const currentBinding = await findBinding(
            client,
            environment,
            poolId,
            Buffer.from(currentAllocation.solanaPubkeyHex.slice(2), 'hex'),
          );
          if (currentBinding === null || currentBinding.evmAddress !== account) {
            throw new AirdropError(
              'SOLANA_BINDING_CONFLICT',
              'voucher is not claimable by this account',
            );
          }
          if (
            !(await verifyStoredBinding(
              currentBinding,
              currentAllocation,
              appDomain,
              targetChainId,
              account,
            ))
          ) {
            throw new AirdropError('CONFIG_MISMATCH', 'stored Solana binding proof is invalid');
          }
          const currentVoucher = await findVoucherRecord(client, environment, poolId, voucherId);
          if (currentVoucher !== null) {
            throw new AirdropError('VOUCHER_ALREADY_USED', 'voucher is already claimed', {
              alreadyRecorded: true,
            });
          }
          const intent = await insertIntent(client, {
            environment,
            action: 'voucher_authorize',
            actor: account,
            nonce,
            requestHash: hash,
            snapshotId: currentSnapshot.id,
            manifestSha256: currentSnapshot.manifestSha256,
            deadline,
            chainId: targetChainId,
            voucherId,
            amountWei: currentAllocation.amountWei,
          });
          if (intent.requestHash !== hash) {
            throw new AirdropError('INTENT_REPLAY', 'nonce reused with a different request');
          }
          if (intent.responseJson !== null && intent.responseJson !== undefined) {
            stored = intent.responseJson as VoucherAuthorizationResponse;
          } else {
            prepared = { allocation: currentAllocation, nonce, deadline };
          }
        }
        await client.query('COMMIT');
      } catch (error) {
        await client?.query('ROLLBACK').catch(() => {});
        throw mapInfraError(error);
      } finally {
        client?.release();
      }
      if (stored !== null) return stored;
      if (prepared === null) throw new Error('voucher authorization did not prepare');
      let signed: Hex;
      try {
        signed = await signAirdropRequest(voucherSigner, {
          kind: 'voucher',
          appDomain,
          environment,
          poolId: poolId.toString(),
          voucherId,
          amount: prepared.allocation.amountWei.toString(),
          account,
          targetChainId,
          nonce: prepared.nonce,
          deadline: prepared.deadline,
          userSignature: signature,
          chainId: voucherChain.chainId,
          verifyingContract: voucherChain.distributor,
          credit: voucherChain.credit,
        });
      } catch {
        throw new AirdropError('SIGNER_UNAVAILABLE', 'voucher signer failed');
      }
      const response: VoucherAuthorizationResponse = {
        authorization: {
          mode: 'voucher',
          chainId: voucherChain.chainId,
          poolId: poolId.toString(),
          voucherId,
          verifyingContract: voucherChain.distributor,
          credit: voucherChain.credit,
          account,
          amountUsd: prepared.allocation.amountUsd,
          amountWei: prepared.allocation.amountWei.toString(),
          deadline: prepared.deadline,
          signature: signed,
        },
      };
      try {
        await recordSignedAuthorization(
          pool,
          {
            environment,
            mode: 'voucher',
            chainId: voucherChain.chainId,
            account,
            voucherId,
            deadline: prepared.deadline,
            signature: signed,
            action: 'voucher_authorize',
            nonce: prepared.nonce,
          },
          response,
        );
      } catch (error) {
        throw mapInfraError(error);
      }
      return response;
    },
    async reportVoucherClaim(bodyInput, options?: ClaimReportOptions) {
      const body = requireRecordBody(bodyInput);
      const poolId = readBigIntRef(body, 'poolId');
      const voucherId = readBytes32(body, 'voucherId');
      const account = readAddress(body, 'account');
      const chainId = readInteger(body, 'chainId');
      const txHash = readBytes32(body, 'txHash');
      if (poolId !== config.poolId) {
        throw new AirdropError('INVALID_REQUEST', 'poolId does not match configuration');
      }
      if (
        voucherChain === undefined ||
        !voucherChain.tracked ||
        voucherChain.voucherPool === undefined
      ) {
        throw new AirdropError('CHAIN_NOT_SUPPORTED', 'voucher claim chain is not configured');
      }
      if (chainId !== voucherChain.voucherPool.claimChainId) {
        throw new AirdropError('CHAIN_NOT_SUPPORTED', 'chainId must be the voucher claim chain');
      }
      const snapshot = await findActiveSnapshot(pool, environment, config.campaignId);
      if (snapshot === null)
        throw new AirdropError('SNAPSHOT_NOT_ACTIVE', 'snapshot is not active');
      const allocation = await findSolanaAllocationByVoucherId(
        pool,
        environment,
        poolId,
        voucherId,
      );
      if (allocation === null) throw new AirdropError('VOUCHER_NOT_FOUND', 'voucher not found');
      const existing = await findVoucherRecord(pool, environment, poolId, voucherId);
      if (existing !== null) {
        if (
          existing.evmAddress === account &&
          existing.txHash.toLowerCase() === txHash.toLowerCase()
        ) {
          return {
            poolId: poolId.toString(),
            voucherId,
            account: existing.evmAddress,
            chainId,
            status: 'claimed',
            txHash: existing.txHash,
            blockNumber: existing.blockNumber.toString(),
            amountWei: existing.amountWei.toString(),
          };
        }
        throw new AirdropError(
          'VOUCHER_ALREADY_USED',
          'different txHash conflicts with voucher record',
        );
      }
      await options?.reserveReport?.();
      const reader = requireReader(voucherChain.chainId);
      let receipt: TxReceipt | null;
      try {
        receipt = await reader.getReceipt(txHash);
      } catch {
        throw new AirdropError('RPC_UNAVAILABLE', 'failed to read transaction receipt');
      }
      if (receipt === null)
        throw new AirdropError('TX_PENDING', 'transaction receipt is not available');
      if (receipt.transactionHash.toLowerCase() !== txHash.toLowerCase()) {
        throw new AirdropError(
          'TX_VERIFICATION_FAILED',
          'transaction receipt hash does not match the reported transaction',
        );
      }
      let finalizedBlock: bigint;
      try {
        finalizedBlock = await reader.getFinalizedBlock();
      } catch {
        throw new AirdropError('RPC_UNAVAILABLE', 'failed to read finalized block');
      }
      if (receipt.blockNumber > finalizedBlock) {
        throw new AirdropError('TX_PENDING', 'transaction is not finalized yet');
      }
      if (reader.getBlockHash !== undefined) {
        if (receipt.blockHash === undefined) {
          throw new AirdropError(
            'TX_VERIFICATION_FAILED',
            'transaction receipt is missing its block hash',
          );
        }
        let canonicalBlockHash: Hex | null;
        try {
          canonicalBlockHash = await reader.getBlockHash(receipt.blockNumber);
        } catch {
          throw new AirdropError('RPC_UNAVAILABLE', 'failed to verify canonical block hash');
        }
        if (
          canonicalBlockHash === null ||
          canonicalBlockHash.toLowerCase() !== receipt.blockHash.toLowerCase()
        ) {
          throw new AirdropError(
            'TX_VERIFICATION_FAILED',
            'transaction receipt block hash does not match canonical finalized block',
          );
        }
      }
      if (receipt.status !== 'success') {
        throw new AirdropError('TX_VERIFICATION_FAILED', 'transaction reverted');
      }
      let matchedLogIndex: number | null = null;
      for (const chainLog of receipt.logs) {
        if (chainLog.address !== voucherChain.distributor.toLowerCase()) continue;
        if (
          chainLog.topics.length !== 4 ||
          chainLog.topics[0]?.toLowerCase() !== VOUCHER_CLAIMED_TOPIC
        )
          continue;
        if (BigInt(chainLog.topics[1]!) !== poolId) continue;
        if (chainLog.topics[2]?.toLowerCase() !== voucherId) continue;
        if (topicToAddress(chainLog.topics[3]!) !== voucherChain.credit) continue;
        const [logAccount, to, amount] = decodeAbiParameters(
          [{ type: 'address' }, { type: 'address' }, { type: 'uint256' }],
          chainLog.data,
        );
        if (String(logAccount).toLowerCase() !== account) continue;
        if (String(to).toLowerCase() !== account) continue;
        if (amount !== allocation.amountWei) continue;
        if (
          chainLog.transactionHash.toLowerCase() !== txHash.toLowerCase() ||
          chainLog.blockNumber !== receipt.blockNumber
        ) {
          throw new AirdropError(
            'TX_VERIFICATION_FAILED',
            'VoucherClaimed log does not belong to the reported transaction',
          );
        }
        if (
          receipt.blockHash !== undefined &&
          (chainLog.blockHash === undefined ||
            chainLog.blockHash.toLowerCase() !== receipt.blockHash.toLowerCase())
        ) {
          throw new AirdropError(
            'TX_VERIFICATION_FAILED',
            'VoucherClaimed log block hash does not match the transaction receipt',
          );
        }
        matchedLogIndex = chainLog.logIndex;
        break;
      }
      if (matchedLogIndex === null) {
        throw new AirdropError('TX_VERIFICATION_FAILED', 'VoucherClaimed event not verified');
      }
      let used: boolean;
      try {
        used = await reader.readUsedVoucher(poolId, voucherId);
      } catch {
        throw new AirdropError('RPC_UNAVAILABLE', 'failed to read usedVoucher state');
      }
      if (!used) throw new AirdropError('TX_VERIFICATION_FAILED', 'usedVoucher readback is false');
      const result = await insertVoucherRecord(pool, {
        environment,
        poolId,
        voucherId,
        evmAddress: account,
        solanaPubkey: allocation.solanaPubkey,
        amountWei: allocation.amountWei,
        txHash,
        blockNumber: receipt.blockNumber,
        blockHash: receipt.blockHash ?? null,
        logIndex: matchedLogIndex,
      });
      if (!result.created && result.record.txHash.toLowerCase() !== txHash.toLowerCase()) {
        throw new AirdropError(
          'VOUCHER_ALREADY_USED',
          'different txHash conflicts with voucher record',
        );
      }
      if (reader.getBlockHash !== undefined && receipt.blockHash !== undefined) {
        let recheckedBlockHash: Hex | null;
        try {
          recheckedBlockHash = await reader.getBlockHash(receipt.blockNumber);
        } catch {
          throw new AirdropError('RPC_UNAVAILABLE', 'failed to recheck canonical block hash');
        }
        if (recheckedBlockHash === null) {
          throw new AirdropError('RPC_UNAVAILABLE', 'canonical block hash is unavailable');
        }
        if (recheckedBlockHash.toLowerCase() !== receipt.blockHash.toLowerCase()) {
          await orphanStaleRecordAnchors(pool, environment, voucherChain.chainId, {
            claims: [],
            vouchers: [
              {
                poolId,
                voucherId,
                txHash: result.record.txHash,
                blockNumber: result.record.blockNumber,
                blockHash: result.record.blockHash ?? receipt.blockHash,
              },
            ],
          });
          throw new AirdropError(
            'TX_PENDING',
            'voucher transaction block was reorged before recording completed',
          );
        }
      }
      return {
        poolId: poolId.toString(),
        voucherId,
        account,
        chainId,
        status: 'claimed',
        txHash: result.record.txHash,
        blockNumber: result.record.blockNumber.toString(),
        amountWei: result.record.amountWei.toString(),
      };
    },
    async reconcile() {
      const snapshot = await findActiveSnapshot(pool, environment, config.campaignId);
      if (snapshot === null) return { chains: [] };
      const chainsResult: Array<{
        chainId: number;
        fromBlock: string;
        toBlock: string;
        merkleEvents: number;
        voucherEvents: number;
      }> = [];
      let rpcFailure: StartupIssue | null = null;
      const callRpc = async <T>(chainId: number, fn: () => Promise<T>): Promise<T> => {
        try {
          return await fn();
        } catch (error) {
          if (error instanceof AirdropError) throw error;
          throw new AirdropError('RPC_UNAVAILABLE', 'reconcile RPC read failed', { chainId });
        }
      };
      const readChunkLogs = async (
        chain: AirdropChainConfig,
        reader: ChainReader,
        fromBlock: bigint,
        finalized: bigint,
        voucherPoolId: bigint | undefined,
        initialSpan: bigint,
      ): Promise<{
        merkleLogs: ChainLog[];
        voucherLogs: ChainLog[];
        chunkEnd: bigint;
        span: bigint;
      }> => {
        let span = initialSpan < MIN_LOG_BLOCK_RANGE ? MIN_LOG_BLOCK_RANGE : initialSpan;
        let chunkEnd = fromBlock + span - 1n > finalized ? finalized : fromBlock + span - 1n;
        for (;;) {
          try {
            const merkleLogs = await reader.getLogs({
              fromBlock,
              toBlock: chunkEnd,
              address: chain.distributor,
              topics: [MERKLE_CLAIMED_TOPIC],
            });
            const voucherLogs =
              voucherPoolId === undefined
                ? []
                : await reader.getLogs({
                    fromBlock,
                    toBlock: chunkEnd,
                    address: chain.distributor,
                    topics: [VOUCHER_CLAIMED_TOPIC],
                  });
            return { merkleLogs, voucherLogs, chunkEnd, span };
          } catch (error) {
            if (isPrunedHistoryError(error)) {
              throw new AirdropError(
                'CONFIG_MISMATCH',
                'RPC pruned history for configured startBlock',
                { chainId: chain.chainId },
              );
            }
            const chunkSpan = chunkEnd - fromBlock + 1n;
            if (isBlockRangeLimitError(error) && chunkSpan > MIN_LOG_BLOCK_RANGE) {
              const halved = chunkSpan / 2n;
              span = halved < MIN_LOG_BLOCK_RANGE ? MIN_LOG_BLOCK_RANGE : halved;
              chunkEnd = fromBlock + span - 1n > finalized ? finalized : fromBlock + span - 1n;
              continue;
            }
            throw new AirdropError('RPC_UNAVAILABLE', 'reconcile RPC read failed', {
              chainId: chain.chainId,
            });
          }
        }
      };
      for (const chain of trackedChains) {
        const reader = readers.get(chain.chainId);
        if (reader === undefined) {
          rpcFailure ??= {
            code: 'RPC_UNAVAILABLE',
            chainId: chain.chainId,
            message: 'missing tracked chain reader',
          };
          continue;
        }
        try {
          const voucherPoolId =
            voucherChain?.tracked === true &&
            voucherChain.voucherPool !== undefined &&
            voucherChain.chainId === chain.chainId
              ? voucherChain.voucherPool.poolId
              : undefined;
          const voucherPoolIds = voucherPoolId === undefined ? [] : [voucherPoolId];
          const recoverStoredCursor = async () => {
            for (let recoveryAttempt = 0; recoveryAttempt < 4; recoveryAttempt += 1) {
              const stored = await readSyncStateRecord(pool, environment, chain.chainId);
              if (stored === null) return null;
              if (stored.finalizedBlockHash === null) {
                if (reader.getBlockHash === undefined) return stored;
                throw new AirdropError(
                  'CONFIG_MISMATCH',
                  'stored reconcile cursor has no block hash; reset the cursor to replay safely',
                  { chainId: chain.chainId },
                );
              }
              if (reader.getBlockHash === undefined) return stored;
              const canonicalStoredHash = await callRpc(chain.chainId, () =>
                reader.getBlockHash!(stored.finalizedBlock),
              );
              if (canonicalStoredHash === null) {
                throw new AirdropError(
                  'RPC_UNAVAILABLE',
                  'failed to read stored finalized block hash',
                  { chainId: chain.chainId },
                );
              }
              if (canonicalStoredHash.toLowerCase() === stored.finalizedBlockHash.toLowerCase()) {
                return stored;
              }
              const checkpoints = await listFinalizedCheckpoints(
                pool,
                environment,
                chain.chainId,
                stored.finalizedBlock,
              );
              let ancestor: (typeof checkpoints)[number] | null = null;
              for (const checkpoint of checkpoints) {
                if (checkpoint.finalizedBlock === stored.finalizedBlock) continue;
                const canonicalCheckpointHash = await callRpc(chain.chainId, () =>
                  reader.getBlockHash!(checkpoint.finalizedBlock),
                );
                if (
                  canonicalCheckpointHash !== null &&
                  canonicalCheckpointHash.toLowerCase() ===
                    checkpoint.finalizedBlockHash.toLowerCase()
                ) {
                  ancestor = checkpoint;
                  break;
                }
              }
              const recovered = await recoverReconcileReorg(pool, {
                environment,
                chainId: chain.chainId,
                expectedFinalizedBlock: stored.finalizedBlock,
                expectedFinalizedBlockHash: stored.finalizedBlockHash,
                ancestorBlock: ancestor?.finalizedBlock ?? null,
                ancestorBlockHash: ancestor?.finalizedBlockHash ?? null,
                voucherPoolIds,
              });
              if (!recovered.recovered) continue;
              log?.warn(
                {
                  chainId: chain.chainId,
                  ancestorBlock: ancestor?.finalizedBlock.toString() ?? null,
                  orphanedClaims: recovered.orphanedClaims,
                  orphanedVouchers: recovered.orphanedVouchers,
                },
                'claim reconcile rewound a reorged cursor',
              );
            }
            throw new AirdropError(
              'CONFIG_MISMATCH',
              'claim reconcile could not stabilize reorg recovery',
              { chainId: chain.chainId },
            );
          };
          let completed = false;
          for (let attempt = 0; attempt < 4 && !completed; attempt += 1) {
            const finalized = await callRpc(chain.chainId, () => reader.getFinalizedBlock());
            const storedState = await recoverStoredCursor();
            const blockHashCache = new Map<bigint, Hex | null>();
            const blockHashInFlight = new Map<bigint, Promise<Hex | null>>();
            const canonicalBlockHash = async (blockNumber: bigint): Promise<Hex | null> => {
              if (blockHashCache.has(blockNumber)) return blockHashCache.get(blockNumber) ?? null;
              const pending = blockHashInFlight.get(blockNumber);
              if (pending !== undefined) return pending;
              const promise = callRpc(chain.chainId, () => reader.getBlockHash!(blockNumber))
                .then((hash) => {
                  blockHashCache.set(blockNumber, hash);
                  return hash;
                })
                .finally(() => {
                  blockHashInFlight.delete(blockNumber);
                });
              blockHashInFlight.set(blockNumber, promise);
              return promise;
            };
            const verifyLogAnchor = async (
              logEntry: ChainLog,
              fromBlock: bigint,
              toBlock: bigint,
            ): Promise<void> => {
              if (logEntry.blockNumber < fromBlock || logEntry.blockNumber > toBlock) {
                throw new AirdropError(
                  'CONFIG_MISMATCH',
                  'reconciled log block is outside the requested range',
                  { chainId: chain.chainId, txHash: logEntry.transactionHash },
                );
              }
              if (reader.getBlockHash === undefined) return;
              if (logEntry.blockHash === undefined) {
                throw new AirdropError(
                  'RPC_UNAVAILABLE',
                  'RPC log response did not include a block hash',
                  { chainId: chain.chainId, txHash: logEntry.transactionHash },
                );
              }
              const canonical = await canonicalBlockHash(logEntry.blockNumber);
              if (
                canonical === null ||
                canonical.toLowerCase() !== logEntry.blockHash.toLowerCase()
              ) {
                throw new AirdropError(
                  'CONFIG_MISMATCH',
                  'reconciled log block hash does not match the canonical chain',
                  { chainId: chain.chainId, txHash: logEntry.transactionHash },
                );
              }
            };
            const stored = storedState === null ? null : storedState.finalizedBlock;
            const start = chain.startBlock;
            if (start === undefined) {
              throw new AirdropError('CONFIG_MISMATCH', 'tracked chain startBlock is required', {
                chainId: chain.chainId,
              });
            }
            const fromBlock = stored === null ? start : stored + 1n;
            if (reader.getBlockHash !== undefined && (stored === null || stored < finalized)) {
              const anchors = await listUncheckpointedActiveAnchors(
                pool,
                environment,
                chain.chainId,
                voucherPoolIds,
                stored,
                finalized,
              );
              const staleClaims = [];
              const staleVouchers = [];
              for (const anchor of anchors.claims) {
                if (anchor.blockHash === null) {
                  throw new AirdropError(
                    'CONFIG_MISMATCH',
                    'active claim record has no canonical block hash',
                    { chainId: chain.chainId, txHash: anchor.txHash },
                  );
                }
                const canonical = await canonicalBlockHash(anchor.blockNumber);
                if (canonical === null) {
                  throw new AirdropError(
                    'RPC_UNAVAILABLE',
                    'failed to verify active claim block hash',
                    { chainId: chain.chainId, txHash: anchor.txHash },
                  );
                }
                if (canonical.toLowerCase() !== anchor.blockHash.toLowerCase()) {
                  staleClaims.push(anchor);
                }
              }
              for (const anchor of anchors.vouchers) {
                if (anchor.blockHash === null) {
                  throw new AirdropError(
                    'CONFIG_MISMATCH',
                    'active voucher record has no canonical block hash',
                    { chainId: chain.chainId, txHash: anchor.txHash },
                  );
                }
                const canonical = await canonicalBlockHash(anchor.blockNumber);
                if (canonical === null) {
                  throw new AirdropError(
                    'RPC_UNAVAILABLE',
                    'failed to verify active voucher block hash',
                    { chainId: chain.chainId, txHash: anchor.txHash },
                  );
                }
                if (canonical.toLowerCase() !== anchor.blockHash.toLowerCase()) {
                  staleVouchers.push(anchor);
                }
              }
              const orphaned = await orphanStaleRecordAnchors(pool, environment, chain.chainId, {
                claims: staleClaims,
                vouchers: staleVouchers,
              });
              if (orphaned.orphanedClaims > 0 || orphaned.orphanedVouchers > 0) {
                log?.warn(
                  {
                    chainId: chain.chainId,
                    orphanedClaims: orphaned.orphanedClaims,
                    orphanedVouchers: orphaned.orphanedVouchers,
                  },
                  'claim reconcile orphaned stale records above the verified cursor',
                );
              }
            }
            let merkleCount = 0;
            let voucherCount = 0;
            let cursor = fromBlock;
            let processedTo = finalized;
            let chunks = 0;
            let span = config.logBlockRange;
            let previousChunkEnd: bigint | null = null;
            let previousChunkHash: Hex | null = null;
            let retry = false;
            while (cursor <= finalized && chunks < MAX_LOG_CHUNKS_PER_ROUND) {
              if (
                previousChunkEnd !== null &&
                previousChunkHash !== null &&
                reader.getBlockHash !== undefined
              ) {
                const currentPreviousHash = await canonicalBlockHash(previousChunkEnd);
                if (
                  currentPreviousHash === null ||
                  currentPreviousHash.toLowerCase() !== previousChunkHash.toLowerCase()
                ) {
                  retry = true;
                  break;
                }
              }
              const {
                merkleLogs,
                voucherLogs,
                chunkEnd,
                span: usedSpan,
              } = await readChunkLogs(chain, reader, cursor, finalized, voucherPoolId, span);
              span = usedSpan;
              const claimEvents: Array<{
                campaignId: bigint;
                account: EvmAddress;
                amountWei: bigint;
                txHash: Hex;
                blockNumber: bigint;
                blockHash: Hex | null;
                logIndex: number;
              }> = [];
              const voucherEvents: Array<{
                poolId: bigint;
                voucherId: Hex;
                evmAddress: EvmAddress;
                solanaPubkey: Uint8Array;
                amountWei: bigint;
                txHash: Hex;
                blockNumber: bigint;
                blockHash: Hex | null;
                logIndex: number;
              }> = [];
              const decodedMerkle: Array<{
                logEntry: ChainLog;
                decoded: NonNullable<ReturnType<typeof decodeMerkleLog>>;
              }> = [];
              for (const logEntry of merkleLogs) {
                await verifyLogAnchor(logEntry, cursor, chunkEnd);
                const decoded = decodeMerkleLog(logEntry, chain, config.campaignId);
                if (decoded !== null) decodedMerkle.push({ logEntry, decoded });
              }
              const merkleAllocations = await findEligibleAllocations(
                pool,
                environment,
                config.campaignId,
                decodedMerkle.map((item) => item.decoded.account),
              );
              for (const { logEntry, decoded } of decodedMerkle) {
                const allocation = merkleAllocations.get(decoded.account);
                if (
                  allocation === undefined ||
                  allocation.amountWei !== decoded.amountWei ||
                  decoded.to !== decoded.account
                ) {
                  throw new AirdropError(
                    'CONFIG_MISMATCH',
                    'reconciled Merkle event disagrees with the active snapshot',
                    { chainId: chain.chainId, txHash: decoded.txHash },
                  );
                }
                const onChain = await callRpc(chain.chainId, () =>
                  reader.readClaimed(config.campaignId, decoded.account),
                );
                if (onChain !== decoded.amountWei) {
                  throw new AirdropError(
                    'CONFIG_MISMATCH',
                    'reconciled Merkle event disagrees with on-chain claimed state',
                    { chainId: chain.chainId, txHash: decoded.txHash },
                  );
                }
                claimEvents.push({
                  campaignId: config.campaignId,
                  account: decoded.account,
                  amountWei: decoded.amountWei,
                  txHash: decoded.txHash,
                  blockNumber: decoded.blockNumber,
                  blockHash: logEntry.blockHash ?? null,
                  logIndex: logEntry.logIndex,
                });
                merkleCount += 1;
              }
              if (voucherPoolId !== undefined) {
                const decodedVouchers: Array<{
                  logEntry: ChainLog;
                  decoded: NonNullable<ReturnType<typeof decodeVoucherLog>>;
                }> = [];
                for (const logEntry of voucherLogs) {
                  await verifyLogAnchor(logEntry, cursor, chunkEnd);
                  const decoded = decodeVoucherLog(logEntry, chain, voucherPoolId);
                  if (decoded === null) continue;
                  if (decoded.account !== decoded.to) {
                    throw new AirdropError(
                      'CONFIG_MISMATCH',
                      'reconciled voucher event has a recipient mismatch',
                      { chainId: chain.chainId, txHash: decoded.txHash },
                    );
                  }
                  decodedVouchers.push({ logEntry, decoded });
                }
                const voucherAllocations = await findSolanaAllocationsByVoucherIds(
                  pool,
                  environment,
                  voucherPoolId,
                  decodedVouchers.map((item) => item.decoded.voucherId),
                );
                for (const { logEntry, decoded } of decodedVouchers) {
                  const allocation = voucherAllocations.get(decoded.voucherId);
                  if (allocation === undefined || decoded.amountWei !== allocation.amountWei) {
                    throw new AirdropError(
                      'CONFIG_MISMATCH',
                      'reconciled voucher event disagrees with the active snapshot',
                      { chainId: chain.chainId, txHash: decoded.txHash },
                    );
                  }
                  const used = await callRpc(chain.chainId, () =>
                    reader.readUsedVoucher(voucherPoolId, decoded.voucherId),
                  );
                  if (!used) {
                    throw new AirdropError(
                      'CONFIG_MISMATCH',
                      'reconciled voucher event disagrees with on-chain usedVoucher state',
                      { chainId: chain.chainId, txHash: decoded.txHash },
                    );
                  }
                  voucherEvents.push({
                    poolId: voucherPoolId,
                    voucherId: decoded.voucherId,
                    evmAddress: decoded.account,
                    solanaPubkey: allocation.solanaPubkey,
                    amountWei: allocation.amountWei,
                    txHash: decoded.txHash,
                    blockNumber: decoded.blockNumber,
                    blockHash: logEntry.blockHash ?? null,
                    logIndex: logEntry.logIndex,
                  });
                  voucherCount += 1;
                }
              }
              let chunkEndHash: Hex | null = null;
              if (reader.getBlockHash !== undefined) {
                chunkEndHash = await callRpc(chain.chainId, () => reader.getBlockHash!(chunkEnd));
                if (chunkEndHash === null) {
                  throw new AirdropError('RPC_UNAVAILABLE', 'failed to read finalized block hash', {
                    chainId: chain.chainId,
                  });
                }
              }
              const applied = await applyReconcileChunk(pool, {
                environment,
                chainId: chain.chainId,
                finalizedBlock: chunkEnd,
                finalizedBlockHash: chunkEndHash,
                claims: claimEvents,
                vouchers: voucherEvents,
              });
              if (applied === 'stale') {
                retry = true;
                break;
              }
              previousChunkEnd = chunkEnd;
              previousChunkHash = chunkEndHash;
              processedTo = chunkEnd;
              cursor = chunkEnd + 1n;
              chunks += 1;
            }
            if (retry) continue;
            const reportedTo = processedTo < fromBlock ? fromBlock : processedTo;
            chainsResult.push({
              chainId: chain.chainId,
              fromBlock: fromBlock.toString(),
              toBlock: reportedTo.toString(),
              merkleEvents: merkleCount,
              voucherEvents: voucherCount,
            });
            completed = true;
          }
          if (!completed) {
            throw new AirdropError(
              'CONFIG_MISMATCH',
              'claim reconcile could not stabilize against chain changes',
              { chainId: chain.chainId },
            );
          }
        } catch (error) {
          log?.warn(
            {
              chainId: chain.chainId,
              error: errorMessageOf(error),
            },
            'claim reconcile failed',
          );
          if (error instanceof AirdropError) {
            if (error.code === 'RPC_UNAVAILABLE') {
              rpcFailure ??= {
                code: 'RPC_UNAVAILABLE',
                chainId: chain.chainId,
                message: error.message,
              };
              continue;
            }
          }
          throw error;
        }
      }
      if (rpcFailure !== null) {
        throw new AirdropError('RPC_UNAVAILABLE', rpcFailure.message, {
          chainId: rpcFailure.chainId ?? null,
        });
      }
      return { chains: chainsResult };
    },
  };
}

interface DecodedMerkleLog {
  campaignId: bigint;
  credit: EvmAddress;
  account: EvmAddress;
  to: EvmAddress;
  amountWei: bigint;
  txHash: Hex;
  blockNumber: bigint;
}

function decodeMerkleLog(
  logEntry: ChainLog,
  chain: AirdropChainConfig,
  campaignId: bigint,
): DecodedMerkleLog | null {
  if (logEntry.topics.length !== 4) return null;
  if (logEntry.topics[0]?.toLowerCase() !== MERKLE_CLAIMED_TOPIC) return null;
  if (logEntry.address !== chain.distributor.toLowerCase()) return null;
  const logCampaign = BigInt(logEntry.topics[1]!);
  if (logCampaign !== campaignId) return null;
  const credit = topicToAddress(logEntry.topics[2]!);
  if (credit !== chain.credit) return null;
  const account = topicToAddress(logEntry.topics[3]!);
  const [to, amount] = decodeAbiParameters(
    [{ type: 'address' }, { type: 'uint256' }],
    logEntry.data,
  );
  return {
    campaignId: logCampaign,
    credit,
    account,
    to: String(to).toLowerCase() as EvmAddress,
    amountWei: amount,
    txHash: logEntry.transactionHash,
    blockNumber: logEntry.blockNumber,
  };
}

interface DecodedVoucherLog {
  poolId: bigint;
  voucherId: Hex;
  credit: EvmAddress;
  account: EvmAddress;
  to: EvmAddress;
  amountWei: bigint;
  txHash: Hex;
  blockNumber: bigint;
}

function decodeVoucherLog(
  logEntry: ChainLog,
  chain: AirdropChainConfig,
  poolId: bigint,
): DecodedVoucherLog | null {
  if (logEntry.topics.length !== 4) return null;
  if (logEntry.topics[0]?.toLowerCase() !== VOUCHER_CLAIMED_TOPIC) return null;
  if (logEntry.address !== chain.distributor.toLowerCase()) return null;
  const logPool = BigInt(logEntry.topics[1]!);
  if (logPool !== poolId) return null;
  const voucherId = logEntry.topics[2]?.toLowerCase() as Hex;
  if (voucherId === undefined) return null;
  const credit = topicToAddress(logEntry.topics[3]!);
  if (credit !== chain.credit) return null;
  const [account, to, amount] = decodeAbiParameters(
    [{ type: 'address' }, { type: 'address' }, { type: 'uint256' }],
    logEntry.data,
  );
  return {
    poolId: logPool,
    voucherId,
    credit,
    account: String(account).toLowerCase() as EvmAddress,
    to: String(to).toLowerCase() as EvmAddress,
    amountWei: amount,
    txHash: logEntry.transactionHash,
    blockNumber: logEntry.blockNumber,
  };
}
