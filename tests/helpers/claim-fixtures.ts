import {
  createHash,
  createPrivateKey,
  createPublicKey,
  randomUUID,
  sign as nodeSign,
} from 'node:crypto';
import { cpSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

import type { Pool } from 'pg';
import { generatePrivateKey, mnemonicToAccount } from 'viem/accounts';
import { keccak256, stringToHex, type Hex } from 'viem';

import type { ChainLog } from '../../src/claim/chain.ts';
import type { EvmAddress } from '../../src/claim/chains.ts';
import type { ClaimChainConfig, ClaimConfig } from '../../src/claim/config.ts';
import { createClaimService, type ClaimService } from '../../src/claim/service.ts';
import { createLocalSigner, type ClaimSigner } from '../../src/claim/signer.ts';
import { FakeChainReader } from './claim-chain.ts';

export const FIXTURE_GLOBAL = fileURLToPath(
  new URL('../fixtures/claim-testnet-v1/global', import.meta.url),
);
export const FIXTURE_METADATA = fileURLToPath(
  new URL('../fixtures/claim-testnet-v1/metadata.json', import.meta.url),
);

export const ETH_DISTRIBUTOR = '0x1111111111111111111111111111111111111111' as EvmAddress;
export const ETH_CREDIT = '0x2222222222222222222222222222222222222222' as EvmAddress;
export const BASE_DISTRIBUTOR = '0x3333333333333333333333333333333333333333' as EvmAddress;
export const BASE_CREDIT = '0x4444444444444444444444444444444444444444' as EvmAddress;
export const MERKLE_ROOT =
  '0x5f4e1b1fea0e5e563426520a302a748ad6e2b3997a6581996fae7f53c6535922' as Hex;
export const ETHER = 10n ** 18n;
export const EVM_TOTAL = 160n * ETHER;
export const SOLANA_TOTAL = 25n * ETHER;
export const FIXTURE_EVM_0 = '0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266' as EvmAddress;
export const FIXTURE_EVM_1 = '0x70997970c51812dc3a010c7d01b50e0d17dc79c8' as EvmAddress;
export const FIXTURE_EVM_2 = '0x3c44cdddb6a900fa2b585dd299e03d12fa4293bc' as EvmAddress;
export const FIXTURE_SOLANA = 'FAe4sisG95oZ42w7buUn5qEE4TAnfTTFPiguZUHmhiF';
export const API_TOKEN = 't'.repeat(48);
export const NOW = 1_800_000_000;
export const MERKLE_CLAIMED_TOPIC = keccak256(
  stringToHex('MerkleClaimed(uint256,address,address,address,uint256)'),
);
export const VOUCHER_CLAIMED_TOPIC = keccak256(
  stringToHex('VoucherClaimed(uint256,bytes32,address,address,address,uint256)'),
);

// Independent copies of the EIP-712 wire schema the browser signs. The service
// verifies with its own src/claim/auth.ts constants, so a schema or domain
// drift on either side fails the signature tests instead of silently tracking
// the server constant.
const TEST_AIRDROP_DOMAIN = { name: 'OutrunAirdrop', version: '1' } as const;
const TEST_CLAIM_CHAIN_INTENT_TYPES = {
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
const TEST_VOUCHER_AUTHORIZATION_INTENT_TYPES = {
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
const TEST_AIRDROP_ACCOUNT_LOOKUP_TYPES = {
  AirdropAccountLookup: [
    { name: 'appDomain', type: 'string' },
    { name: 'environment', type: 'string' },
    { name: 'account', type: 'address' },
    { name: 'nonce', type: 'bytes32' },
    { name: 'deadline', type: 'uint256' },
  ],
} as const;

function testAirdropDomain(chainId: number) {
  return { ...TEST_AIRDROP_DOMAIN, chainId } as const;
}

// Independent copies of the binding/lookup text wire format the browser signs.
// The service verifies with its own src/claim/auth.ts builders, so a format
// drift on either side fails the signature tests instead of silently tracking
// the server literal.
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

export const CLAIM_TABLES = [
  'claim_authorization',
  'claim_intent',
  'claim_chain_lease',
  'claim_chain_lock',
  'claim_record',
  'voucher_record',
  'solana_binding',
  'claim_solana_allocation',
  'claim_evm_allocation',
  'claim_snapshot',
  'claim_sync_state',
  'claim_finalized_checkpoint',
  'claim_reorg_audit',
] as const;

export function sha256(value: Buffer | string): string {
  return createHash('sha256').update(value).digest('hex');
}

export function deferred<T = void>(): {
  promise: Promise<T>;
  resolve: (value: T | PromiseLike<T>) => void;
  reject: (reason?: unknown) => void;
} {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

export function buildConfig(
  evmAddress: EvmAddress,
  voucherAddress: EvmAddress,
  overrides: Partial<ClaimConfig> = {},
  chainOverrides: { ethereum?: Partial<ClaimChainConfig>; base?: Partial<ClaimChainConfig> } = {},
): ClaimConfig {
  const base: ClaimChainConfig = {
    key: 'base',
    chainId: 84532,
    displayName: 'Base Sepolia',
    enabled: true,
    tracked: true,
    distributor: BASE_DISTRIBUTOR,
    credit: BASE_CREDIT,
    rpcUrl: 'http://fake-base.invalid',
    startTime: 0,
    endTime: 0,
    capWei: EVM_TOTAL,
    startBlock: 0n,
    ...chainOverrides.base,
  };
  const ethereum: ClaimChainConfig = {
    key: 'ethereum',
    chainId: 11155111,
    displayName: 'Ethereum Sepolia',
    enabled: true,
    tracked: true,
    distributor: ETH_DISTRIBUTOR,
    credit: ETH_CREDIT,
    rpcUrl: 'http://fake-eth.invalid',
    startTime: 0,
    endTime: 0,
    capWei: EVM_TOTAL,
    startBlock: 0n,
    voucherPool: {
      poolId: 1n,
      claimChainId: 11155111,
      capWei: SOLANA_TOTAL,
      maxClaimAmountWei: 300n * ETHER,
    },
    ...chainOverrides.ethereum,
  };
  return {
    environment: 'testnet',
    appDomain: 'airdrop-testnet.outrun.local',
    apiHost: '127.0.0.1',
    apiPort: 0,
    apiToken: API_TOKEN,
    campaignId: 1n,
    poolId: 1n,
    signingEnabled: true,
    signerProvider: 'local',
    signerServiceTimeoutMs: 3_000,
    expectedEvmSignerAddress: evmAddress,
    expectedVoucherSignerAddress: voucherAddress,
    chains: [ethereum, base],
    finalityConfirmations: 1,
    logBlockRange: 2000n,
    rateLimit: { windowMs: 60_000, globalMax: 10_000, perAddressMax: 1000, perSolanaMax: 1000 },
    ...overrides,
  };
}

export function buildChains(
  evmAddress: EvmAddress,
  voucherAddress: EvmAddress,
  root: Hex = MERKLE_ROOT,
): { ethereum: FakeChainReader; base: FakeChainReader } {
  const campaign = {
    credit: ETH_CREDIT,
    startTime: 0,
    endTime: 0,
    cap: EVM_TOTAL,
    minted: 0n,
    signer: evmAddress,
    merkleRoot: root,
    requireSigner: true,
    paused: false,
  };
  const baseCampaign = { ...campaign, credit: BASE_CREDIT };
  const voucherPool = {
    credit: ETH_CREDIT,
    startTime: 0,
    endTime: 0,
    cap: SOLANA_TOTAL,
    minted: 0n,
    signer: voucherAddress,
    maxClaimAmount: 300n * ETHER,
    paused: false,
  };
  return {
    ethereum: new FakeChainReader({
      chainId: 11155111,
      distributor: ETH_DISTRIBUTOR,
      credit: ETH_CREDIT,
      campaign,
      voucherPool,
      mintCap: 185n * ETHER,
    }),
    base: new FakeChainReader({
      chainId: 84532,
      distributor: BASE_DISTRIBUTOR,
      credit: BASE_CREDIT,
      campaign: baseCampaign,
      voucherPool: null,
      mintCap: EVM_TOTAL,
    }),
  };
}

export interface Harness {
  service: ClaimService;
  config: ClaimConfig;
  evmSigner: ClaimSigner;
  voucherSigner: ClaimSigner;
  chains: { ethereum: FakeChainReader; base: FakeChainReader };
  pool: Pool;
}

export interface HarnessOptions {
  chainOverrides?: { ethereum?: Partial<ClaimChainConfig>; base?: Partial<ClaimChainConfig> };
  configOverrides?: Partial<ClaimConfig>;
  seed?: boolean;
  root?: Hex;
  pool?: Pool;
  evmSigner?: ClaimSigner;
  voucherSigner?: ClaimSigner;
  log?: Parameters<typeof createClaimService>[0]['logger'];
  configStatusTimeoutMs?: number;
  startupCacheMs?: number;
  nowSeconds?: () => number;
}

export async function createHarness(pool: Pool, options: HarnessOptions = {}): Promise<Harness> {
  const evmSigner =
    options.evmSigner ??
    createLocalSigner({
      privateKey: generatePrivateKey(),
      environment: 'testnet',
      nodeEnv: 'test',
    });
  const voucherSigner =
    options.voucherSigner ??
    createLocalSigner({
      privateKey: generatePrivateKey(),
      environment: 'testnet',
      nodeEnv: 'test',
    });
  const evmAddress = await evmSigner.getAddress();
  const voucherAddress = await voucherSigner.getAddress();
  const config = buildConfig(
    evmAddress,
    voucherAddress,
    options.configOverrides,
    options.chainOverrides,
  );
  const chains = buildChains(evmAddress, voucherAddress, options.root ?? MERKLE_ROOT);
  const service = createClaimService({
    config,
    pool,
    evmSigner,
    voucherSigner,
    readers: new Map([
      [11155111, chains.ethereum],
      [84532, chains.base],
    ]),
    nowSeconds: options.nowSeconds ?? (() => NOW),
    logger: options.log,
    configStatusTimeoutMs: options.configStatusTimeoutMs,
    startupCacheMs: options.startupCacheMs,
  });
  if (options.seed !== false) {
    await service.seedFixture(FIXTURE_GLOBAL);
  }
  return { service, config, evmSigner, voucherSigner, chains, pool };
}

export function fixtureAccount(index: 0 | 1 | 2) {
  return mnemonicToAccount('test test test test test test test test test test test junk', {
    addressIndex: index,
  });
}

export async function signChainIntent(
  account: ReturnType<typeof fixtureAccount>,
  input: {
    appDomain: string;
    environment: string;
    campaignId: bigint;
    targetChainId: number;
    nonce: Hex;
    deadline: number;
  },
): Promise<Hex> {
  return await account.signTypedData({
    domain: testAirdropDomain(input.targetChainId),
    types: TEST_CLAIM_CHAIN_INTENT_TYPES,
    primaryType: 'ClaimChainIntent',
    message: {
      appDomain: input.appDomain,
      environment: input.environment,
      campaignId: input.campaignId,
      account: account.address,
      targetChainId: BigInt(input.targetChainId),
      nonce: input.nonce,
      deadline: BigInt(input.deadline),
    },
  });
}

export async function signAccountLookup(
  account: ReturnType<typeof fixtureAccount>,
  input: {
    appDomain: string;
    environment: string;
    chainId: number;
    nonce: Hex;
    deadline: number;
  },
): Promise<Hex> {
  return await account.signTypedData({
    domain: testAirdropDomain(input.chainId),
    types: TEST_AIRDROP_ACCOUNT_LOOKUP_TYPES,
    primaryType: 'AirdropAccountLookup',
    message: {
      appDomain: input.appDomain,
      environment: input.environment,
      account: account.address,
      nonce: input.nonce,
      deadline: BigInt(input.deadline),
    },
  });
}

export function buildSolanaLookupRequest(input: {
  appDomain: string;
  environment: string;
  poolId?: string;
  solanaAddress: string;
  solanaSeedHex?: string;
  nonce?: Hex;
  deadline?: number;
}): Record<string, unknown> {
  const poolId = input.poolId ?? '1';
  const nonce =
    input.nonce ?? (`0x${createHash('sha256').update(randomUUID()).digest('hex')}` as Hex);
  const deadline = input.deadline ?? NOW + 300;
  const key =
    input.solanaSeedHex !== undefined
      ? solanaSigningKeyForSeed(input.solanaSeedHex).privateKey
      : solanaSigningKey().privateKey;
  const message = buildSolanaLookupMessage({
    appDomain: input.appDomain,
    environment: input.environment,
    poolId: BigInt(poolId),
    solanaAddress: input.solanaAddress,
    nonce,
    deadline,
  });
  const sig = nodeSign(null, Buffer.from(message, 'utf8'), key);
  return {
    poolId,
    solanaAddress: input.solanaAddress,
    appDomain: input.appDomain,
    environment: input.environment,
    nonce,
    deadline,
    solanaSignature: `0x${sig.toString('hex')}`,
  };
}

export async function signVoucherIntent(
  account: ReturnType<typeof fixtureAccount>,
  input: {
    appDomain: string;
    environment: string;
    poolId: bigint;
    voucherId: Hex;
    targetChainId: number;
    nonce: Hex;
    deadline: number;
  },
): Promise<Hex> {
  return await account.signTypedData({
    domain: testAirdropDomain(input.targetChainId),
    types: TEST_VOUCHER_AUTHORIZATION_INTENT_TYPES,
    primaryType: 'VoucherAuthorizationIntent',
    message: {
      appDomain: input.appDomain,
      environment: input.environment,
      poolId: input.poolId,
      voucherId: input.voucherId,
      account: account.address,
      targetChainId: BigInt(input.targetChainId),
      nonce: input.nonce,
      deadline: BigInt(input.deadline),
    },
  });
}

export function randomNonce(): Hex {
  return `0x${randomUUID().replace(/-/g, '').padEnd(64, '0')}` as Hex;
}

export function rewriteManifestHash(dir: string, relativePath: string): void {
  const manifestPath = join(dir, 'merkle', 'claim_manifest.json');
  const manifest = JSON.parse(readFileSync(manifestPath, 'utf8')) as {
    files: Record<string, string>;
  };
  manifest.files[relativePath] = sha256(readFileSync(join(dir, relativePath)));
  writeFileSync(manifestPath, JSON.stringify(manifest, null, 2));
}

export function writeProductionReview(dir: string): void {
  const manifestPath = join(dir, 'merkle', 'claim_manifest.json');
  const manifestText = readFileSync(manifestPath, 'utf8');
  writeFileSync(
    join(dir, 'review.json'),
    JSON.stringify({
      status: 'review_only',
      claim_manifest_sha256: sha256(Buffer.from(manifestText)),
    }),
  );
}

export function createProductionSnapshotDir(): string {
  const dir = mkdtempSync(join(tmpdir(), 'claim-prod-'));
  cpSync(FIXTURE_GLOBAL, dir, { recursive: true });
  const summaryPath = join(dir, 'summary.json');
  const summary = JSON.parse(readFileSync(summaryPath, 'utf8')) as Record<string, unknown>;
  summary.simulation = false;
  writeFileSync(summaryPath, JSON.stringify(summary, null, 2));
  rewriteManifestHash(dir, 'summary.json');
  writeProductionReview(dir);
  return dir;
}

export function solanaSigningKey(): {
  privateKey: ReturnType<typeof createPrivateKey>;
  rawPublic: Buffer;
} {
  const metadata = JSON.parse(readFileSync(FIXTURE_METADATA, 'utf8')) as {
    solanaTestSigningSeedHex: string;
  };
  return solanaSigningKeyForSeed(metadata.solanaTestSigningSeedHex);
}

export function solanaSigningKeyForSeed(seedHex: string): {
  privateKey: ReturnType<typeof createPrivateKey>;
  rawPublic: Buffer;
} {
  const seed = Buffer.from(seedHex, 'hex');
  const privateKey = createPrivateKey({
    key: Buffer.concat([Buffer.from('302e020100300506032b657004220420', 'hex'), seed]),
    format: 'der',
    type: 'pkcs8',
  });
  const publicKey = createPublicKey(privateKey).export({ format: 'der', type: 'spki' });
  return { privateKey, rawPublic: publicKey.subarray(publicKey.length - 32) };
}

const BASE58_ALPHABET = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz';

export function encodeBase58(bytes: Uint8Array): string {
  let numeric = 0n;
  for (const byte of bytes) numeric = numeric * 256n + BigInt(byte);
  let encoded = '';
  while (numeric > 0n) {
    const remainder = Number(numeric % 58n);
    numeric /= 58n;
    encoded = `${BASE58_ALPHABET[remainder]}${encoded}`;
  }
  for (const byte of bytes) {
    if (byte !== 0) break;
    encoded = `1${encoded}`;
  }
  return encoded;
}

export function encodeClaimData(to: EvmAddress, amount: bigint): Hex {
  const toWord = to.slice(2).padStart(64, '0');
  const amountWord = amount.toString(16).padStart(64, '0');
  return `0x${toWord}${amountWord}` as Hex;
}

export function encodeVoucherClaimData(account: EvmAddress, to: EvmAddress, amount: bigint): Hex {
  return `0x${account.slice(2).padStart(64, '0')}${to
    .slice(2)
    .padStart(64, '0')}${amount.toString(16).padStart(64, '0')}` as Hex;
}

export function merkleClaimedLog(input: {
  distributor?: EvmAddress;
  campaignId: bigint;
  credit: EvmAddress;
  account: EvmAddress;
  to?: EvmAddress;
  amountWei: bigint;
  blockNumber: bigint;
  blockHash?: Hex;
  txHash: Hex;
  logIndex?: number;
}): ChainLog {
  return {
    address: input.distributor ?? ETH_DISTRIBUTOR,
    topics: [
      MERKLE_CLAIMED_TOPIC,
      `0x${input.campaignId.toString(16).padStart(64, '0')}` as Hex,
      `0x${input.credit.slice(2).padStart(64, '0')}` as Hex,
      `0x${input.account.slice(2).padStart(64, '0')}` as Hex,
    ],
    data: encodeClaimData(input.to ?? input.account, input.amountWei),
    blockNumber: input.blockNumber,
    ...(input.blockHash === undefined ? {} : { blockHash: input.blockHash }),
    transactionHash: input.txHash,
    logIndex: input.logIndex ?? 0,
  };
}

export function voucherClaimedLog(input: {
  distributor?: EvmAddress;
  poolId: bigint;
  voucherId: Hex;
  credit: EvmAddress;
  account: EvmAddress;
  to?: EvmAddress;
  amountWei: bigint;
  blockNumber: bigint;
  blockHash?: Hex;
  txHash: Hex;
  logIndex?: number;
}): ChainLog {
  return {
    address: input.distributor ?? ETH_DISTRIBUTOR,
    topics: [
      VOUCHER_CLAIMED_TOPIC,
      `0x${input.poolId.toString(16).padStart(64, '0')}` as Hex,
      input.voucherId.toLowerCase() as Hex,
      `0x${input.credit.slice(2).padStart(64, '0')}` as Hex,
    ],
    data: encodeVoucherClaimData(input.account, input.to ?? input.account, input.amountWei),
    blockNumber: input.blockNumber,
    ...(input.blockHash === undefined ? {} : { blockHash: input.blockHash }),
    transactionHash: input.txHash,
    logIndex: input.logIndex ?? 0,
  };
}

export async function signBindingMessage(
  evmAccount: ReturnType<typeof fixtureAccount>,
  solanaPrivateKey: ReturnType<typeof createPrivateKey>,
  message: string,
): Promise<{ evmSignature: Hex; solanaSignature: Hex }> {
  const evmSignature = await evmAccount.signMessage({ message });
  const solanaSignature =
    `0x${nodeSign(null, Buffer.from(message, 'utf8'), solanaPrivateKey).toString('hex')}` as Hex;
  return { evmSignature, solanaSignature };
}

export function cleanupDir(dir: string): void {
  rmSync(dir, { recursive: true, force: true });
}
