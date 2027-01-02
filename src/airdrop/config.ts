import { existsSync, readFileSync } from 'node:fs';

import { z } from 'zod';

import {
  CHAIN_DISPLAY_NAMES,
  resolveChainId,
  type AirdropChainKey,
  type AirdropEnvironment,
  type EvmAddress,
} from './chains.ts';

const DEFAULT_API_PORT = 4177;
const DEFAULT_API_HOST = '127.0.0.1';
export const TOKEN_SYMBOL = 'crUUSD';
export const TOKEN_DECIMALS = 18;

export interface AirdropVoucherPoolConfig {
  poolId: bigint;
  claimChainId: number;
  capWei: bigint;
  maxClaimAmountWei: bigint;
}

export interface AirdropChainConfig {
  key: AirdropChainKey;
  chainId: number;
  displayName: string;
  /** Whether the chain is selectable by users (in /v1/airdrop/config claimChains). */
  enabled: boolean;
  /** Whether the campaign was deployed there; tracked chains always participate in claimed checks. */
  tracked: boolean;
  distributor: EvmAddress;
  credit: EvmAddress;
  rpcUrl: string;
  startTime: number;
  endTime: number;
  capWei: bigint;
  startBlock?: bigint | undefined;
  voucherPool?: AirdropVoucherPoolConfig | undefined;
}

interface RateLimitConfig {
  windowMs: number;
  globalMax: number;
  perAddressMax: number;
  perSolanaMax: number;
  reportCooldownMs?: number | undefined;
  redisRestUrl?: string | undefined;
  redisRestToken?: string | undefined;
}

export interface SignerServiceTlsClientConfig {
  cert: string;
  key: string;
  ca: string;
}

export interface AirdropPolicyConfig {
  environment: 'testnet';
  appDomain: string;
  campaignId: bigint;
  poolId: bigint;
  signingEnabled: boolean;
  signerProvider: 'local' | 'aws-kms' | 'signer-service';
  expectedEvmSignerAddress?: EvmAddress | undefined;
  expectedVoucherSignerAddress?: EvmAddress | undefined;
  evmKmsKeyArn?: string | undefined;
  voucherKmsKeyArn?: string | undefined;
  chains: readonly AirdropChainConfig[];
  finalityConfirmations: number;
  logBlockRange: bigint;
}

export interface AirdropConfig extends AirdropPolicyConfig {
  apiHost: string;
  apiPort: number;
  apiToken: string;
  signerServiceUrl?: string | undefined;
  signerServiceToken?: string | undefined;
  signerServiceTimeoutMs: number;
  signerServiceTls?: SignerServiceTlsClientConfig | undefined;
  rateLimit: RateLimitConfig;
  accountCacheMs?: number | undefined;
  maxInFlight?: number | undefined;
}

export class AirdropConfigError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'AirdropConfigError';
  }
}

const hexAddress = z
  .string()
  .regex(/^0x[0-9a-fA-F]{40}$/, 'not a hook address')
  .transform((value) => value.toLowerCase() as EvmAddress);

const MAX_UINT256 = (1n << 256n) - 1n;

const decimalBigInt = (label: string, positive = false) =>
  z
    .union([
      z.string().regex(/^(0|[1-9][0-9]{0,77})$/, `${label} must be a decimal integer string`),
      z
        .number()
        .int()
        .nonnegative()
        .refine((value) => Number.isSafeInteger(value), `${label} must be a safe integer`),
      z.bigint().refine((value) => value >= 0n, `${label} must be a non-negative integer`),
    ])
    .transform((value) => BigInt(value))
    .refine((value) => value <= MAX_UINT256, `${label} must be a uint256`)
    .refine((value) => !positive || value > 0n, `${label} must be positive`);

const chainJsonSchema = z.object({
  key: z.enum(['ethereum', 'base', 'bsc']),
  chainId: z.coerce.number().int().positive(),
  displayName: z.string().min(1).optional(),
  enabled: z.boolean(),
  tracked: z.boolean().optional(),
  distributor: hexAddress,
  credit: hexAddress,
  rpcUrl: z.string().min(1),
  startTime: z.coerce.number().int().min(0).default(0),
  endTime: z.coerce.number().int().min(0).default(0),
  capWei: decimalBigInt('capWei'),
  startBlock: decimalBigInt('startBlock').optional(),
  voucherPool: z
    .object({
      poolId: decimalBigInt('poolId', true)
        .optional()
        .transform((value) => value ?? 1n),
      claimChainId: z.coerce.number().int().positive(),
      capWei: decimalBigInt('capWei'),
      maxClaimAmountWei: decimalBigInt('maxClaimAmountWei', true),
    })
    .optional(),
});

const chainsJsonSchema = z.object({
  chains: z.array(chainJsonSchema).min(1),
});

export function parseAirdropChainsConfig(
  raw: unknown,
  environment: AirdropEnvironment,
): AirdropChainConfig[] {
  const parsed = chainsJsonSchema.safeParse(raw);
  if (!parsed.success) {
    throw new AirdropConfigError(
      `claim chains config failed validation: ${parsed.error.issues
        .map((issue) => `${issue.path.join('.') || '(root)'}: ${issue.message}`)
        .join('; ')}`,
    );
  }
  const result: AirdropChainConfig[] = [];
  const seenChainIds = new Set<number>();
  for (const entry of parsed.data.chains) {
    const expectedChainId = resolveChainId(environment, entry.key);
    if (expectedChainId === null || expectedChainId !== entry.chainId) {
      throw new AirdropConfigError(
        `chain ${entry.key} must map to ${String(expectedChainId)} in ${environment}, got ${entry.chainId}`,
      );
    }
    if (seenChainIds.has(entry.chainId)) {
      throw new AirdropConfigError(`duplicate chainId ${entry.chainId}`);
    }
    seenChainIds.add(entry.chainId);
    const tracked = entry.tracked ?? true;
    if (entry.enabled && !tracked) {
      throw new AirdropConfigError(`enabled chain ${entry.chainId} must be tracked`);
    }
    if (
      environment === 'testnet' &&
      entry.enabled &&
      entry.chainId !== 11155111 &&
      entry.chainId !== 84532
    ) {
      throw new AirdropConfigError(
        `testnet claim chain ${entry.chainId} is not enabled in Season 1`,
      );
    }
    result.push({
      key: entry.key,
      chainId: entry.chainId,
      displayName: entry.displayName ?? CHAIN_DISPLAY_NAMES[environment][entry.key],
      enabled: entry.enabled,
      tracked,
      distributor: entry.distributor,
      credit: entry.credit,
      rpcUrl: entry.rpcUrl,
      startTime: entry.startTime,
      endTime: entry.endTime,
      capWei: entry.capWei,
      startBlock: entry.startBlock,
      voucherPool: entry.voucherPool,
    });
  }
  return result;
}

function parseChainsJsonValue(env: Record<string, string | undefined>): unknown | null {
  const raw = env.AIRDROP_CHAINS_JSON?.trim();
  if (raw === undefined || raw.length === 0) return null;
  try {
    const text = existsSync(raw) ? readFileSync(raw, 'utf8') : raw;
    return JSON.parse(text) as unknown;
  } catch {
    throw new AirdropConfigError('AIRDROP_CHAINS_JSON is not valid JSON or a readable file path');
  }
}

function parseRequiredEnv(env: Record<string, string | undefined>, key: string): string {
  const value = env[key]?.trim();
  if (value === undefined || value.length === 0) {
    throw new AirdropConfigError(`${key} is required`);
  }
  return value;
}

function parseBigIntEnv(
  env: Record<string, string | undefined>,
  key: string,
  fallback: bigint,
): bigint {
  const raw = env[key]?.trim();
  if (raw === undefined || raw.length === 0) return fallback;
  if (!/^[0-9]{1,78}$/.test(raw) || BigInt(raw) > MAX_UINT256)
    throw new AirdropConfigError(`${key} must be a uint256 decimal string`);
  return BigInt(raw);
}

function parseOptionalBigIntEnv(
  env: Record<string, string | undefined>,
  key: string,
): bigint | undefined {
  const raw = env[key]?.trim();
  if (raw === undefined || raw.length === 0) return undefined;
  if (!/^[0-9]{1,78}$/.test(raw) || BigInt(raw) > MAX_UINT256) {
    throw new AirdropConfigError(`${key} must be a uint256 decimal string`);
  }
  return BigInt(raw);
}

function parseAddressEnv(
  env: Record<string, string | undefined>,
  key: string,
  fallback: EvmAddress,
): EvmAddress {
  const raw = env[key]?.trim();
  if (raw === undefined || raw.length === 0) return fallback;
  if (!/^0x[0-9a-fA-F]{40}$/.test(raw)) throw new AirdropConfigError(`${key} is not an address`);
  return raw.toLowerCase() as EvmAddress;
}

function parsePositiveIntEnv(
  env: Record<string, string | undefined>,
  key: string,
  fallback: number,
): number {
  const raw = env[key]?.trim();
  if (raw === undefined || raw.length === 0) return fallback;
  if (!/^[0-9]+$/.test(raw)) {
    throw new AirdropConfigError(`${key} must be a positive integer`);
  }
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new AirdropConfigError(`${key} must be a positive integer`);
  }
  return value;
}

function parseNonNegativeIntEnv(
  env: Record<string, string | undefined>,
  key: string,
  fallback: number,
): number {
  const raw = env[key]?.trim();
  if (raw === undefined || raw.length === 0) return fallback;
  if (!/^[0-9]+$/.test(raw)) {
    throw new AirdropConfigError(`${key} must be a non-negative integer`);
  }
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new AirdropConfigError(`${key} must be a non-negative integer`);
  }
  return value;
}

function parseBooleanEnv(
  env: Record<string, string | undefined>,
  key: string,
  fallback: boolean,
): boolean {
  const raw = env[key]?.trim();
  if (raw === undefined || raw.length === 0) return fallback;
  if (raw === 'true') return true;
  if (raw === 'false') return false;
  throw new AirdropConfigError(`${key} must be true or false`);
}

function isLoopbackHostname(hostname: string): boolean {
  const normalized = hostname.trim().toLowerCase();
  return (
    normalized === 'localhost' ||
    normalized === '127.0.0.1' ||
    normalized === '::1' ||
    normalized === '[::1]'
  );
}

function loadOptionalTlsClientConfig(
  env: Record<string, string | undefined>,
): SignerServiceTlsClientConfig | undefined {
  const certPath = env.AIRDROP_SIGNER_SERVICE_TLS_CERT_PATH?.trim();
  const keyPath = env.AIRDROP_SIGNER_SERVICE_TLS_KEY_PATH?.trim();
  const caPath = env.AIRDROP_SIGNER_SERVICE_TLS_CA_PATH?.trim();
  const present = [certPath, keyPath, caPath].filter(
    (value) => value !== undefined && value.length > 0,
  );
  if (present.length === 0) return undefined;
  if (present.length !== 3) {
    throw new AirdropConfigError(
      'AIRDROP_SIGNER_SERVICE_TLS_CERT_PATH, AIRDROP_SIGNER_SERVICE_TLS_KEY_PATH, and AIRDROP_SIGNER_SERVICE_TLS_CA_PATH must all be set together',
    );
  }
  try {
    return {
      cert: readFileSync(certPath!, 'utf8'),
      key: readFileSync(keyPath!, 'utf8'),
      ca: readFileSync(caPath!, 'utf8'),
    };
  } catch {
    throw new AirdropConfigError('failed to read AIRDROP_SIGNER_SERVICE_TLS_* certificate files');
  }
}

function validateChainRpcUrls(
  env: Record<string, string | undefined>,
  chains: readonly AirdropChainConfig[],
): void {
  for (const chain of chains) {
    let parsedRpc: URL;
    try {
      parsedRpc = new URL(chain.rpcUrl);
    } catch {
      throw new AirdropConfigError(`chain ${chain.chainId} rpcUrl must be a valid URL`);
    }
    if (parsedRpc.protocol !== 'http:' && parsedRpc.protocol !== 'https:') {
      throw new AirdropConfigError(`chain ${chain.chainId} rpcUrl must use http or https`);
    }
    if (env.NODE_ENV === 'production' && parsedRpc.protocol !== 'https:') {
      throw new AirdropConfigError(`production chain ${chain.chainId} rpcUrl must use https`);
    }
  }
}

const RPC_BY_CHAIN: Readonly<Record<number, readonly string[]>> = {
  11155111: ['https://ethereum-sepolia-rpc.publicnode.com'],
  84532: ['https://base-sepolia-rpc.publicnode.com'],
};

function resolveRpcUrl(
  env: Record<string, string | undefined>,
  chainId: number,
  key: string,
): string {
  const candidates = [env[`AIRDROP_${key.toUpperCase()}_RPC`], ...(RPC_BY_CHAIN[chainId] ?? [])];
  for (const candidate of candidates) {
    if (candidate !== undefined && candidate.trim().length > 0) return candidate.trim();
  }
  throw new AirdropConfigError(`no RPC URL configured for chain ${chainId}`);
}

/** Build the default testnet chain list from dedicated claim env values. */
function defaultTestnetChains(env: Record<string, string | undefined>): AirdropChainConfig[] {
  const campaignCap = parseBigIntEnv(env, 'AIRDROP_CAMPAIGN_CAP_WEI', 160_000_000_000_000_000_000n);
  const poolCap = parseBigIntEnv(env, 'AIRDROP_SOLANA_POOL_CAP_WEI', 25_000_000_000_000_000_000n);
  const maxClaim = parseBigIntEnv(
    env,
    'AIRDROP_SOLANA_MAX_CLAIM_WEI',
    300_000_000_000_000_000_000n,
  );
  const poolId = parseBigIntEnv(env, 'AIRDROP_POOL_ID', 1n);
  const startTime = Number(env.AIRDROP_START_TIME ?? '0');
  const endTime = Number(env.AIRDROP_END_TIME ?? '0');
  const chains: AirdropChainConfig[] = [
    {
      key: 'ethereum',
      chainId: 11155111,
      displayName: CHAIN_DISPLAY_NAMES.testnet.ethereum,
      enabled: parseBooleanEnv(env, 'AIRDROP_ETHEREUM_ENABLED', true),
      tracked: true,
      distributor: parseAddressEnv(
        env,
        'AIRDROP_ETHEREUM_DISTRIBUTOR',
        '0x0000000000000000000000000000000000000000',
      ),
      credit: parseAddressEnv(
        env,
        'AIRDROP_ETHEREUM_CREDIT',
        '0x0000000000000000000000000000000000000000',
      ),
      rpcUrl: resolveRpcUrl(env, 11155111, 'ethereum'),
      startTime,
      endTime,
      capWei: campaignCap,
      startBlock: parseOptionalBigIntEnv(env, 'AIRDROP_ETHEREUM_START_BLOCK'),
      voucherPool: {
        poolId,
        claimChainId: 11155111,
        capWei: poolCap,
        maxClaimAmountWei: maxClaim,
      },
    },
    {
      key: 'base',
      chainId: 84532,
      displayName: CHAIN_DISPLAY_NAMES.testnet.base,
      enabled: parseBooleanEnv(env, 'AIRDROP_BASE_ENABLED', true),
      tracked: true,
      distributor: parseAddressEnv(
        env,
        'AIRDROP_BASE_DISTRIBUTOR',
        '0x0000000000000000000000000000000000000000',
      ),
      credit: parseAddressEnv(
        env,
        'AIRDROP_BASE_CREDIT',
        '0x0000000000000000000000000000000000000000',
      ),
      rpcUrl: resolveRpcUrl(env, 84532, 'base'),
      startTime,
      endTime,
      capWei: campaignCap,
      startBlock: parseOptionalBigIntEnv(env, 'AIRDROP_BASE_START_BLOCK'),
    },
  ];
  return parseAirdropChainsConfig(
    {
      chains: chains.map((chain) => ({
        ...chain,
        capWei: chain.capWei.toString(),
        voucherPool: chain.voucherPool
          ? {
              poolId: chain.voucherPool.poolId.toString(),
              claimChainId: chain.voucherPool.claimChainId,
              capWei: chain.voucherPool.capWei.toString(),
              maxClaimAmountWei: chain.voucherPool.maxClaimAmountWei.toString(),
            }
          : undefined,
        startBlock: chain.startBlock?.toString(),
      })),
    },
    'testnet',
  );
}

/** Shared AIRDROP_ENVIRONMENT parsing: blank falls back to testnet, anything else is rejected. */
export function parseAirdropEnvironment(env: Record<string, string | undefined>): 'testnet' {
  const raw = env.AIRDROP_ENVIRONMENT?.trim();
  const environment = raw === undefined || raw.length === 0 ? 'testnet' : raw;
  if (environment !== 'testnet') {
    throw new AirdropConfigError(
      'AIRDROP_ENVIRONMENT must be testnet; mainnet runtime is not enabled',
    );
  }
  return environment;
}

/** Shared AIRDROP_CAMPAIGN_ID parsing: defaults to 1 and requires a positive uint256. */
export function parseAirdropCampaignId(env: Record<string, string | undefined>): bigint {
  const campaignIdRaw = env.AIRDROP_CAMPAIGN_ID?.trim() ?? '1';
  if (
    !/^[0-9]{1,78}$/.test(campaignIdRaw) ||
    BigInt(campaignIdRaw) <= 0n ||
    BigInt(campaignIdRaw) > MAX_UINT256
  ) {
    throw new AirdropConfigError('AIRDROP_CAMPAIGN_ID must be a positive uint256');
  }
  return BigInt(campaignIdRaw);
}

export function loadAirdropPolicyConfig(
  env: Record<string, string | undefined>,
): AirdropPolicyConfig {
  parseAirdropEnvironment(env);
  const appDomain = parseRequiredEnv(env, 'AIRDROP_APP_DOMAIN');
  const campaignId = parseAirdropCampaignId(env);
  const poolIdRaw = env.AIRDROP_POOL_ID?.trim() ?? '1';
  if (
    !/^[0-9]{1,78}$/.test(poolIdRaw) ||
    BigInt(poolIdRaw) <= 0n ||
    BigInt(poolIdRaw) > MAX_UINT256
  ) {
    throw new AirdropConfigError('AIRDROP_POOL_ID must be a positive uint256');
  }
  const poolId = BigInt(poolIdRaw);
  const providerRaw = env.AIRDROP_SIGNER_PROVIDER?.trim() ?? 'local';
  if (providerRaw !== 'local' && providerRaw !== 'aws-kms' && providerRaw !== 'signer-service') {
    throw new AirdropConfigError(
      'AIRDROP_SIGNER_PROVIDER must be local, aws-kms, or signer-service',
    );
  }
  const rawChains = parseChainsJsonValue(env);
  if (rawChains !== null) {
    const dedicatedKeys = [
      'AIRDROP_ETHEREUM_DISTRIBUTOR',
      'AIRDROP_ETHEREUM_CREDIT',
      'AIRDROP_ETHEREUM_RPC',
      'AIRDROP_ETHEREUM_START_BLOCK',
      'AIRDROP_ETHEREUM_ENABLED',
      'AIRDROP_BASE_DISTRIBUTOR',
      'AIRDROP_BASE_CREDIT',
      'AIRDROP_BASE_RPC',
      'AIRDROP_BASE_START_BLOCK',
      'AIRDROP_BASE_ENABLED',
      'AIRDROP_START_TIME',
      'AIRDROP_END_TIME',
      'AIRDROP_CAMPAIGN_CAP_WEI',
      'AIRDROP_SOLANA_POOL_CAP_WEI',
      'AIRDROP_SOLANA_MAX_CLAIM_WEI',
    ];
    const conflicts = dedicatedKeys.filter((key) => {
      const value = env[key]?.trim();
      return value !== undefined && value.length > 0;
    });
    if (conflicts.length > 0) {
      throw new AirdropConfigError(
        `AIRDROP_CHAINS_JSON conflicts with dedicated chain env: ${conflicts.join(', ')}`,
      );
    }
  }
  const chains =
    rawChains === null ? defaultTestnetChains(env) : parseAirdropChainsConfig(rawChains, 'testnet');
  if (!chains.some((chain) => chain.enabled)) {
    throw new AirdropConfigError('at least one enabled claim chain is required');
  }
  for (const chain of chains) {
    if (chain.tracked && chain.startBlock === undefined) {
      throw new AirdropConfigError(`tracked chain ${chain.chainId} requires startBlock`);
    }
  }
  validateChainRpcUrls(env, chains);
  const voucherChains = chains.filter((chain) => chain.voucherPool !== undefined);
  if (voucherChains.length > 1) {
    throw new AirdropConfigError('only one VoucherPool chain is supported');
  }
  if (voucherChains.length === 1) {
    const voucher = voucherChains[0]!;
    if (voucher.voucherPool?.claimChainId !== voucher.chainId) {
      throw new AirdropConfigError('voucherPool.claimChainId must equal its chainId');
    }
    if (voucher.voucherPool?.poolId !== poolId) {
      throw new AirdropConfigError('AIRDROP_POOL_ID must equal the voucherPool poolId');
    }
  }
  const confirmationsTrimmed = env.AIRDROP_FINALITY_CONFIRMATIONS?.trim();
  const confirmationsRaw =
    confirmationsTrimmed === undefined || confirmationsTrimmed === '' ? '12' : confirmationsTrimmed;
  if (!/^[0-9]+$/.test(confirmationsRaw)) {
    throw new AirdropConfigError('AIRDROP_FINALITY_CONFIRMATIONS must be a non-negative integer');
  }
  const finalityConfirmations = Number(confirmationsRaw);
  if (!Number.isSafeInteger(finalityConfirmations)) {
    throw new AirdropConfigError('AIRDROP_FINALITY_CONFIRMATIONS must be a non-negative integer');
  }
  const evmKmsKeyArn = env.AIRDROP_EVM_KMS_KEY_ARN?.trim() || undefined;
  const voucherKmsKeyArn = env.AIRDROP_VOUCHER_KMS_KEY_ARN?.trim() || undefined;
  if (providerRaw === 'aws-kms') {
    if (evmKmsKeyArn === undefined || voucherKmsKeyArn === undefined) {
      throw new AirdropConfigError(
        'AIRDROP_EVM_KMS_KEY_ARN and AIRDROP_VOUCHER_KMS_KEY_ARN are required for aws-kms',
      );
    }
    if (evmKmsKeyArn === voucherKmsKeyArn) {
      throw new AirdropConfigError('EVM and voucher KMS key ARNs must be distinct');
    }
  }
  const expectedEvmSignerAddress = env.AIRDROP_SIGNER_EVM_ADDRESS?.trim()
    ? parseAddressEnv(env, 'AIRDROP_SIGNER_EVM_ADDRESS', '0x' as EvmAddress)
    : undefined;
  const expectedVoucherSignerAddress = env.AIRDROP_SIGNER_VOUCHER_ADDRESS?.trim()
    ? parseAddressEnv(env, 'AIRDROP_SIGNER_VOUCHER_ADDRESS', '0x' as EvmAddress)
    : undefined;
  if (
    expectedEvmSignerAddress !== undefined &&
    expectedVoucherSignerAddress !== undefined &&
    expectedEvmSignerAddress === expectedVoucherSignerAddress
  ) {
    throw new AirdropConfigError('EVM and voucher expected signer addresses must be distinct');
  }
  return {
    environment: 'testnet',
    appDomain,
    campaignId,
    poolId,
    signingEnabled: env.AIRDROP_SIGNING_ENABLED?.trim() === 'true',
    signerProvider: providerRaw,
    expectedEvmSignerAddress,
    expectedVoucherSignerAddress,
    evmKmsKeyArn,
    voucherKmsKeyArn,
    chains,
    finalityConfirmations,
    logBlockRange: BigInt(parsePositiveIntEnv(env, 'AIRDROP_LOG_BLOCK_RANGE', 2000)),
  };
}

export function loadSignerServicePolicyConfig(
  env: Record<string, string | undefined>,
): AirdropPolicyConfig {
  const policy = loadAirdropPolicyConfig(env);
  if (policy.signerProvider === 'signer-service') {
    throw new AirdropConfigError(
      'Signer Service cannot use AIRDROP_SIGNER_PROVIDER=signer-service',
    );
  }
  if (env.NODE_ENV === 'production' && policy.signerProvider !== 'aws-kms') {
    throw new AirdropConfigError(
      'production Signer Service requires AIRDROP_SIGNER_PROVIDER=aws-kms',
    );
  }
  return policy;
}

export function loadAirdropConfig(env: Record<string, string | undefined>): AirdropConfig {
  const policy = loadAirdropPolicyConfig(env);
  if (env.NODE_ENV === 'production' && policy.signerProvider !== 'signer-service') {
    throw new AirdropConfigError(
      'production Airdrop API requires AIRDROP_SIGNER_PROVIDER=signer-service',
    );
  }
  const apiToken = parseRequiredEnv(env, 'AIRDROP_API_TOKEN');
  if (Buffer.byteLength(apiToken, 'utf8') < 32) {
    throw new AirdropConfigError('AIRDROP_API_TOKEN must be at least 32 bytes');
  }
  const apiPortRaw = env.AIRDROP_API_PORT?.trim() ?? String(DEFAULT_API_PORT);
  const apiPort = Number(apiPortRaw);
  if (!Number.isInteger(apiPort) || apiPort <= 0 || apiPort > 65535) {
    throw new AirdropConfigError('AIRDROP_API_PORT must be a valid port');
  }
  const apiHost = env.AIRDROP_API_HOST?.trim() || DEFAULT_API_HOST;
  if (!isLoopbackHostname(apiHost)) {
    throw new AirdropConfigError('Airdrop API must bind loopback behind a TLS reverse proxy');
  }
  const signerServiceUrlRaw = env.AIRDROP_SIGNER_SERVICE_URL?.trim();
  const signerServiceUrl =
    signerServiceUrlRaw === undefined || signerServiceUrlRaw.length === 0
      ? undefined
      : signerServiceUrlRaw.replace(/\/+$/, '');
  const signerServiceToken = env.AIRDROP_SIGNER_SERVICE_TOKEN?.trim() || undefined;
  const signerServiceTls = loadOptionalTlsClientConfig(env);
  if (policy.signerProvider === 'signer-service') {
    if (signerServiceUrl === undefined) {
      throw new AirdropConfigError(
        'AIRDROP_SIGNER_SERVICE_URL is required for AIRDROP_SIGNER_PROVIDER=signer-service',
      );
    }
    let parsedUrl: URL;
    try {
      parsedUrl = new URL(signerServiceUrl);
    } catch {
      throw new AirdropConfigError('AIRDROP_SIGNER_SERVICE_URL must be a valid URL');
    }
    if (parsedUrl.protocol !== 'http:' && parsedUrl.protocol !== 'https:') {
      throw new AirdropConfigError('AIRDROP_SIGNER_SERVICE_URL must use http or https');
    }
    if (signerServiceToken === undefined || Buffer.byteLength(signerServiceToken, 'utf8') < 32) {
      throw new AirdropConfigError(
        'AIRDROP_SIGNER_SERVICE_TOKEN must be at least 32 bytes for signer-service',
      );
    }
    if (signerServiceTls !== undefined && parsedUrl.protocol !== 'https:') {
      throw new AirdropConfigError(
        'AIRDROP_SIGNER_SERVICE_URL must use https when mTLS is configured',
      );
    }
    const allowHttpSidecar = parseBooleanEnv(
      env,
      'AIRDROP_SIGNER_SERVICE_ALLOW_HTTP_SIDECAR',
      false,
    );
    if (env.NODE_ENV === 'production') {
      if (allowHttpSidecar) {
        throw new AirdropConfigError(
          'AIRDROP_SIGNER_SERVICE_ALLOW_HTTP_SIDECAR is forbidden in production; use mTLS',
        );
      }
      if (parsedUrl.protocol !== 'https:' || signerServiceTls === undefined) {
        throw new AirdropConfigError(
          'production signer-service requires https AIRDROP_SIGNER_SERVICE_URL and mTLS client certificates',
        );
      }
    } else {
      if (parsedUrl.protocol === 'http:' && !isLoopbackHostname(parsedUrl.hostname)) {
        throw new AirdropConfigError(
          'AIRDROP_SIGNER_SERVICE_URL must use https unless it targets loopback',
        );
      }
      if (allowHttpSidecar && !isLoopbackHostname(parsedUrl.hostname)) {
        throw new AirdropConfigError(
          'AIRDROP_SIGNER_SERVICE_ALLOW_HTTP_SIDECAR only permits a loopback URL',
        );
      }
    }
  }
  const redisRestUrlRaw = env.UPSTASH_REDIS_REST_URL?.trim();
  const redisRestTokenRaw = env.UPSTASH_REDIS_REST_TOKEN?.trim();
  const hasRedisUrl = redisRestUrlRaw !== undefined && redisRestUrlRaw.length > 0;
  const hasRedisToken = redisRestTokenRaw !== undefined && redisRestTokenRaw.length > 0;
  if (hasRedisUrl !== hasRedisToken) {
    throw new AirdropConfigError(
      'UPSTASH_REDIS_REST_URL and UPSTASH_REDIS_REST_TOKEN must be set together',
    );
  }
  if (hasRedisUrl) {
    let parsedRedis: URL;
    try {
      parsedRedis = new URL(redisRestUrlRaw!);
    } catch {
      throw new AirdropConfigError('UPSTASH_REDIS_REST_URL must be a valid URL');
    }
    if (parsedRedis.protocol !== 'http:' && parsedRedis.protocol !== 'https:') {
      throw new AirdropConfigError('UPSTASH_REDIS_REST_URL must use http or https');
    }
    if (env.NODE_ENV === 'production' && parsedRedis.protocol !== 'https:') {
      throw new AirdropConfigError('production UPSTASH_REDIS_REST_URL must use https');
    }
  }
  return {
    ...policy,
    apiHost,
    apiPort,
    apiToken,
    signerServiceUrl,
    signerServiceToken,
    signerServiceTimeoutMs: parsePositiveIntEnv(env, 'AIRDROP_SIGNER_SERVICE_TIMEOUT_MS', 3_000),
    signerServiceTls,
    rateLimit: {
      windowMs: parsePositiveIntEnv(env, 'AIRDROP_RATE_WINDOW_MS', 60_000),
      globalMax: parsePositiveIntEnv(env, 'AIRDROP_RATE_GLOBAL_MAX', 600),
      perAddressMax: parsePositiveIntEnv(env, 'AIRDROP_RATE_ADDRESS_MAX', 30),
      perSolanaMax: parsePositiveIntEnv(env, 'AIRDROP_RATE_SOLANA_MAX', 30),
      reportCooldownMs: parseNonNegativeIntEnv(env, 'AIRDROP_RATE_REPORT_COOLDOWN_MS', 10_000),
      ...(hasRedisUrl ? { redisRestUrl: redisRestUrlRaw!.replace(/\/+$/, '') } : {}),
      ...(hasRedisToken ? { redisRestToken: redisRestTokenRaw! } : {}),
    },
    accountCacheMs: parseNonNegativeIntEnv(
      env,
      'AIRDROP_ACCOUNT_CACHE_MS',
      env.NODE_ENV === 'test' ? 0 : 3_000,
    ),
    maxInFlight: parsePositiveIntEnv(env, 'AIRDROP_MAX_IN_FLIGHT', 16),
  };
}
