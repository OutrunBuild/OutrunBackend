import { timingSafeEqual } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { createServer as createHttpsServer } from 'node:https';
import type { TLSSocket } from 'node:tls';

import type { Pool } from 'pg';
import type { Logger } from 'pino';
import type { Hex } from 'viem';

import { errorMessageOf } from '../redact.ts';
import { verifyBindingProof } from './auth.ts';
import type { ChainReader, MerkleCampaignView, VoucherPoolView } from './chain.ts';
import type { EvmAddress } from './chains.ts';
import {
  ClaimConfigError,
  type ClaimChainConfig,
  type ClaimPolicyConfig,
  type ClaimVoucherPoolConfig,
} from './config.ts';
import { ClaimError } from './errors.ts';
import { normalizeRequestId } from './request-context.ts';
import {
  parseClaimSignRequest,
  signClaimRequest,
  verifySignRequestUserSignature,
  type ClaimSigner,
} from './signer.ts';
import {
  findActiveChainLease,
  findActiveSnapshot,
  findBinding,
  findClaimRecord,
  findEligibleAllocation,
  findLock,
  findSolanaAllocationByVoucherId,
  findVoucherRecord,
  type SnapshotRow,
} from './store.ts';

export const DEFAULT_SIGNER_SERVICE_HOST = '127.0.0.1';
export const DEFAULT_SIGNER_SERVICE_PORT = 4180;
export const DEFAULT_SIGNER_SERVICE_MAX_DEADLINE_SECONDS = 900;
export const DEFAULT_SIGNER_SERVICE_DB_POOL_MAX = 2;

const MAX_BODY_BYTES = 64 * 1024;

function isLoopbackHost(host: string): boolean {
  const normalized = host.trim().toLowerCase();
  return (
    normalized === 'localhost' ||
    normalized === '127.0.0.1' ||
    normalized === '::1' ||
    normalized === '[::1]'
  );
}

export interface SignerServiceTlsServerConfig {
  cert: string;
  key: string;
  ca: string;
  allowedClientCns: readonly string[];
}

export interface SignerServiceConfig {
  host: string;
  port: number;
  token: string;
  maxDeadlineSeconds: number;
  dbPoolMax: number;
  tls?: SignerServiceTlsServerConfig | undefined;
}

function parsePositiveIntEnv(
  env: Record<string, string | undefined>,
  name: string,
  fallback: number,
): number {
  const raw = env[name]?.trim();
  if (raw === undefined || raw.length === 0) return fallback;
  if (!/^[1-9][0-9]*$/.test(raw)) {
    throw new ClaimConfigError(`${name} must be a positive integer`);
  }
  const value = Number(raw);
  if (!Number.isSafeInteger(value)) {
    throw new ClaimConfigError(`${name} must be a positive integer`);
  }
  return value;
}

function parseBooleanEnv(
  env: Record<string, string | undefined>,
  name: string,
  fallback: boolean,
): boolean {
  const raw = env[name]?.trim();
  if (raw === undefined || raw.length === 0) return fallback;
  if (raw === 'true') return true;
  if (raw === 'false') return false;
  throw new ClaimConfigError(`${name} must be true or false`);
}

function loadOptionalSignerTlsServerConfig(
  env: Record<string, string | undefined>,
): SignerServiceTlsServerConfig | undefined {
  const certPath = env.SIGNER_SERVICE_TLS_CERT_PATH?.trim();
  const keyPath = env.SIGNER_SERVICE_TLS_KEY_PATH?.trim();
  const caPath = env.SIGNER_SERVICE_TLS_CA_PATH?.trim();
  const present = [certPath, keyPath, caPath].filter(
    (value) => value !== undefined && value.length > 0,
  );
  if (present.length === 0) return undefined;
  if (present.length !== 3) {
    throw new ClaimConfigError(
      'SIGNER_SERVICE_TLS_CERT_PATH, SIGNER_SERVICE_TLS_KEY_PATH, and SIGNER_SERVICE_TLS_CA_PATH must all be set together',
    );
  }
  const allowedRaw = env.SIGNER_SERVICE_TLS_ALLOWED_CLIENT_CNS?.trim() ?? '';
  const allowedClientCns =
    allowedRaw.length === 0
      ? []
      : allowedRaw
          .split(',')
          .map((item) => item.trim())
          .filter((item) => item.length > 0);
  try {
    return {
      cert: readFileSync(certPath!, 'utf8'),
      key: readFileSync(keyPath!, 'utf8'),
      ca: readFileSync(caPath!, 'utf8'),
      allowedClientCns,
    };
  } catch {
    throw new ClaimConfigError('failed to read SIGNER_SERVICE_TLS_* certificate files');
  }
}

export function loadSignerServiceConfig(
  env: Record<string, string | undefined>,
): SignerServiceConfig {
  const token = env.SIGNER_SERVICE_TOKEN?.trim() || env.CLAIM_SIGNER_SERVICE_TOKEN?.trim();
  if (token === undefined || Buffer.byteLength(token, 'utf8') < 32) {
    throw new ClaimConfigError(
      'SIGNER_SERVICE_TOKEN or CLAIM_SIGNER_SERVICE_TOKEN must be at least 32 bytes',
    );
  }
  const port = parsePositiveIntEnv(env, 'SIGNER_SERVICE_PORT', DEFAULT_SIGNER_SERVICE_PORT);
  if (port > 65535) {
    throw new ClaimConfigError('SIGNER_SERVICE_PORT must be a valid port');
  }
  const tls = loadOptionalSignerTlsServerConfig(env);
  const host = env.SIGNER_SERVICE_HOST?.trim() || DEFAULT_SIGNER_SERVICE_HOST;
  const allowHttpSidecar = parseBooleanEnv(env, 'SIGNER_SERVICE_ALLOW_HTTP_SIDECAR', false);
  if (env.NODE_ENV === 'production') {
    if (allowHttpSidecar) {
      throw new ClaimConfigError(
        'SIGNER_SERVICE_ALLOW_HTTP_SIDECAR is forbidden in production; use mTLS',
      );
    }
    if (tls === undefined) {
      throw new ClaimConfigError(
        'production Signer Service requires mTLS (SIGNER_SERVICE_TLS_CERT_PATH/KEY_PATH/CA_PATH)',
      );
    }
    if (tls.allowedClientCns.length === 0) {
      throw new ClaimConfigError(
        'production Signer Service requires SIGNER_SERVICE_TLS_ALLOWED_CLIENT_CNS',
      );
    }
  } else {
    if (tls === undefined && !isLoopbackHost(host)) {
      throw new ClaimConfigError(
        'plaintext Signer Service listener must bind loopback or configure mTLS',
      );
    }
    if (allowHttpSidecar && !isLoopbackHost(host)) {
      throw new ClaimConfigError('SIGNER_SERVICE_ALLOW_HTTP_SIDECAR only permits a loopback host');
    }
  }
  return {
    host,
    port,
    token,
    maxDeadlineSeconds: parsePositiveIntEnv(
      env,
      'SIGNER_SERVICE_MAX_DEADLINE_SECONDS',
      DEFAULT_SIGNER_SERVICE_MAX_DEADLINE_SECONDS,
    ),
    dbPoolMax: parsePositiveIntEnv(
      env,
      'SIGNER_SERVICE_DB_POOL_MAX',
      DEFAULT_SIGNER_SERVICE_DB_POOL_MAX,
    ),
    tls,
  };
}

export interface SignerServiceDeps {
  config: SignerServiceConfig;
  claimConfig: ClaimPolicyConfig;
  pool: Pool;
  evmSigner: ClaimSigner;
  voucherSigner: ClaimSigner;
  readers: Map<number, ChainReader>;
  nowSeconds?: (() => number) | undefined;
  logger?: Logger | undefined;
}

export interface SignerServiceServer {
  start(port?: number, host?: string): Promise<number>;
  close(): Promise<void>;
  forceClose(): void;
  address(): { address: string; port: number } | null;
  handler(req: IncomingMessage, res: ServerResponse): Promise<void>;
}

function tokenMatches(header: string | string[] | undefined, expected: string): boolean {
  if (typeof header !== 'string') return false;
  const prefix = 'Bearer ';
  if (!header.startsWith(prefix)) return false;
  const candidate = Buffer.from(header.slice(prefix.length), 'utf8');
  const target = Buffer.from(expected, 'utf8');
  return candidate.length === target.length && timingSafeEqual(candidate, target);
}

function sendJson(res: ServerResponse, status: number, payload: unknown, requestId?: string): void {
  const body = JSON.stringify(payload);
  res.statusCode = status;
  res.setHeader('content-type', 'application/json; charset=utf-8');
  res.setHeader('content-length', Buffer.byteLength(body));
  if (requestId !== undefined) res.setHeader('x-request-id', requestId);
  res.end(body);
}

class BodyError extends Error {}

function readBody(req: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    let rejected = false;
    req.on('data', (chunk: Buffer) => {
      if (rejected) return;
      size += chunk.length;
      if (size > MAX_BODY_BYTES) {
        rejected = true;
        reject(new BodyError('request body too large'));
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', (error) => reject(error));
  });
}

function chainForRequest(
  request: ReturnType<typeof parseClaimSignRequest>,
  claimConfig: ClaimPolicyConfig,
): ClaimPolicyConfig['chains'][number] {
  const chain = claimConfig.chains.find((candidate) => candidate.chainId === request.chainId);
  if (
    chain === undefined ||
    !chain.enabled ||
    !chain.tracked ||
    request.targetChainId !== request.chainId
  ) {
    throw new ClaimError('CHAIN_NOT_SUPPORTED', 'requested chain is not enabled');
  }
  if (request.verifyingContract !== chain.distributor || request.credit !== chain.credit) {
    throw new ClaimError('CONFIG_MISMATCH', 'request contract does not match chain configuration');
  }
  return chain;
}

function requireReader(deps: SignerServiceDeps, chainId: number): ChainReader {
  const reader = deps.readers.get(chainId);
  if (reader === undefined) {
    throw new ClaimError('RPC_UNAVAILABLE', 'requested chain reader is unavailable');
  }
  return reader;
}

function assertCampaignConfiguration(
  chain: ClaimChainConfig,
  campaign: MerkleCampaignView,
  snapshot: SnapshotRow,
  evmSignerAddress: EvmAddress,
): void {
  if (campaign.credit !== chain.credit) {
    throw new ClaimError('CONFIG_MISMATCH', 'campaign credit does not match configuration');
  }
  if (!campaign.requireSigner) {
    throw new ClaimError('CONFIG_MISMATCH', 'campaign requireSigner must be true');
  }
  if (campaign.signer !== evmSignerAddress) {
    throw new ClaimError(
      'CONFIG_MISMATCH',
      'campaign signer does not match the Signer Service identity',
    );
  }
  if (campaign.startTime !== chain.startTime || campaign.endTime !== chain.endTime) {
    throw new ClaimError('CONFIG_MISMATCH', 'campaign time window does not match configuration');
  }
  if (campaign.cap !== chain.capWei || campaign.cap !== snapshot.evmTotalWei) {
    throw new ClaimError('CONFIG_MISMATCH', 'campaign cap does not match configuration');
  }
  if (campaign.merkleRoot.toLowerCase() !== snapshot.merkleRoot.toLowerCase()) {
    throw new ClaimError('CONFIG_MISMATCH', 'campaign merkleRoot does not match active snapshot');
  }
}

function assertVoucherPoolConfiguration(
  chain: ClaimChainConfig,
  poolConfig: ClaimVoucherPoolConfig,
  voucherPool: VoucherPoolView,
  snapshot: SnapshotRow,
  voucherSignerAddress: EvmAddress,
): void {
  if (voucherPool.credit !== chain.credit) {
    throw new ClaimError('CONFIG_MISMATCH', 'VoucherPool credit does not match configuration');
  }
  if (voucherPool.signer !== voucherSignerAddress) {
    throw new ClaimError(
      'CONFIG_MISMATCH',
      'VoucherPool signer does not match the Signer Service identity',
    );
  }
  if (voucherPool.startTime !== chain.startTime || voucherPool.endTime !== chain.endTime) {
    throw new ClaimError('CONFIG_MISMATCH', 'VoucherPool time window does not match configuration');
  }
  if (voucherPool.cap !== poolConfig.capWei || voucherPool.cap !== snapshot.solanaTotalWei) {
    throw new ClaimError('CONFIG_MISMATCH', 'VoucherPool cap does not match configuration');
  }
  if (voucherPool.maxClaimAmount !== poolConfig.maxClaimAmountWei) {
    throw new ClaimError(
      'CONFIG_MISMATCH',
      'VoucherPool maxClaimAmount does not match configuration',
    );
  }
  if (poolConfig.poolId !== snapshot.solanaPoolId) {
    throw new ClaimError('CONFIG_MISMATCH', 'VoucherPool id does not match the active snapshot');
  }
}

interface SignerIdentities {
  evmAddress: EvmAddress;
  voucherAddress: EvmAddress;
}

async function validateSignerRequest(
  request: ReturnType<typeof parseClaimSignRequest>,
  deps: SignerServiceDeps,
  identities: SignerIdentities,
): Promise<void> {
  const now = (deps.nowSeconds ?? (() => Math.floor(Date.now() / 1000)))();
  if (
    request.environment !== deps.claimConfig.environment ||
    request.appDomain !== deps.claimConfig.appDomain
  ) {
    throw new ClaimError('INVALID_REQUEST', 'request domain or environment does not match');
  }
  if (request.deadline <= now) {
    throw new ClaimError('INTENT_EXPIRED', 'sign request is expired');
  }
  if (request.deadline > now + deps.config.maxDeadlineSeconds) {
    throw new ClaimError('INVALID_REQUEST', 'sign request deadline is too far in the future');
  }
  const chain = chainForRequest(request, deps.claimConfig);
  if (!(await verifySignRequestUserSignature(request))) {
    throw new ClaimError('INVALID_SIGNATURE', 'user signature does not match sign request');
  }

  const snapshot = await findActiveSnapshot(
    deps.pool,
    deps.claimConfig.environment,
    deps.claimConfig.campaignId,
  );
  if (snapshot === null) {
    throw new ClaimError('SNAPSHOT_NOT_ACTIVE', 'active snapshot is unavailable');
  }

  if (request.kind === 'merkle') {
    if (BigInt(request.campaignId) !== deps.claimConfig.campaignId) {
      throw new ClaimError('CHAIN_NOT_SUPPORTED', 'campaignId does not match configuration');
    }
    const allocation = await findEligibleAllocation(
      deps.pool,
      deps.claimConfig.environment,
      deps.claimConfig.campaignId,
      request.account,
    );
    if (allocation === null) {
      throw new ClaimError('ELIGIBILITY_NOT_FOUND', 'account is not eligible');
    }
    const lock = await findLock(
      deps.pool,
      deps.claimConfig.environment,
      deps.claimConfig.campaignId,
      request.account,
    );
    if (lock !== null) {
      if (lock.targetChainId !== request.chainId) {
        throw new ClaimError('CHAIN_LOCK_CONFLICT', 'account is locked to another chain');
      }
    } else {
      const lease = await findActiveChainLease(
        deps.pool,
        deps.claimConfig.environment,
        deps.claimConfig.campaignId,
        request.account,
        now,
      );
      if (
        lease === null ||
        lease.targetChainId !== request.chainId ||
        lease.nonce !== request.nonce.toLowerCase() ||
        lease.deadline !== request.deadline
      ) {
        throw new ClaimError(
          'CHAIN_LOCK_CONFLICT',
          'account has no matching chain lock or active lease for this request',
        );
      }
    }
    if (
      (await findClaimRecord(
        deps.pool,
        deps.claimConfig.environment,
        deps.claimConfig.campaignId,
        request.account,
      )) !== null
    ) {
      throw new ClaimError('ALREADY_CLAIMED', 'account already has a claim record');
    }
    const reader = requireReader(deps, chain.chainId);
    let campaign: MerkleCampaignView | null;
    let distributorPaused: boolean;
    try {
      [campaign, distributorPaused] = await Promise.all([
        reader.readCampaign(deps.claimConfig.campaignId),
        reader.readDistributorPaused(),
      ]);
    } catch {
      throw new ClaimError('RPC_UNAVAILABLE', 'failed to read campaign state');
    }
    if (campaign === null) {
      throw new ClaimError('CONFIG_MISMATCH', 'MerkleCampaign is missing on chain');
    }
    assertCampaignConfiguration(chain, campaign, snapshot, identities.evmAddress);
    if (distributorPaused || campaign.paused) {
      throw new ClaimError('CAMPAIGN_PAUSED', 'campaign is paused');
    }
    if (campaign.startTime !== 0 && now < campaign.startTime) {
      throw new ClaimError('CAMPAIGN_NOT_ACTIVE', 'campaign has not started');
    }
    if (campaign.endTime !== 0 && now > campaign.endTime) {
      throw new ClaimError('CAMPAIGN_NOT_ACTIVE', 'campaign has ended');
    }
    if (campaign.minted + allocation.amountWei > campaign.cap) {
      throw new ClaimError('CAMPAIGN_NOT_ACTIVE', 'campaign cap exhausted');
    }
    for (const tracked of deps.claimConfig.chains.filter((candidate) => candidate.tracked)) {
      const reader = deps.readers.get(tracked.chainId);
      if (reader === undefined) {
        throw new ClaimError('RPC_UNAVAILABLE', 'tracked chain reader is unavailable');
      }
      let claimed: bigint;
      try {
        claimed = await reader.readClaimed(deps.claimConfig.campaignId, request.account);
      } catch {
        throw new ClaimError('RPC_UNAVAILABLE', 'failed to read claimed state');
      }
      if (claimed > 0n) {
        throw new ClaimError('ALREADY_CLAIMED', 'account is already claimed on a tracked chain');
      }
    }
    return;
  }

  if (BigInt(request.poolId) !== deps.claimConfig.poolId) {
    throw new ClaimError('CHAIN_NOT_SUPPORTED', 'poolId does not match configuration');
  }
  if (
    chain.voucherPool === undefined ||
    chain.voucherPool.claimChainId !== request.targetChainId ||
    snapshot.solanaPoolId !== deps.claimConfig.poolId
  ) {
    throw new ClaimError('CHAIN_NOT_SUPPORTED', 'voucher pool is not configured for this chain');
  }
  const poolConfig = chain.voucherPool;
  const allocation = await findSolanaAllocationByVoucherId(
    deps.pool,
    deps.claimConfig.environment,
    deps.claimConfig.poolId,
    request.voucherId,
  );
  if (allocation === null) {
    throw new ClaimError('VOUCHER_NOT_FOUND', 'voucher allocation is unavailable');
  }
  if (allocation.amountWei.toString() !== request.amount) {
    throw new ClaimError('INVALID_REQUEST', 'voucher amount does not match allocation');
  }
  const solanaPubkey = Buffer.from(allocation.solanaPubkeyHex.slice(2), 'hex');
  const binding = await findBinding(
    deps.pool,
    deps.claimConfig.environment,
    deps.claimConfig.poolId,
    solanaPubkey,
  );
  if (binding === null) {
    throw new ClaimError('SOLANA_BINDING_NOT_FOUND', 'Solana address is not bound');
  }
  if (binding.evmAddress !== request.account) {
    throw new ClaimError('SOLANA_BINDING_CONFLICT', 'voucher is bound to another EVM address');
  }
  if (
    binding.appDomain !== request.appDomain ||
    binding.targetChainId !== request.targetChainId ||
    binding.nonce === null ||
    binding.deadline === null ||
    binding.evmSignature === null ||
    binding.solanaSignature === null ||
    !(await verifyBindingProof(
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
      solanaPubkey,
    ))
  ) {
    throw new ClaimError('CONFIG_MISMATCH', 'stored Solana binding proof is invalid');
  }
  if (
    (await findVoucherRecord(
      deps.pool,
      deps.claimConfig.environment,
      deps.claimConfig.poolId,
      request.voucherId,
    )) !== null
  ) {
    throw new ClaimError('VOUCHER_ALREADY_USED', 'voucher already has a claim record');
  }
  const reader = requireReader(deps, request.chainId);
  let voucherPool: VoucherPoolView | null;
  let distributorPaused: boolean;
  try {
    [voucherPool, distributorPaused] = await Promise.all([
      reader.readVoucherPool(poolConfig.poolId),
      reader.readDistributorPaused(),
    ]);
  } catch {
    throw new ClaimError('RPC_UNAVAILABLE', 'failed to read VoucherPool state');
  }
  if (voucherPool === null) {
    throw new ClaimError('CONFIG_MISMATCH', 'VoucherPool is missing on chain');
  }
  assertVoucherPoolConfiguration(
    chain,
    poolConfig,
    voucherPool,
    snapshot,
    identities.voucherAddress,
  );
  if (distributorPaused || voucherPool.paused) {
    throw new ClaimError('VOUCHER_POOL_PAUSED', 'voucher pool is paused');
  }
  if (voucherPool.startTime !== 0 && now < voucherPool.startTime) {
    throw new ClaimError('CAMPAIGN_NOT_ACTIVE', 'voucher pool has not started');
  }
  if (voucherPool.endTime !== 0 && now > voucherPool.endTime) {
    throw new ClaimError('CAMPAIGN_NOT_ACTIVE', 'voucher pool has ended');
  }
  if (allocation.amountWei > voucherPool.maxClaimAmount) {
    throw new ClaimError('CHAIN_NOT_SUPPORTED', 'voucher amount exceeds maxClaimAmount');
  }
  if (voucherPool.minted + allocation.amountWei > voucherPool.cap) {
    throw new ClaimError('CAMPAIGN_NOT_ACTIVE', 'voucher pool cap exhausted');
  }
  let used: boolean;
  try {
    used = await reader.readUsedVoucher(deps.claimConfig.poolId, request.voucherId);
  } catch {
    throw new ClaimError('RPC_UNAVAILABLE', 'failed to read voucher state');
  }
  if (used) {
    throw new ClaimError('VOUCHER_ALREADY_USED', 'voucher is already used on chain');
  }
}

async function signerIdentities(deps: SignerServiceDeps): Promise<SignerIdentities> {
  const [evmAddress, voucherAddress] = await Promise.all([
    deps.evmSigner.getAddress(),
    deps.voucherSigner.getAddress(),
  ]);
  if (evmAddress === voucherAddress) {
    throw new ClaimError('CONFIG_MISMATCH', 'EVM and voucher signers must be distinct');
  }
  if (
    deps.claimConfig.expectedEvmSignerAddress !== undefined &&
    evmAddress !== deps.claimConfig.expectedEvmSignerAddress
  ) {
    throw new ClaimError('CONFIG_MISMATCH', 'EVM signer does not match the expected address');
  }
  if (
    deps.claimConfig.expectedVoucherSignerAddress !== undefined &&
    voucherAddress !== deps.claimConfig.expectedVoucherSignerAddress
  ) {
    throw new ClaimError('CONFIG_MISMATCH', 'voucher signer does not match the expected address');
  }
  return { evmAddress, voucherAddress };
}

export function createSignerServiceServer(deps: SignerServiceDeps): SignerServiceServer {
  const log = deps.logger;
  const handle = async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
    const requestId = normalizeRequestId(req.headers['x-request-id']);
    const startedAt = Date.now();
    const requestUrl = new URL(req.url ?? '/', 'http://signer-service');
    let status = 500;
    let errorCode: string | null = null;
    let action: string | null = null;
    let actor: string | null = null;
    let chainId: number | null = null;
    let clientCn: string | null = null;
    const respond = (statusCode: number, payload: unknown): void => {
      status = statusCode;
      if (payload !== null && typeof payload === 'object' && 'error' in payload) {
        const error = (payload as { error?: { code?: unknown } }).error;
        errorCode = typeof error?.code === 'string' ? error.code : null;
      }
      sendJson(res, statusCode, payload, requestId);
    };
    try {
      if (deps.config.tls !== undefined) {
        const tlsSocket = req.socket as TLSSocket;
        const peer =
          typeof tlsSocket.getPeerCertificate === 'function'
            ? tlsSocket.getPeerCertificate()
            : undefined;
        const rawCn = peer?.subject?.CN;
        clientCn =
          typeof rawCn === 'string' ? rawCn : Array.isArray(rawCn) ? (rawCn[0] ?? null) : null;
        if (
          deps.config.tls.allowedClientCns.length > 0 &&
          (clientCn === null || !deps.config.tls.allowedClientCns.includes(clientCn))
        ) {
          respond(403, {
            error: { code: 'UNAUTHORIZED', message: 'client certificate CN is not allowed' },
          });
          return;
        }
      }
      if (!tokenMatches(req.headers.authorization, deps.config.token)) {
        respond(401, {
          error: { code: 'UNAUTHORIZED', message: 'signer service authorization required' },
        });
        return;
      }
      if (req.method === 'GET' && requestUrl.pathname === '/v1/identities') {
        action = 'identities';
        try {
          const { evmAddress, voucherAddress } = await signerIdentities(deps);
          respond(200, { evmAddress, voucherAddress });
        } catch (error) {
          if (error instanceof ClaimError) {
            respond(error.status, { error: { code: error.code, message: error.message } });
            return;
          }
          throw error;
        }
        return;
      }
      if (req.method === 'POST' && requestUrl.pathname === '/v1/sign') {
        let raw: string;
        try {
          raw = await readBody(req);
        } catch (error) {
          if (error instanceof BodyError) {
            respond(400, {
              error: { code: 'INVALID_REQUEST', message: 'request body is too large' },
            });
            return;
          }
          throw error;
        }
        let parsed: unknown;
        try {
          parsed = JSON.parse(raw) as unknown;
        } catch {
          respond(400, {
            error: { code: 'INVALID_REQUEST', message: 'request body is not valid JSON' },
          });
          return;
        }
        if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
          respond(400, {
            error: { code: 'INVALID_REQUEST', message: 'request object is required' },
          });
          return;
        }
        try {
          const identities = await signerIdentities(deps);
          const request = parseClaimSignRequest((parsed as { request?: unknown }).request);
          action = request.kind === 'merkle' ? 'sign_merkle' : 'sign_voucher';
          await validateSignerRequest(request, deps, identities);
          actor = request.account;
          chainId = request.chainId;
          const signer = request.kind === 'merkle' ? deps.evmSigner : deps.voucherSigner;
          const signature = await signClaimRequest(signer, request);
          log?.info(
            {
              requestId,
              action,
              chainId,
              actor,
              clientCn,
              status: 200,
            },
            'signer service signed request',
          );
          respond(200, { signature });
        } catch (error) {
          if (error instanceof ClaimError) {
            respond(error.status, { error: { code: error.code, message: error.message } });
            return;
          }
          throw error;
        }
        return;
      }
      respond(404, {
        error: { code: 'NOT_FOUND', message: 'signer service route not found' },
      });
    } catch (error) {
      log?.error({ error: errorMessageOf(error) }, 'signer service request failed');
      if (!res.headersSent) {
        respond(503, {
          error: { code: 'SIGNER_UNAVAILABLE', message: 'signer service request failed' },
        });
      } else {
        res.destroy();
      }
    } finally {
      log?.info(
        {
          requestId,
          method: req.method ?? null,
          path: requestUrl.pathname,
          action,
          actor,
          chainId,
          clientCn,
          status,
          errorCode,
          durationMs: Date.now() - startedAt,
        },
        'signer service request',
      );
    }
  };

  const listener = (req: IncomingMessage, res: ServerResponse): void => {
    void handle(req, res).catch((error: unknown) => {
      log?.error({ error: errorMessageOf(error) }, 'signer service request failed');
      if (!res.headersSent) {
        sendJson(res, 503, {
          error: { code: 'SIGNER_UNAVAILABLE', message: 'signer service request failed' },
        });
      } else {
        res.destroy();
      }
    });
  };

  const server =
    deps.config.tls !== undefined
      ? createHttpsServer(
          {
            cert: deps.config.tls.cert,
            key: deps.config.tls.key,
            ca: deps.config.tls.ca,
            requestCert: true,
            rejectUnauthorized: true,
            minVersion: 'TLSv1.3',
          },
          listener,
        )
      : createServer(listener);
  server.requestTimeout = 15_000;
  server.headersTimeout = 10_000;
  server.keepAliveTimeout = 5_000;

  return {
    async start(port = deps.config.port, host = deps.config.host) {
      await new Promise<void>((resolve, reject) => {
        const onError = (error: Error): void => {
          server.off('listening', onListening);
          reject(error);
        };
        const onListening = (): void => {
          server.off('error', onError);
          resolve();
        };
        server.once('error', onError);
        server.once('listening', onListening);
        server.listen(port, host);
      });
      const address = server.address();
      if (address === null || typeof address === 'string') {
        throw new Error('signer service did not bind to a TCP address');
      }
      return address.port;
    },
    async close() {
      await new Promise<void>((resolve, reject) => {
        server.close((error) => {
          if (error !== undefined) reject(error);
          else resolve();
        });
      });
    },
    forceClose() {
      server.closeAllConnections();
    },
    address() {
      const address = server.address();
      if (address === null || typeof address === 'string') return null;
      return { address: address.address, port: address.port };
    },
    handler: handle,
  };
}
