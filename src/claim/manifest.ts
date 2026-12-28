import { createHash } from 'node:crypto';
import { existsSync, readFileSync, readdirSync } from 'node:fs';
import { join, relative, resolve, sep } from 'node:path';

import type { Hex } from 'viem';

import { isValidEvmAddress, normalizeEvmAddress } from './auth.ts';
import {
  buildMerkleRoot,
  decimalUsdToWei,
  decodeSolanaAddress,
  hashLeaf,
  parseWei,
  verifyProof,
} from './merkle.ts';

export type SnapshotImportMode = 'production' | 'fixture';

export class SnapshotValidationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'SnapshotValidationError';
  }
}

export interface EvmAllocationRow {
  account: `0x${string}`;
  amountUsd: string;
  amountWei: bigint;
  tier: string;
  primaryChain: string;
  protocols: string[];
  proof: Hex[];
  leafHash: Hex;
}

export interface SolanaAllocationRow {
  solanaAddress: string;
  solanaPubkey: Uint8Array;
  solanaPubkeyHex: Hex;
  poolId: bigint;
  amountUsd: string;
  amountWei: bigint;
  tier: string;
  protocols: string[];
  claimChain: string;
  requiresEvmBinding: boolean;
}

export interface ValidatedSnapshot {
  mode: SnapshotImportMode;
  sourceDir: string;
  manifestSha256: string;
  reviewSha256: string | null;
  summary: Record<string, unknown>;
  snapshotUtc: string;
  campaignId: bigint;
  solanaPoolId: bigint;
  tokenSymbol: string;
  decimals: number;
  merkleRoot: Hex;
  evmLeafCount: number;
  evmTotalWei: bigint;
  solanaCount: number;
  solanaTotalWei: bigint;
  allocations: EvmAllocationRow[];
  solanaAllocations: SolanaAllocationRow[];
}

function sha256Hex(buffer: Buffer): string {
  return createHash('sha256').update(buffer).digest('hex');
}

function readJsonFile(path: string): unknown {
  if (!existsSync(path)) throw new SnapshotValidationError(`missing file: ${path}`);
  try {
    return JSON.parse(readFileSync(path, 'utf8')) as unknown;
  } catch {
    throw new SnapshotValidationError(`invalid JSON: ${path}`);
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function requireString(value: unknown, label: string): string {
  if (typeof value !== 'string' || value.length === 0) {
    throw new SnapshotValidationError(`${label} must be a non-empty string`);
  }
  return value;
}

function requirePositiveInteger(value: unknown, label: string): bigint {
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value) || value <= 0) {
      throw new SnapshotValidationError(`${label} must be a positive integer`);
    }
    return BigInt(value);
  }
  if (typeof value === 'string' && /^[0-9]{1,78}$/.test(value)) {
    const parsed = BigInt(value);
    if (parsed <= 0n) throw new SnapshotValidationError(`${label} must be a positive integer`);
    return parsed;
  }
  throw new SnapshotValidationError(`${label} must be a positive integer`);
}

function requireNonNegativeBigInt(value: unknown, label: string): bigint {
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value) || value < 0) {
      throw new SnapshotValidationError(`${label} must be a non-negative integer`);
    }
    return BigInt(value);
  }
  if (typeof value === 'string' && /^[0-9]{1,78}$/.test(value)) return BigInt(value);
  throw new SnapshotValidationError(`${label} must be a non-negative integer`);
}

function weiToUsdString(amountWei: bigint): string {
  const scale = 10n ** 18n;
  const whole = amountWei / scale;
  const fraction = amountWei % scale;
  if (fraction === 0n) return whole.toString();
  const decimals = fraction.toString().padStart(18, '0').replace(/0+$/, '');
  return `${whole.toString()}.${decimals}`;
}

function listRelativeJsonFiles(globalDir: string): string[] {
  const files: string[] = [];
  const summary = join(globalDir, 'summary.json');
  if (existsSync(summary)) files.push('summary.json');
  const merkleDir = join(globalDir, 'merkle');
  for (const name of ['merkle_root.json', 'solana_evm_binding.json']) {
    if (existsSync(join(merkleDir, name))) files.push(`merkle/${name}`);
  }
  const shardsDir = join(merkleDir, 'shards');
  if (existsSync(shardsDir)) {
    for (const entry of readdirSync(shardsDir, { withFileTypes: true })) {
      if (!entry.isFile() || !entry.name.endsWith('.json')) continue;
      files.push(`merkle/shards/${entry.name}`);
    }
  }
  return files.sort();
}

function safeJoin(globalDir: string, relativePath: string): string {
  const root = resolve(globalDir);
  const full = resolve(root, relativePath);
  const rel = relative(root, full);
  if (rel.startsWith('..') || rel.includes(`..${sep}`) || rel.length === 0) {
    throw new SnapshotValidationError(`manifest file escapes global directory: ${relativePath}`);
  }
  return full;
}

export function loadValidatedSnapshot(
  globalDir: string,
  mode: SnapshotImportMode = 'production',
): ValidatedSnapshot {
  const root = resolve(globalDir);
  const manifestPath = join(root, 'merkle', 'claim_manifest.json');
  if (!existsSync(manifestPath)) {
    throw new SnapshotValidationError('missing merkle/claim_manifest.json');
  }
  const manifestBytes = readFileSync(manifestPath);
  const manifestSha256 = sha256Hex(manifestBytes);
  let manifestRaw: unknown;
  try {
    manifestRaw = JSON.parse(manifestBytes.toString('utf8')) as unknown;
  } catch {
    throw new SnapshotValidationError('merkle/claim_manifest.json is not valid JSON');
  }
  const manifest = requireRecord(manifestRaw, 'claim_manifest.json');
  if (manifest.schemaVersion !== 1) {
    throw new SnapshotValidationError('schemaVersion must be 1');
  }
  const campaignId = requirePositiveInteger(manifest.campaignId, 'campaignId');
  if (campaignId !== 1n) throw new SnapshotValidationError('campaignId must be 1');
  const solanaPoolId = requirePositiveInteger(manifest.solanaPoolId, 'solanaPoolId');
  if (solanaPoolId !== 1n) throw new SnapshotValidationError('solanaPoolId must be 1');
  const tokenSymbol = requireString(manifest.tokenSymbol, 'tokenSymbol');
  if (tokenSymbol !== 'crUUSD') throw new SnapshotValidationError('tokenSymbol must be crUUSD');
  const decimals = requirePositiveInteger(manifest.decimals, 'decimals');
  if (decimals !== 18n) throw new SnapshotValidationError('decimals must be 18');
  const merkleRootRaw = requireString(manifest.merkleRoot, 'merkleRoot');
  if (!/^0x[0-9a-fA-F]{64}$/.test(merkleRootRaw)) {
    throw new SnapshotValidationError('merkleRoot must be a bytes32 hex string');
  }
  const merkleRoot = merkleRootRaw.toLowerCase() as Hex;
  const evmLeafCount = Number(requirePositiveInteger(manifest.evmLeafCount, 'evmLeafCount'));
  const evmTotal = requireNonNegativeBigInt(manifest.evmTotalAmountWei, 'evmTotalAmountWei');
  const solanaCountRaw = requireNonNegativeBigInt(manifest.solanaCount, 'solanaCount');
  if (solanaCountRaw > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new SnapshotValidationError('solanaCount is too large');
  }
  const solanaCount = Number(solanaCountRaw);
  const solanaTotal = requireNonNegativeBigInt(
    manifest.solanaTotalAmountWei,
    'solanaTotalAmountWei',
  );

  if (!isRecord(manifest.files)) {
    throw new SnapshotValidationError('manifest.files must be an object');
  }
  const listedFiles = Object.keys(manifest.files).sort();
  const actualFiles = listRelativeJsonFiles(root);
  if (
    listedFiles.length !== actualFiles.length ||
    listedFiles.some((file, index) => file !== actualFiles[index])
  ) {
    throw new SnapshotValidationError(
      `manifest.files must exactly cover summary/root/binding/all shards (manifest=[${listedFiles.join(',')}], actual=[${actualFiles.join(',')}])`,
    );
  }
  for (const file of listedFiles) {
    const expectedHash = manifest.files[file];
    if (typeof expectedHash !== 'string' || !/^[0-9a-f]{64}$/.test(expectedHash)) {
      throw new SnapshotValidationError(`manifest.files[${file}] must be a lowercase sha256 hex`);
    }
    const bytes = readFileSync(safeJoin(root, file));
    const actualHash = sha256Hex(bytes);
    if (actualHash !== expectedHash) {
      throw new SnapshotValidationError(`sha256 mismatch for ${file}`);
    }
  }

  const summary = requireRecord(readJsonFile(join(root, 'summary.json')), 'summary.json');
  if (summary.simulation !== false && mode === 'production') {
    throw new SnapshotValidationError('production import rejects simulation=true snapshots');
  }
  if (summary.budget_closed !== true) {
    throw new SnapshotValidationError('summary.budget_closed must be true');
  }
  const summarySnapshotUtc = requireString(summary.snapshot_utc, 'summary.snapshot_utc');
  const snapshotUtc = requireString(manifest.snapshotUtc, 'snapshotUtc');
  if (summarySnapshotUtc !== snapshotUtc) {
    throw new SnapshotValidationError('summary.snapshot_utc must equal manifest.snapshotUtc');
  }
  if (!('total_allocated_usd' in summary)) {
    throw new SnapshotValidationError('summary.total_allocated_usd is required');
  }
  const totalWei = decimalUsdToWei(summary.total_allocated_usd);
  if (evmTotal + solanaTotal !== totalWei) {
    throw new SnapshotValidationError(
      'evmTotalAmountWei + solanaTotalAmountWei must equal summary.total_allocated_usd * 10^18',
    );
  }
  if (isRecord(summary.allocated_usd)) {
    const evmUsd = decimalUsdToWei(summary.allocated_usd.evm);
    const solanaUsd = decimalUsdToWei(summary.allocated_usd.solana);
    if (evmUsd !== evmTotal) {
      throw new SnapshotValidationError('summary.allocated_usd.evm must equal evmTotalAmountWei');
    }
    if (solanaUsd !== solanaTotal) {
      throw new SnapshotValidationError(
        'summary.allocated_usd.solana must equal solanaTotalAmountWei',
      );
    }
  }

  const merkleMeta = requireRecord(
    readJsonFile(join(root, 'merkle', 'merkle_root.json')),
    'merkle/merkle_root.json',
  );
  if (String(merkleMeta.merkleRoot).toLowerCase() !== merkleRoot) {
    throw new SnapshotValidationError('merkle_root.json merkleRoot mismatch');
  }
  if (requirePositiveInteger(merkleMeta.campaignId, 'merkle_root.json campaignId') !== campaignId) {
    throw new SnapshotValidationError('merkle_root.json campaignId mismatch');
  }
  if (
    requirePositiveInteger(merkleMeta.solanaPoolId, 'merkle_root.json solanaPoolId') !==
    solanaPoolId
  ) {
    throw new SnapshotValidationError('merkle_root.json solanaPoolId mismatch');
  }
  if (String(merkleMeta.tokenSymbol) !== tokenSymbol) {
    throw new SnapshotValidationError('merkle_root.json tokenSymbol mismatch');
  }
  if (requirePositiveInteger(merkleMeta.decimals, 'merkle_root.json decimals') !== decimals) {
    throw new SnapshotValidationError('merkle_root.json decimals mismatch');
  }
  if (
    requireNonNegativeBigInt(merkleMeta.leafCount, 'merkle_root.json leafCount') !==
    BigInt(evmLeafCount)
  ) {
    throw new SnapshotValidationError('merkle_root.json leafCount mismatch');
  }
  if (parseWei(merkleMeta.totalAmountWei) !== evmTotal) {
    throw new SnapshotValidationError('merkle_root.json totalAmountWei mismatch');
  }

  const shardFiles = listedFiles.filter((file) => file.startsWith('merkle/shards/'));
  if (shardFiles.length === 0) {
    throw new SnapshotValidationError('at least one shard file is required');
  }
  const allocations: EvmAllocationRow[] = [];
  const seenAccounts = new Set<string>();
  const leaves: Hex[] = [];
  let evmSum = 0n;
  for (const shardFile of shardFiles) {
    const shard = readJsonFile(safeJoin(root, shardFile));
    if (!isRecord(shard)) throw new SnapshotValidationError(`${shardFile} must be an object`);
    for (const [accountRaw, payloadRaw] of Object.entries(shard)) {
      if (!isValidEvmAddress(accountRaw)) {
        throw new SnapshotValidationError(`${shardFile}: invalid address ${accountRaw}`);
      }
      const account = normalizeEvmAddress(accountRaw);
      if (account === '0x0000000000000000000000000000000000000000') {
        throw new SnapshotValidationError(`${shardFile}: zero address allocation`);
      }
      if (seenAccounts.has(account)) {
        throw new SnapshotValidationError(`duplicate EVM address ${account}`);
      }
      seenAccounts.add(account);
      const payload = requireRecord(payloadRaw, `${shardFile}.${account}`);
      const amountWei = parseWei(payload.amountWei);
      if (amountWei <= 0n)
        throw new SnapshotValidationError(`${account}: amountWei must be positive`);
      const tier = requireString(payload.tier, `${account}.tier`);
      const primaryChain = requireString(payload.primaryChain, `${account}.primaryChain`);
      if (!['ethereum', 'bsc', 'base'].includes(primaryChain)) {
        throw new SnapshotValidationError(`${account}: invalid primaryChain ${primaryChain}`);
      }
      if (
        !Array.isArray(payload.protocols) ||
        payload.protocols.some((item) => typeof item !== 'string')
      ) {
        throw new SnapshotValidationError(`${account}: protocols must be a string array`);
      }
      if (!Array.isArray(payload.proof)) {
        throw new SnapshotValidationError(`${account}: proof must be an array`);
      }
      const proof = payload.proof.map((item) => {
        if (typeof item !== 'string' || !/^0x[0-9a-fA-F]{64}$/.test(item)) {
          throw new SnapshotValidationError(`${account}: proof element must be bytes32 hex`);
        }
        return item.toLowerCase() as Hex;
      });
      const leafHash = hashLeaf(account, amountWei);
      if (!verifyProof(proof, merkleRoot, leafHash)) {
        throw new SnapshotValidationError(`${account}: invalid Merkle proof`);
      }
      leaves.push(leafHash);
      evmSum += amountWei;
      allocations.push({
        account,
        amountUsd: weiToUsdString(amountWei),
        amountWei,
        tier,
        primaryChain,
        protocols: payload.protocols as string[],
        proof,
        leafHash,
      });
    }
  }
  if (allocations.length !== evmLeafCount) {
    throw new SnapshotValidationError('EVM allocation count does not match evmLeafCount');
  }
  if (evmSum !== evmTotal) {
    throw new SnapshotValidationError('EVM allocation sum does not match evmTotalAmountWei');
  }
  const rebuiltRoot = buildMerkleRoot(leaves);
  if (rebuiltRoot.toLowerCase() !== merkleRoot) {
    throw new SnapshotValidationError('recomputed Merkle root does not match manifest merkleRoot');
  }

  const bindingRaw = readJsonFile(join(root, 'merkle', 'solana_evm_binding.json'));
  if (!Array.isArray(bindingRaw)) {
    throw new SnapshotValidationError('solana_evm_binding.json must be an array');
  }
  const solanaAllocations: SolanaAllocationRow[] = [];
  const seenSolana = new Set<string>();
  let solanaSum = 0n;
  for (const [index, itemRaw] of bindingRaw.entries()) {
    const item = requireRecord(itemRaw, `solana_evm_binding[${index}]`);
    const solanaAddress = requireString(
      item.solanaAddress,
      `solana_evm_binding[${index}].solanaAddress`,
    );
    const decoded = decodeSolanaAddress(solanaAddress);
    if (seenSolana.has(decoded.hex)) {
      throw new SnapshotValidationError(`duplicate Solana address ${solanaAddress}`);
    }
    seenSolana.add(decoded.hex);
    if (
      requirePositiveInteger(item.poolId, `solana_evm_binding[${index}].poolId`) !== solanaPoolId
    ) {
      throw new SnapshotValidationError(`solana_evm_binding[${index}] poolId mismatch`);
    }
    const amountWei = parseWei(item.amountWei);
    if (amountWei <= 0n) {
      throw new SnapshotValidationError(`solana_evm_binding[${index}] amountWei must be positive`);
    }
    const amountUsdRaw = item.amountUsd;
    if (amountUsdRaw === undefined || amountUsdRaw === null) {
      throw new SnapshotValidationError(`solana_evm_binding[${index}] amountUsd is required`);
    }
    const amountUsd = weiToUsdString(amountWei);
    const computedWei = decimalUsdToWei(amountUsdRaw);
    if (computedWei !== amountWei) {
      throw new SnapshotValidationError(
        `solana_evm_binding[${index}] amountUsd must equal amountWei / 10^18`,
      );
    }
    if (item.claimChain !== 'ethereum') {
      throw new SnapshotValidationError(`solana_evm_binding[${index}] claimChain must be ethereum`);
    }
    if (item.requiresEvmBinding !== true) {
      throw new SnapshotValidationError(
        `solana_evm_binding[${index}] requiresEvmBinding must be true`,
      );
    }
    if (item.claimMode !== undefined && item.claimMode !== 'voucher') {
      throw new SnapshotValidationError(`solana_evm_binding[${index}] claimMode must be voucher`);
    }
    const tier = requireString(item.tier, `solana_evm_binding[${index}].tier`);
    const protocolsRaw = item.matchedProtocols ?? item.protocols ?? [];
    if (!Array.isArray(protocolsRaw) || protocolsRaw.some((value) => typeof value !== 'string')) {
      throw new SnapshotValidationError(
        `solana_evm_binding[${index}] matchedProtocols must be a string array`,
      );
    }
    solanaSum += amountWei;
    solanaAllocations.push({
      solanaAddress,
      solanaPubkey: decoded.bytes,
      solanaPubkeyHex: decoded.hex,
      poolId: solanaPoolId,
      amountUsd,
      amountWei,
      tier,
      protocols: protocolsRaw as string[],
      claimChain: 'ethereum',
      requiresEvmBinding: true,
    });
  }
  if (solanaAllocations.length !== solanaCount) {
    throw new SnapshotValidationError('Solana allocation count does not match solanaCount');
  }
  if (solanaSum !== solanaTotal) {
    throw new SnapshotValidationError('Solana allocation sum does not match solanaTotalAmountWei');
  }

  let reviewSha256: string | null = null;
  const reviewPath = join(root, 'review.json');
  if (mode === 'production') {
    if (!existsSync(reviewPath)) {
      throw new SnapshotValidationError('production import requires review.json');
    }
    const reviewBytes = readFileSync(reviewPath);
    reviewSha256 = sha256Hex(reviewBytes);
    let reviewRaw: unknown;
    try {
      reviewRaw = JSON.parse(reviewBytes.toString('utf8')) as unknown;
    } catch {
      throw new SnapshotValidationError('review.json is not valid JSON');
    }
    const review = requireRecord(reviewRaw, 'review.json');
    if (review.status !== 'review_only') {
      throw new SnapshotValidationError('review.json status must be review_only');
    }
    if (review.claim_manifest_sha256 !== manifestSha256) {
      throw new SnapshotValidationError('review.json claim_manifest_sha256 mismatch');
    }
  }

  return {
    mode,
    sourceDir: root,
    manifestSha256,
    reviewSha256,
    summary,
    snapshotUtc,
    campaignId,
    solanaPoolId,
    tokenSymbol,
    decimals: Number(decimals),
    merkleRoot,
    evmLeafCount,
    evmTotalWei: evmTotal,
    solanaCount,
    solanaTotalWei: solanaTotal,
    allocations,
    solanaAllocations,
  };
}

function requireRecord(value: unknown, label: string): Record<string, unknown> {
  if (!isRecord(value)) throw new SnapshotValidationError(`${label} must be an object`);
  return value;
}
