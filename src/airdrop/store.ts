import { resolve } from 'node:path';

import type { Pool, PoolClient } from 'pg';
import type { Hex } from 'viem';

import type { EvmAddress } from './chains.ts';
import { AirdropError } from './errors.ts';
import type { EvmAllocationRow, SolanaAllocationRow, ValidatedSnapshot } from './manifest.ts';
import { voucherIdFor } from './merkle.ts';

export interface SnapshotRow {
  id: number;
  environment: string;
  campaignId: bigint;
  solanaPoolId: bigint;
  snapshotUtc: string;
  manifestSha256: string;
  reviewSha256: string | null;
  merkleRoot: Hex;
  evmLeafCount: number;
  evmTotalWei: bigint;
  solanaCount: number;
  solanaTotalWei: bigint;
  sourceDir: string;
  allocationSha256: unknown;
  active: boolean;
  approvedBy: string | null;
  approvalRef: string | null;
  approvedAt: string | null;
  createdAt: string;
}

interface AllocationRecord extends EvmAllocationRow {
  environment: string;
  campaignId: bigint;
}

export interface SolanaAllocationRecord extends SolanaAllocationRow {
  environment: string;
}

export interface ChainLockRecord {
  environment: string;
  campaignId: bigint;
  account: EvmAddress;
  targetChainId: number;
  lockedAt: string;
}

interface ChainLeaseRecord {
  environment: string;
  campaignId: bigint;
  account: EvmAddress;
  targetChainId: number;
  nonce: string;
  deadline: number;
  expiresAt: string;
  createdAt: string;
}

interface SyncStateRecord {
  finalizedBlock: bigint;
  finalizedBlockHash: Hex | null;
}

interface FinalizedCheckpointRecord {
  finalizedBlock: bigint;
  finalizedBlockHash: Hex;
}

interface ActiveClaimAnchor {
  campaignId: bigint;
  account: EvmAddress;
  txHash: Hex;
  blockNumber: bigint;
  blockHash: Hex | null;
}

interface ActiveVoucherAnchor {
  poolId: bigint;
  voucherId: Hex;
  txHash: Hex;
  blockNumber: bigint;
  blockHash: Hex | null;
}

export interface BindingRecord {
  environment: string;
  poolId: bigint;
  solanaPubkeyHex: Hex;
  solanaAddress: string;
  evmAddress: EvmAddress;
  appDomain: string | null;
  targetChainId: number | null;
  nonce: string | null;
  deadline: number | null;
  evmSignature: Hex | null;
  solanaSignature: Hex | null;
  createdAt: string;
}

interface ClaimRecord {
  environment: string;
  campaignId: bigint;
  account: EvmAddress;
  chainId: number;
  amountWei: bigint;
  txHash: Hex;
  blockNumber: bigint;
  blockHash: Hex | null;
  logIndex: number | null;
  claimedAt: string;
  orphanedAt: string | null;
}

export interface AccountClaimState {
  snapshot: {
    snapshotUtc: string;
    merkleRoot: Hex;
    evmTotalWei: bigint;
    solanaPoolId: bigint;
    solanaTotalWei: bigint;
  } | null;
  allocation: {
    amountUsd: string;
    amountWei: bigint;
    tier: string;
    primaryChain: string;
    protocols: string[];
  } | null;
  lock: { targetChainId: number; lockedAt: string } | null;
  claimRecord: { chainId: number; txHash: Hex; amountWei: bigint; blockNumber: bigint } | null;
}

interface VoucherRecord {
  environment: string;
  poolId: bigint;
  voucherId: Hex;
  evmAddress: EvmAddress;
  solanaPubkeyHex: Hex;
  amountWei: bigint;
  txHash: Hex;
  blockNumber: bigint;
  blockHash: Hex | null;
  logIndex: number | null;
  claimedAt: string;
  orphanedAt: string | null;
}

interface IntentRecord {
  id: number;
  environment: string;
  action: 'merkle_authorize' | 'solana_bind' | 'voucher_authorize';
  actor: EvmAddress;
  nonce: string;
  requestHash: string;
  snapshotId: number;
  manifestSha256: string;
  deadline: number;
  responseJson: unknown;
  createdAt: string;
}

type Queryable = Pool | PoolClient;

function toIso(value: unknown): string {
  if (value instanceof Date) return value.toISOString();
  return String(value);
}

function toBytesHex(value: unknown): Hex {
  if (value instanceof Uint8Array) return `0x${Buffer.from(value).toString('hex')}` as Hex;
  if (typeof value === 'string') {
    return (value.startsWith('0x') ? value : `0x${value}`).toLowerCase() as Hex;
  }
  throw new Error('invalid bytea value');
}

function mapSnapshot(row: Record<string, unknown>): SnapshotRow {
  return {
    id: Number(row.id),
    environment: String(row.environment),
    campaignId: BigInt(String(row.campaign_id)),
    solanaPoolId: BigInt(String(row.solana_pool_id)),
    snapshotUtc: toIso(row.snapshot_utc),
    manifestSha256: String(row.manifest_sha256),
    reviewSha256: row.review_sha256 === null ? null : String(row.review_sha256),
    merkleRoot: String(row.merkle_root).toLowerCase() as Hex,
    evmLeafCount: Number(row.evm_leaf_count),
    evmTotalWei: BigInt(String(row.evm_total_wei)),
    solanaCount: Number(row.solana_count),
    solanaTotalWei: BigInt(String(row.solana_total_wei)),
    sourceDir: String(row.source_dir),
    allocationSha256: row.allocation_sha256,
    active: Boolean(row.active),
    approvedBy: row.approved_by === null ? null : String(row.approved_by),
    approvalRef: row.approval_ref === null ? null : String(row.approval_ref),
    approvedAt: row.approved_at === null ? null : toIso(row.approved_at),
    createdAt: toIso(row.created_at),
  };
}

function mapAllocation(row: Record<string, unknown>): AllocationRecord {
  return {
    environment: String(row.environment),
    campaignId: BigInt(String(row.campaign_id)),
    account: String(row.account).toLowerCase() as EvmAddress,
    amountUsd: String(row.amount_usd),
    amountWei: BigInt(String(row.amount_wei)),
    tier: String(row.tier),
    primaryChain: String(row.primary_chain),
    protocols: (row.protocols as string[] | null) ?? [],
    proof: ((row.proof as string[] | null) ?? []).map((item) => item.toLowerCase() as Hex),
    leafHash: String(row.leaf_hash).toLowerCase() as Hex,
  };
}

function mapSolanaAllocation(row: Record<string, unknown>): SolanaAllocationRecord {
  return {
    environment: String(row.environment),
    solanaAddress: String(row.solana_address),
    solanaPubkey: row.solana_pubkey as Uint8Array,
    solanaPubkeyHex: toBytesHex(row.solana_pubkey),
    amountUsd: String(row.amount_usd),
    amountWei: BigInt(String(row.amount_wei)),
    tier: String(row.tier),
    protocols: (row.protocols as string[] | null) ?? [],
  };
}

function mapLock(row: Record<string, unknown>): ChainLockRecord {
  return {
    environment: String(row.environment),
    campaignId: BigInt(String(row.campaign_id)),
    account: String(row.account).toLowerCase() as EvmAddress,
    targetChainId: Number(row.target_chain_id),
    lockedAt: toIso(row.locked_at),
  };
}

function mapLease(row: Record<string, unknown>): ChainLeaseRecord {
  return {
    environment: String(row.environment),
    campaignId: BigInt(String(row.campaign_id)),
    account: String(row.account).toLowerCase() as EvmAddress,
    targetChainId: Number(row.target_chain_id),
    nonce: String(row.nonce).toLowerCase(),
    deadline: Number(row.deadline),
    expiresAt: toIso(row.expires_at),
    createdAt: toIso(row.created_at),
  };
}

function mapBinding(row: Record<string, unknown>): BindingRecord {
  return {
    environment: String(row.environment),
    poolId: BigInt(String(row.pool_id)),
    solanaPubkeyHex: toBytesHex(row.solana_pubkey),
    solanaAddress: String(row.base58_address),
    evmAddress: String(row.evm_address).toLowerCase() as EvmAddress,
    appDomain:
      row.app_domain === null || row.app_domain === undefined ? null : String(row.app_domain),
    targetChainId:
      row.target_chain_id === null || row.target_chain_id === undefined
        ? null
        : Number(row.target_chain_id),
    nonce: row.nonce === null || row.nonce === undefined ? null : String(row.nonce).toLowerCase(),
    deadline: row.deadline === null || row.deadline === undefined ? null : Number(row.deadline),
    evmSignature:
      row.evm_signature === null || row.evm_signature === undefined
        ? null
        : (String(row.evm_signature).toLowerCase() as Hex),
    solanaSignature:
      row.solana_signature === null || row.solana_signature === undefined
        ? null
        : (String(row.solana_signature).toLowerCase() as Hex),
    createdAt: toIso(row.created_at),
  };
}

function mapClaimRecord(row: Record<string, unknown>): ClaimRecord {
  return {
    environment: String(row.environment),
    campaignId: BigInt(String(row.campaign_id)),
    account: String(row.account).toLowerCase() as EvmAddress,
    chainId: Number(row.chain_id),
    amountWei: BigInt(String(row.amount_wei)),
    txHash: String(row.tx_hash).toLowerCase() as Hex,
    blockNumber: BigInt(String(row.block_number)),
    blockHash:
      row.block_hash === null || row.block_hash === undefined
        ? null
        : (String(row.block_hash).toLowerCase() as Hex),
    logIndex: row.log_index === null || row.log_index === undefined ? null : Number(row.log_index),
    claimedAt: toIso(row.claimed_at),
    orphanedAt:
      row.orphaned_at === null || row.orphaned_at === undefined ? null : toIso(row.orphaned_at),
  };
}

function mapVoucherRecord(row: Record<string, unknown>): VoucherRecord {
  return {
    environment: String(row.environment),
    poolId: BigInt(String(row.pool_id)),
    voucherId: String(row.voucher_id).toLowerCase() as Hex,
    evmAddress: String(row.evm_address).toLowerCase() as EvmAddress,
    solanaPubkeyHex: toBytesHex(row.solana_pubkey),
    amountWei: BigInt(String(row.amount_wei)),
    txHash: String(row.tx_hash).toLowerCase() as Hex,
    blockNumber: BigInt(String(row.block_number)),
    blockHash:
      row.block_hash === null || row.block_hash === undefined
        ? null
        : (String(row.block_hash).toLowerCase() as Hex),
    logIndex: row.log_index === null || row.log_index === undefined ? null : Number(row.log_index),
    claimedAt: toIso(row.claimed_at),
    orphanedAt:
      row.orphaned_at === null || row.orphaned_at === undefined ? null : toIso(row.orphaned_at),
  };
}

function mapSyncState(row: Record<string, unknown>): SyncStateRecord {
  return {
    finalizedBlock: BigInt(String(row.finalized_block)),
    finalizedBlockHash:
      row.finalized_block_hash === null
        ? null
        : (String(row.finalized_block_hash).toLowerCase() as Hex),
  };
}

function mapFinalizedCheckpoint(row: Record<string, unknown>): FinalizedCheckpointRecord {
  return {
    finalizedBlock: BigInt(String(row.block_number)),
    finalizedBlockHash: String(row.block_hash).toLowerCase() as Hex,
  };
}

function mapIntent(row: Record<string, unknown>): IntentRecord {
  return {
    id: Number(row.id),
    environment: String(row.environment),
    action: String(row.action) as IntentRecord['action'],
    actor: String(row.actor).toLowerCase() as EvmAddress,
    nonce: String(row.nonce).toLowerCase(),
    requestHash: String(row.request_hash),
    snapshotId: Number(row.snapshot_id),
    manifestSha256: String(row.manifest_sha256),
    deadline: Number(row.deadline),
    responseJson: row.response_json,
    createdAt: toIso(row.created_at),
  };
}

async function insertAllocations(
  client: PoolClient,
  environment: string,
  snapshot: ValidatedSnapshot,
): Promise<void> {
  const evmBatchSize = 1000;
  for (let offset = 0; offset < snapshot.allocations.length; offset += evmBatchSize) {
    const batch = snapshot.allocations.slice(offset, offset + evmBatchSize).map((row) => ({
      account: row.account,
      amount_usd: row.amountUsd,
      amount_wei: row.amountWei.toString(),
      tier: row.tier,
      primary_chain: row.primaryChain,
      protocols: row.protocols,
      proof: row.proof,
      leaf_hash: row.leafHash,
    }));
    await client.query(
      `INSERT INTO airdrop_evm_allocation
         (environment, campaign_id, account, amount_usd, amount_wei, tier, primary_chain, protocols, proof, leaf_hash)
       SELECT $1, $2::numeric, x.account, x.amount_usd, x.amount_wei::numeric, x.tier,
              x.primary_chain, x.protocols, x.proof, x.leaf_hash
       FROM jsonb_to_recordset($3::jsonb) AS x(
         account text, amount_usd text, amount_wei text, tier text, primary_chain text,
         protocols text[], proof text[], leaf_hash text
       )`,
      [environment, snapshot.campaignId.toString(), JSON.stringify(batch)],
    );
  }
  const solanaBatchSize = 1000;
  for (let offset = 0; offset < snapshot.solanaAllocations.length; offset += solanaBatchSize) {
    const batch = snapshot.solanaAllocations.slice(offset, offset + solanaBatchSize).map((row) => ({
      solana_pubkey_hex: row.solanaPubkeyHex.slice(2),
      solana_address: row.solanaAddress,
      voucher_id: voucherIdFor(snapshot.solanaPoolId, row.solanaPubkeyHex),
      amount_usd: row.amountUsd,
      amount_wei: row.amountWei.toString(),
      tier: row.tier,
      protocols: row.protocols,
    }));
    await client.query(
      `INSERT INTO airdrop_solana_allocation
         (environment, pool_id, solana_pubkey, solana_address, voucher_id, amount_usd, amount_wei, tier, protocols)
       SELECT $1, $2::numeric, decode(x.solana_pubkey_hex, 'hex'), x.solana_address, x.voucher_id,
              x.amount_usd, x.amount_wei::numeric, x.tier, x.protocols
       FROM jsonb_to_recordset($3::jsonb) AS x(
         solana_pubkey_hex text, solana_address text, voucher_id text, amount_usd text, amount_wei text,
         tier text, protocols text[]
       )`,
      [environment, snapshot.solanaPoolId.toString(), JSON.stringify(batch)],
    );
  }
}

interface ImportResult {
  snapshotId: number;
  created: boolean;
  active: boolean;
}

interface DependentStateCounts {
  counts: Record<string, string>;
  total: bigint;
}

async function countDependentState(
  db: Queryable,
  environment: string,
  campaignId: bigint,
): Promise<DependentStateCounts> {
  const { rows } = await db.query(
    `SELECT
       (SELECT count(*) FROM airdrop_chain_lock WHERE environment = $1 AND campaign_id = $2::numeric) AS chain_locks,
       (SELECT count(*) FROM airdrop_chain_lease WHERE environment = $1 AND campaign_id = $2::numeric AND expires_at > now()) AS chain_leases,
       (SELECT count(*) FROM airdrop_intent WHERE environment = $1) AS intents,
       (SELECT count(*) FROM airdrop_authorization WHERE environment = $1) AS authorizations,
       (SELECT count(*) FROM airdrop_record WHERE environment = $1 AND campaign_id = $2::numeric) AS claims,
       (SELECT count(*) FROM solana_binding WHERE environment = $1) AS bindings,
       (SELECT count(*) FROM voucher_record WHERE environment = $1) AS vouchers`,
    [environment, campaignId.toString()],
  );
  const counts = rows[0] as Record<string, string>;
  const total = Object.values(counts).reduce((sum, value) => sum + BigInt(value), 0n);
  return { counts, total };
}

export async function importValidatedSnapshot(
  pool: Pool,
  environment: string,
  snapshot: ValidatedSnapshot,
  options: { activate: boolean; approvedBy?: string; approvalRef?: string },
): Promise<ImportResult> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const existing = await client.query(
      `SELECT * FROM airdrop_snapshot
       WHERE environment = $1 AND campaign_id = $2::numeric
       FOR UPDATE`,
      [environment, snapshot.campaignId.toString()],
    );
    if (existing.rows.length > 0) {
      const row = mapSnapshot(existing.rows[0] as Record<string, unknown>);
      if (row.manifestSha256 === snapshot.manifestSha256) {
        if (options.activate && !row.active) {
          if (options.approvedBy === undefined && snapshot.mode === 'production') {
            throw new AirdropError('INVALID_REQUEST', 'explicit approvedBy is required', {}, 400);
          }
          const dependent = await countDependentState(client, environment, snapshot.campaignId);
          if (dependent.total > 0n) {
            throw new AirdropError(
              'INVALID_REQUEST',
              'cannot activate a snapshot after claim state exists',
              { counts: dependent.counts },
              409,
            );
          }
          const updated = await client.query(
            `UPDATE airdrop_snapshot
             SET active = true, approved_by = $1, approval_ref = $2, approved_at = now()
             WHERE id = $3
             RETURNING *`,
            [options.approvedBy ?? null, options.approvalRef ?? null, row.id],
          );
          await client.query('COMMIT');
          return {
            snapshotId: row.id,
            created: false,
            active: Boolean((updated.rows[0] as { active: boolean }).active),
          };
        }
        await client.query('COMMIT');
        return { snapshotId: row.id, created: false, active: row.active };
      }
      if (resolve(row.sourceDir) === resolve(snapshot.sourceDir)) {
        throw new AirdropError(
          'INVALID_REQUEST',
          'snapshot for this environment and campaign already exists with different content',
          { snapshotId: row.id },
          409,
        );
      }
      if (row.active) {
        throw new AirdropError(
          'INVALID_REQUEST',
          'snapshot for this environment and campaign already exists with different content',
          { snapshotId: row.id },
          409,
        );
      }
      const dependent = await countDependentState(client, environment, snapshot.campaignId);
      if (dependent.total > 0n) {
        throw new AirdropError(
          'INVALID_REQUEST',
          'cannot replace a snapshot after claim state exists',
          { counts: dependent.counts },
          409,
        );
      }
      if (options.activate && options.approvedBy === undefined && snapshot.mode === 'production') {
        throw new AirdropError('INVALID_REQUEST', 'explicit approvedBy is required', {}, 400);
      }
      await client.query(
        `DELETE FROM airdrop_evm_allocation WHERE environment = $1 AND campaign_id = $2::numeric`,
        [environment, snapshot.campaignId.toString()],
      );
      await client.query(
        `DELETE FROM airdrop_solana_allocation WHERE environment = $1 AND pool_id = ANY($2::numeric[])`,
        [environment, [row.solanaPoolId.toString(), snapshot.solanaPoolId.toString()]],
      );
      const updated = await client.query(
        `UPDATE airdrop_snapshot
         SET solana_pool_id = $1::numeric, snapshot_utc = $2, manifest_sha256 = $3, review_sha256 = $4,
             merkle_root = $5, evm_leaf_count = $6, evm_total_wei = $7::numeric, solana_count = $8,
             solana_total_wei = $9::numeric, source_dir = $10, allocation_sha256 = $11::jsonb,
             active = false, approved_by = NULL, approval_ref = NULL, approved_at = NULL
         WHERE id = $12
         RETURNING *`,
        [
          snapshot.solanaPoolId.toString(),
          snapshot.snapshotUtc,
          snapshot.manifestSha256,
          snapshot.reviewSha256,
          snapshot.merkleRoot,
          snapshot.evmLeafCount,
          snapshot.evmTotalWei.toString(),
          snapshot.solanaCount,
          snapshot.solanaTotalWei.toString(),
          snapshot.sourceDir,
          JSON.stringify(snapshot.summary.allocation_sha256 ?? null),
          row.id,
        ],
      );
      await insertAllocations(client, environment, snapshot);
      let active = false;
      if (options.activate) {
        const activated = await client.query(
          `UPDATE airdrop_snapshot
           SET active = true, approved_by = $1, approval_ref = $2, approved_at = now()
           WHERE id = $3
           RETURNING active`,
          [options.approvedBy ?? null, options.approvalRef ?? null, row.id],
        );
        active = Boolean((activated.rows[0] as { active: boolean }).active);
      }
      await client.query('COMMIT');
      return {
        snapshotId: row.id,
        created: false,
        active: active || Boolean((updated.rows[0] as { active: boolean }).active),
      };
    }
    if (options.activate) {
      if (options.approvedBy === undefined && snapshot.mode === 'production') {
        throw new AirdropError('INVALID_REQUEST', 'explicit approvedBy is required', {}, 400);
      }
      const dependent = await countDependentState(client, environment, snapshot.campaignId);
      if (dependent.total > 0n) {
        throw new AirdropError(
          'INVALID_REQUEST',
          'cannot activate a snapshot after claim state exists',
          { counts: dependent.counts },
          409,
        );
      }
    }
    const inserted = await client.query(
      `INSERT INTO airdrop_snapshot
         (environment, campaign_id, solana_pool_id, snapshot_utc, manifest_sha256, review_sha256,
          merkle_root, evm_leaf_count, evm_total_wei, solana_count, solana_total_wei, source_dir,
          allocation_sha256, active, approved_by, approval_ref, approved_at)
       VALUES ($1, $2::numeric, $3::numeric, $4, $5, $6, $7, $8, $9::numeric, $10, $11::numeric,
               $12, $13::jsonb, false, NULL, NULL, NULL)
       RETURNING *`,
      [
        environment,
        snapshot.campaignId.toString(),
        snapshot.solanaPoolId.toString(),
        snapshot.snapshotUtc,
        snapshot.manifestSha256,
        snapshot.reviewSha256,
        snapshot.merkleRoot,
        snapshot.evmLeafCount,
        snapshot.evmTotalWei.toString(),
        snapshot.solanaCount,
        snapshot.solanaTotalWei.toString(),
        snapshot.sourceDir,
        JSON.stringify(snapshot.summary.allocation_sha256 ?? null),
      ],
    );
    const snapshotId = Number((inserted.rows[0] as { id: string | number }).id);
    await insertAllocations(client, environment, snapshot);
    let active = false;
    if (options.activate) {
      const activated = await client.query(
        `UPDATE airdrop_snapshot
         SET active = true, approved_by = $1, approval_ref = $2, approved_at = now()
         WHERE id = $3
         RETURNING active`,
        [options.approvedBy ?? null, options.approvalRef ?? null, snapshotId],
      );
      active = Boolean((activated.rows[0] as { active: boolean }).active);
    }
    await client.query('COMMIT');
    return { snapshotId, created: true, active };
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    client.release();
  }
}

export async function activateSnapshot(
  pool: Pool,
  input: {
    environment: string;
    campaignId: bigint;
    snapshotId?: number | undefined;
    approvedBy: string;
    approvalRef: string;
  },
): Promise<SnapshotRow> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const locked = await client.query(
      `SELECT * FROM airdrop_snapshot
       WHERE environment = $1 AND campaign_id = $2::numeric
       FOR UPDATE`,
      [input.environment, input.campaignId.toString()],
    );
    if (locked.rows.length === 0) {
      throw new AirdropError('NOT_FOUND', 'snapshot not found', {}, 404);
    }
    const row = mapSnapshot(locked.rows[0] as Record<string, unknown>);
    if (input.snapshotId !== undefined && row.id !== input.snapshotId) {
      throw new AirdropError('NOT_FOUND', 'snapshot id does not match current snapshot', {}, 404);
    }
    if (row.active) {
      await client.query('COMMIT');
      return row;
    }
    const dependent = await countDependentState(client, input.environment, input.campaignId);
    if (dependent.total > 0n) {
      throw new AirdropError(
        'INVALID_REQUEST',
        'cannot activate snapshot while claim state exists',
        { counts: dependent.counts },
        409,
      );
    }
    const updated = await client.query(
      `UPDATE airdrop_snapshot
       SET active = true, approved_by = $1, approval_ref = $2, approved_at = now()
       WHERE id = $3
       RETURNING *`,
      [input.approvedBy, input.approvalRef, row.id],
    );
    await client.query('COMMIT');
    return mapSnapshot(updated.rows[0] as Record<string, unknown>);
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    client.release();
  }
}

export async function findActiveSnapshot(
  db: Queryable,
  environment: string,
  campaignId: bigint,
): Promise<SnapshotRow | null> {
  const { rows } = await db.query(
    `SELECT * FROM airdrop_snapshot
     WHERE environment = $1 AND campaign_id = $2::numeric AND active = true`,
    [environment, campaignId.toString()],
  );
  if (rows.length === 0) return null;
  return mapSnapshot(rows[0] as Record<string, unknown>);
}

export async function findEligibleAllocation(
  db: Queryable,
  environment: string,
  campaignId: bigint,
  account: EvmAddress,
): Promise<AllocationRecord | null> {
  const { rows } = await db.query(
    `SELECT * FROM airdrop_evm_allocation
     WHERE environment = $1 AND campaign_id = $2::numeric AND account = $3`,
    [environment, campaignId.toString(), account.toLowerCase()],
  );
  if (rows.length === 0) return null;
  return mapAllocation(rows[0] as Record<string, unknown>);
}

export async function findEligibleAllocations(
  db: Queryable,
  environment: string,
  campaignId: bigint,
  accounts: readonly EvmAddress[],
): Promise<Map<EvmAddress, AllocationRecord>> {
  const normalized = [...new Set(accounts.map((account) => account.toLowerCase()))];
  const result = new Map<EvmAddress, AllocationRecord>();
  for (let offset = 0; offset < normalized.length; offset += 1_000) {
    const { rows } = await db.query(
      `SELECT * FROM airdrop_evm_allocation
       WHERE environment = $1 AND campaign_id = $2::numeric AND account = ANY($3::text[])`,
      [environment, campaignId.toString(), normalized.slice(offset, offset + 1_000)],
    );
    for (const row of rows) {
      const record = mapAllocation(row as Record<string, unknown>);
      result.set(record.account, record);
    }
  }
  return result;
}

export async function findAccountClaimState(
  db: Queryable,
  environment: string,
  campaignId: bigint,
  account: EvmAddress,
): Promise<AccountClaimState> {
  const { rows } = await db.query(
    `WITH active AS (
       SELECT snapshot_utc, merkle_root, evm_total_wei::text AS evm_total_wei,
              solana_pool_id::text AS solana_pool_id,
              solana_total_wei::text AS solana_total_wei
       FROM airdrop_snapshot
       WHERE environment = $1 AND campaign_id = $2::numeric AND active = true
       LIMIT 1
     )
     SELECT a.snapshot_utc, a.merkle_root, a.evm_total_wei, a.solana_pool_id,
            a.solana_total_wei, al.amount_usd, al.amount_wei::text AS amount_wei,
            al.tier, al.primary_chain, al.protocols, l.target_chain_id, l.locked_at,
            r.chain_id, r.tx_hash, r.amount_wei::text AS claim_amount_wei,
            r.block_number AS claim_block_number
     FROM (SELECT 1) AS anchor
     LEFT JOIN active a ON true
     LEFT JOIN airdrop_evm_allocation al
       ON a.snapshot_utc IS NOT NULL
      AND al.environment = $1 AND al.campaign_id = $2::numeric AND al.account = $3
     LEFT JOIN airdrop_chain_lock l
       ON a.snapshot_utc IS NOT NULL
      AND l.environment = $1 AND l.campaign_id = $2::numeric AND l.account = $3
     LEFT JOIN airdrop_record r
       ON a.snapshot_utc IS NOT NULL
      AND r.environment = $1 AND r.campaign_id = $2::numeric AND r.account = $3
      AND r.orphaned_at IS NULL`,
    [environment, campaignId.toString(), account.toLowerCase()],
  );
  const row = rows[0] as Record<string, unknown> | undefined;
  if (row === undefined || row.snapshot_utc === null || row.snapshot_utc === undefined) {
    return { snapshot: null, allocation: null, lock: null, claimRecord: null };
  }
  return {
    snapshot: {
      snapshotUtc: toIso(row.snapshot_utc),
      merkleRoot: String(row.merkle_root).toLowerCase() as Hex,
      evmTotalWei: BigInt(String(row.evm_total_wei)),
      solanaPoolId: BigInt(String(row.solana_pool_id)),
      solanaTotalWei: BigInt(String(row.solana_total_wei)),
    },
    allocation:
      row.amount_wei === null || row.amount_wei === undefined
        ? null
        : {
            amountUsd: String(row.amount_usd),
            amountWei: BigInt(String(row.amount_wei)),
            tier: String(row.tier),
            primaryChain: String(row.primary_chain),
            protocols: (row.protocols as string[] | null) ?? [],
          },
    lock:
      row.target_chain_id === null || row.target_chain_id === undefined
        ? null
        : {
            targetChainId: Number(row.target_chain_id),
            lockedAt: toIso(row.locked_at),
          },
    claimRecord:
      row.tx_hash === null || row.tx_hash === undefined
        ? null
        : {
            chainId: Number(row.chain_id),
            txHash: String(row.tx_hash).toLowerCase() as Hex,
            amountWei: BigInt(String(row.claim_amount_wei)),
            blockNumber: BigInt(String(row.claim_block_number)),
          },
  };
}

export async function findSolanaAllocation(
  db: Queryable,
  environment: string,
  poolId: bigint,
  solanaPubkey: Uint8Array,
): Promise<SolanaAllocationRecord | null> {
  const { rows } = await db.query(
    `SELECT * FROM airdrop_solana_allocation
     WHERE environment = $1 AND pool_id = $2::numeric AND solana_pubkey = $3`,
    [environment, poolId.toString(), Buffer.from(solanaPubkey)],
  );
  if (rows.length === 0) return null;
  return mapSolanaAllocation(rows[0] as Record<string, unknown>);
}

export async function findSolanaAllocationByVoucherId(
  db: Queryable,
  environment: string,
  poolId: bigint,
  voucherId: Hex,
): Promise<SolanaAllocationRecord | null> {
  const { rows } = await db.query(
    `SELECT * FROM airdrop_solana_allocation
     WHERE environment = $1 AND pool_id = $2::numeric AND voucher_id = $3`,
    [environment, poolId.toString(), voucherId.toLowerCase()],
  );
  if (rows.length === 0) return null;
  return mapSolanaAllocation(rows[0] as Record<string, unknown>);
}

export async function findSolanaAllocationsByVoucherIds(
  db: Queryable,
  environment: string,
  poolId: bigint,
  voucherIds: readonly Hex[],
): Promise<Map<Hex, SolanaAllocationRecord>> {
  const normalized = [...new Set(voucherIds.map((voucherId) => voucherId.toLowerCase()))];
  const result = new Map<Hex, SolanaAllocationRecord>();
  for (let offset = 0; offset < normalized.length; offset += 1_000) {
    const { rows } = await db.query(
      `SELECT * FROM airdrop_solana_allocation
       WHERE environment = $1 AND pool_id = $2::numeric AND voucher_id = ANY($3::text[])`,
      [environment, poolId.toString(), normalized.slice(offset, offset + 1_000)],
    );
    for (const row of rows) {
      const record = row as Record<string, unknown>;
      const voucherId = String(record.voucher_id).toLowerCase() as Hex;
      result.set(voucherId, mapSolanaAllocation(record));
    }
  }
  return result;
}

export async function backfillVoucherIds(pool: Pool, batchSize = 1000): Promise<number> {
  let updated = 0;
  for (;;) {
    const { rows } = await pool.query(
      `SELECT environment, pool_id::text AS pool_id, encode(solana_pubkey, 'hex') AS solana_pubkey_hex
       FROM airdrop_solana_allocation
       WHERE voucher_id IS NULL
       ORDER BY environment, pool_id, solana_pubkey
       LIMIT $1`,
      [batchSize],
    );
    if (rows.length === 0) break;
    const batch = rows.map((row) => {
      const record = row as {
        environment: string;
        pool_id: string;
        solana_pubkey_hex: string;
      };
      const poolId = BigInt(record.pool_id);
      const hex = `0x${record.solana_pubkey_hex}`.toLowerCase() as Hex;
      return {
        environment: record.environment,
        pool_id: record.pool_id,
        solana_pubkey_hex: record.solana_pubkey_hex.toLowerCase(),
        voucher_id: voucherIdFor(poolId, hex),
      };
    });
    await pool.query(
      `UPDATE airdrop_solana_allocation AS a
       SET voucher_id = v.voucher_id
       FROM jsonb_to_recordset($1::jsonb)
         AS v(environment text, pool_id text, solana_pubkey_hex text, voucher_id text)
       WHERE a.environment = v.environment
         AND a.pool_id = v.pool_id::numeric
         AND a.solana_pubkey = decode(v.solana_pubkey_hex, 'hex')
         AND a.voucher_id IS NULL`,
      [JSON.stringify(batch)],
    );
    updated += rows.length;
  }
  return updated;
}

export async function countMissingVoucherIds(pool: Pool): Promise<number> {
  const { rows } = await pool.query(
    `SELECT count(*)::text AS count FROM airdrop_solana_allocation WHERE voucher_id IS NULL`,
  );
  return Number((rows[0] as { count: string }).count);
}

export async function findLock(
  db: Queryable,
  environment: string,
  campaignId: bigint,
  account: EvmAddress,
): Promise<ChainLockRecord | null> {
  const { rows } = await db.query(
    `SELECT * FROM airdrop_chain_lock
     WHERE environment = $1 AND campaign_id = $2::numeric AND account = $3`,
    [environment, campaignId.toString(), account.toLowerCase()],
  );
  if (rows.length === 0) return null;
  return mapLock(rows[0] as Record<string, unknown>);
}

export async function insertLock(
  client: PoolClient,
  environment: string,
  campaignId: bigint,
  account: EvmAddress,
  targetChainId: number,
): Promise<ChainLockRecord> {
  const inserted = await client.query(
    `INSERT INTO airdrop_chain_lock (environment, campaign_id, account, target_chain_id)
     VALUES ($1, $2::numeric, $3, $4)
     ON CONFLICT (environment, campaign_id, account) DO NOTHING
     RETURNING *`,
    [environment, campaignId.toString(), account.toLowerCase(), targetChainId],
  );
  if (inserted.rows.length > 0) {
    return mapLock(inserted.rows[0] as Record<string, unknown>);
  }
  const existing = await findLock(client, environment, campaignId, account);
  if (existing === null) throw new Error('chain lock insert lost its row');
  return existing;
}

export async function findActiveChainLease(
  db: Queryable,
  environment: string,
  campaignId: bigint,
  account: EvmAddress,
  nowSeconds: number,
): Promise<ChainLeaseRecord | null> {
  const { rows } = await db.query(
    `SELECT * FROM airdrop_chain_lease
     WHERE environment = $1
       AND campaign_id = $2::numeric
       AND account = $3
       AND deadline > $4`,
    [environment, campaignId.toString(), account.toLowerCase(), nowSeconds],
  );
  if (rows.length === 0) return null;
  return mapLease(rows[0] as Record<string, unknown>);
}

export async function acquireChainLease(
  client: PoolClient,
  input: {
    environment: string;
    campaignId: bigint;
    account: EvmAddress;
    targetChainId: number;
    nonce: string;
    deadline: number;
    nowSeconds: number;
  },
): Promise<{ ok: true; lease: ChainLeaseRecord } | { ok: false; existing: ChainLeaseRecord }> {
  const upserted = await client.query(
    `INSERT INTO airdrop_chain_lease
       (environment, campaign_id, account, target_chain_id, nonce, deadline, expires_at)
     VALUES ($1, $2::numeric, $3, $4, $5, $6::bigint, to_timestamp($6::double precision))
     ON CONFLICT (environment, campaign_id, account)
     DO UPDATE SET target_chain_id = EXCLUDED.target_chain_id,
                   nonce = EXCLUDED.nonce,
                   deadline = EXCLUDED.deadline,
                   expires_at = EXCLUDED.expires_at,
                   created_at = now()
     WHERE airdrop_chain_lease.deadline <= $7::bigint
     RETURNING *`,
    [
      input.environment,
      input.campaignId.toString(),
      input.account.toLowerCase(),
      input.targetChainId,
      input.nonce.toLowerCase(),
      input.deadline,
      input.nowSeconds,
    ],
  );
  if (upserted.rows.length > 0) {
    return { ok: true, lease: mapLease(upserted.rows[0] as Record<string, unknown>) };
  }
  const current = await client.query(
    `SELECT * FROM airdrop_chain_lease
     WHERE environment = $1 AND campaign_id = $2::numeric AND account = $3`,
    [input.environment, input.campaignId.toString(), input.account.toLowerCase()],
  );
  if (current.rows.length === 0) throw new Error('chain lease conflict lost its row');
  return { ok: false, existing: mapLease(current.rows[0] as Record<string, unknown>) };
}

export async function releaseChainLease(
  db: Queryable,
  environment: string,
  campaignId: bigint,
  account: EvmAddress,
  nonce: string,
): Promise<void> {
  await db.query(
    `DELETE FROM airdrop_chain_lease
     WHERE environment = $1 AND campaign_id = $2::numeric AND account = $3 AND nonce = $4`,
    [environment, campaignId.toString(), account.toLowerCase(), nonce.toLowerCase()],
  );
}

export async function findBinding(
  db: Queryable,
  environment: string,
  poolId: bigint,
  solanaPubkey: Uint8Array,
): Promise<BindingRecord | null> {
  const { rows } = await db.query(
    `SELECT * FROM solana_binding
     WHERE environment = $1 AND pool_id = $2::numeric AND solana_pubkey = $3`,
    [environment, poolId.toString(), Buffer.from(solanaPubkey)],
  );
  if (rows.length === 0) return null;
  return mapBinding(rows[0] as Record<string, unknown>);
}

export async function insertBinding(
  client: PoolClient,
  input: {
    environment: string;
    poolId: bigint;
    solanaPubkey: Uint8Array;
    evmAddress: EvmAddress;
    base58Address: string;
    appDomain: string;
    targetChainId: number;
    nonce: string;
    deadline: number;
    evmSignature: Hex;
    solanaSignature: Hex;
  },
): Promise<BindingRecord> {
  const inserted = await client.query(
    `INSERT INTO solana_binding
       (environment, pool_id, solana_pubkey, evm_address, base58_address,
        app_domain, target_chain_id, nonce, deadline, evm_signature, solana_signature)
     VALUES ($1, $2::numeric, $3, $4, $5, $6, $7, $8, $9::bigint, $10, $11)
     ON CONFLICT (environment, pool_id, solana_pubkey) DO NOTHING
     RETURNING *`,
    [
      input.environment,
      input.poolId.toString(),
      Buffer.from(input.solanaPubkey),
      input.evmAddress.toLowerCase(),
      input.base58Address,
      input.appDomain,
      input.targetChainId,
      input.nonce.toLowerCase(),
      input.deadline,
      input.evmSignature.toLowerCase(),
      input.solanaSignature.toLowerCase(),
    ],
  );
  if (inserted.rows.length > 0) {
    return mapBinding(inserted.rows[0] as Record<string, unknown>);
  }
  const existing = await findBinding(client, input.environment, input.poolId, input.solanaPubkey);
  if (existing === null) throw new Error('binding insert lost its row');
  return existing;
}

interface SolanaVoucherRow {
  poolId: bigint;
  solanaPubkeyHex: Hex;
  solanaAddress: string;
  evmAddress: EvmAddress;
  boundAt: string;
  amountUsd: string;
  amountWei: bigint;
  tier: string;
  protocols: string[];
  voucherId: Hex;
  txHash: Hex | null;
}

export async function listSolanaVoucherRowsForEvm(
  db: Queryable,
  environment: string,
  evmAddress: EvmAddress,
  poolId: bigint,
): Promise<SolanaVoucherRow[]> {
  const { rows } = await db.query(
    `SELECT
       b.pool_id,
       b.solana_pubkey,
       b.base58_address,
       b.evm_address,
       b.created_at,
       a.amount_usd,
       a.amount_wei,
       a.tier,
       a.protocols,
       a.voucher_id,
       v.tx_hash AS voucher_tx_hash
     FROM solana_binding b
     JOIN airdrop_solana_allocation a
       ON a.environment = b.environment
      AND a.pool_id = b.pool_id
      AND a.solana_pubkey = b.solana_pubkey
     LEFT JOIN voucher_record v
       ON v.environment = b.environment
      AND v.pool_id = b.pool_id
      AND v.voucher_id = a.voucher_id
      AND v.orphaned_at IS NULL
     WHERE b.environment = $1 AND b.evm_address = $2 AND b.pool_id = $3::numeric
     ORDER BY b.created_at ASC, b.solana_pubkey ASC`,
    [environment, evmAddress.toLowerCase(), poolId.toString()],
  );
  return rows.map((row) => {
    const record = row as Record<string, unknown>;
    const poolId = BigInt(String(record.pool_id));
    const solanaPubkeyHex = toBytesHex(record.solana_pubkey);
    const rawVoucherId = record.voucher_id;
    const voucherId =
      typeof rawVoucherId === 'string' && rawVoucherId.length > 0
        ? (rawVoucherId.toLowerCase() as Hex)
        : voucherIdFor(poolId, solanaPubkeyHex);
    return {
      poolId,
      solanaPubkeyHex,
      solanaAddress: String(record.base58_address),
      evmAddress: String(record.evm_address).toLowerCase() as EvmAddress,
      boundAt: toIso(record.created_at),
      amountUsd: String(record.amount_usd),
      amountWei: BigInt(String(record.amount_wei)),
      tier: String(record.tier),
      protocols: (record.protocols as string[] | null) ?? [],
      voucherId,
      txHash:
        record.voucher_tx_hash === null || record.voucher_tx_hash === undefined
          ? null
          : (String(record.voucher_tx_hash).toLowerCase() as Hex),
    };
  });
}

export async function findAirdropRecord(
  db: Queryable,
  environment: string,
  campaignId: bigint,
  account: EvmAddress,
): Promise<ClaimRecord | null> {
  const { rows } = await db.query(
    `SELECT * FROM airdrop_record
     WHERE environment = $1 AND campaign_id = $2::numeric AND account = $3
       AND orphaned_at IS NULL`,
    [environment, campaignId.toString(), account.toLowerCase()],
  );
  if (rows.length === 0) return null;
  return mapClaimRecord(rows[0] as Record<string, unknown>);
}

async function insertAirdropRecordWith(
  db: Queryable,
  input: {
    environment: string;
    campaignId: bigint;
    account: EvmAddress;
    chainId: number;
    amountWei: bigint;
    txHash: Hex;
    blockNumber: bigint;
    blockHash?: Hex | null;
    logIndex?: number | null;
  },
): Promise<{ record: ClaimRecord; created: boolean }> {
  const inserted = await db.query(
    `INSERT INTO airdrop_record
       (environment, campaign_id, account, chain_id, amount_wei, tx_hash, block_number, block_hash, log_index)
     VALUES ($1, $2::numeric, $3, $4, $5::numeric, $6, $7, $8, $9)
     ON CONFLICT (environment, campaign_id, account) DO UPDATE SET
       chain_id = EXCLUDED.chain_id,
       amount_wei = EXCLUDED.amount_wei,
       tx_hash = EXCLUDED.tx_hash,
       block_number = EXCLUDED.block_number,
       block_hash = EXCLUDED.block_hash,
       log_index = EXCLUDED.log_index,
       claimed_at = now(),
       orphaned_at = NULL
     WHERE airdrop_record.orphaned_at IS NOT NULL
     RETURNING *`,
    [
      input.environment,
      input.campaignId.toString(),
      input.account.toLowerCase(),
      input.chainId,
      input.amountWei.toString(),
      input.txHash.toLowerCase(),
      input.blockNumber.toString(),
      input.blockHash?.toLowerCase() ?? null,
      input.logIndex ?? null,
    ],
  );
  if (inserted.rows.length > 0) {
    return { record: mapClaimRecord(inserted.rows[0] as Record<string, unknown>), created: true };
  }
  const existing = await findAirdropRecord(db, input.environment, input.campaignId, input.account);
  if (existing === null) throw new Error('claim record insert lost its row');
  return { record: existing, created: false };
}

export async function insertAirdropRecord(
  pool: Pool,
  input: Parameters<typeof insertAirdropRecordWith>[1],
): Promise<{ record: ClaimRecord; created: boolean }> {
  return await insertAirdropRecordWith(pool, input);
}

export async function findVoucherRecord(
  db: Queryable,
  environment: string,
  poolId: bigint,
  voucherId: Hex,
): Promise<VoucherRecord | null> {
  const { rows } = await db.query(
    `SELECT * FROM voucher_record
     WHERE environment = $1 AND pool_id = $2::numeric AND voucher_id = $3
       AND orphaned_at IS NULL`,
    [environment, poolId.toString(), voucherId.toLowerCase()],
  );
  if (rows.length === 0) return null;
  return mapVoucherRecord(rows[0] as Record<string, unknown>);
}

async function insertVoucherRecordWith(
  db: Queryable,
  input: {
    environment: string;
    poolId: bigint;
    voucherId: Hex;
    evmAddress: EvmAddress;
    solanaPubkey: Uint8Array;
    amountWei: bigint;
    txHash: Hex;
    blockNumber: bigint;
    blockHash?: Hex | null;
    logIndex?: number | null;
  },
): Promise<{ record: VoucherRecord; created: boolean }> {
  const inserted = await db.query(
    `INSERT INTO voucher_record
       (environment, pool_id, voucher_id, evm_address, solana_pubkey, amount_wei, tx_hash, block_number, block_hash, log_index)
     VALUES ($1, $2::numeric, $3, $4, $5, $6::numeric, $7, $8, $9, $10)
     ON CONFLICT (environment, pool_id, voucher_id) DO UPDATE SET
       evm_address = EXCLUDED.evm_address,
       solana_pubkey = EXCLUDED.solana_pubkey,
       amount_wei = EXCLUDED.amount_wei,
       tx_hash = EXCLUDED.tx_hash,
       block_number = EXCLUDED.block_number,
       block_hash = EXCLUDED.block_hash,
       log_index = EXCLUDED.log_index,
       claimed_at = now(),
       orphaned_at = NULL
     WHERE voucher_record.orphaned_at IS NOT NULL
     RETURNING *`,
    [
      input.environment,
      input.poolId.toString(),
      input.voucherId.toLowerCase(),
      input.evmAddress.toLowerCase(),
      Buffer.from(input.solanaPubkey),
      input.amountWei.toString(),
      input.txHash.toLowerCase(),
      input.blockNumber.toString(),
      input.blockHash?.toLowerCase() ?? null,
      input.logIndex ?? null,
    ],
  );
  if (inserted.rows.length > 0) {
    return { record: mapVoucherRecord(inserted.rows[0] as Record<string, unknown>), created: true };
  }
  const existing = await findVoucherRecord(db, input.environment, input.poolId, input.voucherId);
  if (existing === null) throw new Error('voucher record insert lost its row');
  return { record: existing, created: false };
}

export async function insertVoucherRecord(
  pool: Pool,
  input: Parameters<typeof insertVoucherRecordWith>[1],
): Promise<{ record: VoucherRecord; created: boolean }> {
  return await insertVoucherRecordWith(pool, input);
}

export async function findIntent(
  db: Queryable,
  environment: string,
  action: IntentRecord['action'],
  actor: EvmAddress,
  nonce: string,
): Promise<IntentRecord | null> {
  const { rows } = await db.query(
    `SELECT * FROM airdrop_intent
     WHERE environment = $1 AND action = $2 AND actor = $3 AND nonce = $4`,
    [environment, action, actor.toLowerCase(), nonce.toLowerCase()],
  );
  if (rows.length === 0) return null;
  return mapIntent(rows[0] as Record<string, unknown>);
}

export async function findLatestAuthorizationIntent(
  db: Queryable,
  input: {
    environment: string;
    action: 'merkle_authorize' | 'voucher_authorize';
    actor: EvmAddress;
    snapshotId: number;
    chainId: number;
    voucherId: Hex | null;
    minDeadline: number;
  },
): Promise<IntentRecord | null> {
  const { rows } = await db.query(
    `SELECT * FROM airdrop_intent
     WHERE environment = $1
       AND action = $2
       AND actor = $3
       AND snapshot_id = $4
       AND chain_id = $5
       AND voucher_id IS NOT DISTINCT FROM $6
       AND response_json IS NOT NULL
       AND deadline > $7
     ORDER BY deadline DESC, id DESC
     LIMIT 1`,
    [
      input.environment,
      input.action,
      input.actor.toLowerCase(),
      input.snapshotId,
      input.chainId,
      input.voucherId === null ? null : input.voucherId.toLowerCase(),
      input.minDeadline,
    ],
  );
  if (rows.length === 0) return null;
  return mapIntent(rows[0] as Record<string, unknown>);
}

export async function insertIntent(
  client: PoolClient,
  input: {
    environment: string;
    action: IntentRecord['action'];
    actor: EvmAddress;
    nonce: string;
    requestHash: string;
    snapshotId: number;
    manifestSha256: string;
    deadline: number;
    chainId?: number | undefined;
    voucherId?: string | undefined;
    amountWei?: bigint | undefined;
    responseJson?: unknown;
  },
): Promise<IntentRecord> {
  const inserted = await client.query(
    `INSERT INTO airdrop_intent
       (environment, action, actor, nonce, request_hash, snapshot_id, manifest_sha256,
        deadline, chain_id, voucher_id, amount_wei, response_json)
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::numeric, $12::jsonb)
     ON CONFLICT (environment, action, actor, nonce) DO NOTHING
     RETURNING *`,
    [
      input.environment,
      input.action,
      input.actor.toLowerCase(),
      input.nonce.toLowerCase(),
      input.requestHash,
      input.snapshotId,
      input.manifestSha256,
      input.deadline,
      input.chainId ?? null,
      input.voucherId?.toLowerCase() ?? null,
      input.amountWei?.toString() ?? null,
      input.responseJson === undefined ? null : JSON.stringify(input.responseJson),
    ],
  );
  if (inserted.rows.length > 0) return mapIntent(inserted.rows[0] as Record<string, unknown>);
  const existing = await findIntent(
    client,
    input.environment,
    input.action,
    input.actor,
    input.nonce,
  );
  if (existing === null) throw new Error('intent insert lost its row');
  return existing;
}

export async function storeIntentResponse(
  db: Queryable,
  intent: { environment: string; action: IntentRecord['action']; actor: EvmAddress; nonce: string },
  responseJson: unknown,
): Promise<void> {
  await db.query(
    `UPDATE airdrop_intent SET response_json = $1::jsonb
     WHERE environment = $2 AND action = $3 AND actor = $4 AND nonce = $5`,
    [
      JSON.stringify(responseJson),
      intent.environment,
      intent.action,
      intent.actor.toLowerCase(),
      intent.nonce.toLowerCase(),
    ],
  );
}

export async function recordSignedAuthorization<T = unknown>(
  pool: Pool,
  input: {
    environment: string;
    mode: 'merkle_signer' | 'voucher';
    chainId: number;
    account: EvmAddress;
    voucherId: Hex | null;
    deadline: number;
    signature: Hex;
    action: IntentRecord['action'];
    nonce: string;
    chainLock?: {
      campaignId: bigint;
      targetChainId: number;
    };
  },
  responseJson: T | ((lock: ChainLockRecord | null) => T),
): Promise<{ lock: ChainLockRecord | null; response: T }> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    let lock: ChainLockRecord | null = null;
    if (input.chainLock !== undefined) {
      lock = await insertLock(
        client,
        input.environment,
        input.chainLock.campaignId,
        input.account,
        input.chainLock.targetChainId,
      );
      if (lock.targetChainId !== input.chainLock.targetChainId) {
        throw new AirdropError('CHAIN_LOCK_CONFLICT', 'target chain is locked to another chain', {
          lockedChainId: lock.targetChainId,
        });
      }
      await client.query(
        `DELETE FROM airdrop_chain_lease
         WHERE environment = $1 AND campaign_id = $2::numeric AND account = $3`,
        [input.environment, input.chainLock.campaignId.toString(), input.account.toLowerCase()],
      );
    }
    const finalResponse =
      typeof responseJson === 'function'
        ? (responseJson as (lock: ChainLockRecord | null) => T)(lock)
        : responseJson;
    await client.query(
      `INSERT INTO airdrop_authorization
         (environment, mode, chain_id, account, voucher_id, deadline, signature)
       VALUES ($1, $2, $3, $4, $5, $6, $7)`,
      [
        input.environment,
        input.mode,
        input.chainId,
        input.account.toLowerCase(),
        input.voucherId?.toLowerCase() ?? null,
        input.deadline,
        input.signature.toLowerCase(),
      ],
    );
    const updated = await client.query(
      `UPDATE airdrop_intent SET response_json = $1::jsonb
       WHERE environment = $2 AND action = $3 AND actor = $4 AND nonce = $5`,
      [
        JSON.stringify(finalResponse),
        input.environment,
        input.action,
        input.account.toLowerCase(),
        input.nonce.toLowerCase(),
      ],
    );
    if (updated.rowCount !== 1) {
      throw new Error('signed authorization intent update lost its row');
    }
    await client.query('COMMIT');
    return { lock, response: finalResponse };
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    client.release();
  }
}

export async function readSyncStateRecord(
  db: Queryable,
  environment: string,
  chainId: number,
): Promise<SyncStateRecord | null> {
  const { rows } = await db.query(
    'SELECT finalized_block, finalized_block_hash FROM airdrop_sync_state WHERE environment = $1 AND chain_id = $2',
    [environment, chainId],
  );
  if (rows.length === 0) return null;
  return mapSyncState(rows[0] as Record<string, unknown>);
}

async function writeSyncStateWith(
  db: Queryable,
  environment: string,
  chainId: number,
  finalizedBlock: bigint,
  finalizedBlockHash: Hex | null = null,
): Promise<void> {
  if (finalizedBlockHash !== null) {
    const checkpoint = await db.query(
      `INSERT INTO airdrop_finalized_checkpoint
         (environment, chain_id, block_number, block_hash)
       VALUES ($1, $2, $3, $4)
       ON CONFLICT (environment, chain_id, block_number) DO UPDATE
         SET block_hash = EXCLUDED.block_hash
         WHERE airdrop_finalized_checkpoint.block_hash = EXCLUDED.block_hash
       RETURNING block_number`,
      [environment, chainId, finalizedBlock.toString(), finalizedBlockHash.toLowerCase()],
    );
    if (checkpoint.rows.length !== 1) {
      throw new AirdropError(
        'CONFIG_MISMATCH',
        'finalized checkpoint hash changed without a rewind',
        { chainId, blockNumber: finalizedBlock.toString() },
      );
    }
  }
  await db.query(
    `INSERT INTO airdrop_sync_state (environment, chain_id, finalized_block, finalized_block_hash, updated_at)
     VALUES ($1, $2, $3, $4, now())
     ON CONFLICT (environment, chain_id)
     DO UPDATE SET finalized_block_hash = CASE
                     WHEN EXCLUDED.finalized_block > airdrop_sync_state.finalized_block THEN EXCLUDED.finalized_block_hash
                     WHEN EXCLUDED.finalized_block = airdrop_sync_state.finalized_block AND EXCLUDED.finalized_block_hash IS NOT NULL THEN EXCLUDED.finalized_block_hash
                     ELSE airdrop_sync_state.finalized_block_hash
                   END,
                   finalized_block = GREATEST(airdrop_sync_state.finalized_block, EXCLUDED.finalized_block),
                   updated_at = now()`,
    [environment, chainId, finalizedBlock.toString(), finalizedBlockHash?.toLowerCase() ?? null],
  );
}

export async function listFinalizedCheckpoints(
  db: Queryable,
  environment: string,
  chainId: number,
  upToBlock: bigint,
): Promise<FinalizedCheckpointRecord[]> {
  const { rows } = await db.query(
    `SELECT block_number, block_hash
     FROM airdrop_finalized_checkpoint
     WHERE environment = $1 AND chain_id = $2 AND block_number <= $3
     ORDER BY block_number DESC`,
    [environment, chainId, upToBlock.toString()],
  );
  return rows.map((row) => mapFinalizedCheckpoint(row as Record<string, unknown>));
}

export async function listUncheckpointedActiveAnchors(
  db: Queryable,
  environment: string,
  chainId: number,
  voucherPoolIds: readonly bigint[],
  afterBlock: bigint | null,
  upToBlock: bigint,
): Promise<{ claims: ActiveClaimAnchor[]; vouchers: ActiveVoucherAnchor[] }> {
  const claimsResult = await db.query(
    `SELECT campaign_id, account, tx_hash, block_number, block_hash
     FROM airdrop_record
     WHERE environment = $1
       AND chain_id = $2
       AND orphaned_at IS NULL
       AND block_number <= $4
       AND ($3::bigint IS NULL OR block_number > $3::bigint)`,
    [environment, chainId, afterBlock?.toString() ?? null, upToBlock.toString()],
  );
  const claims = claimsResult.rows.map((row) => {
    const record = row as Record<string, unknown>;
    return {
      campaignId: BigInt(String(record.campaign_id)),
      account: String(record.account).toLowerCase() as EvmAddress,
      txHash: String(record.tx_hash).toLowerCase() as Hex,
      blockNumber: BigInt(String(record.block_number)),
      blockHash:
        record.block_hash === null || record.block_hash === undefined
          ? null
          : (String(record.block_hash).toLowerCase() as Hex),
    };
  });
  if (voucherPoolIds.length === 0) {
    return { claims, vouchers: [] };
  }
  const vouchersResult = await db.query(
    `SELECT pool_id, voucher_id, tx_hash, block_number, block_hash
     FROM voucher_record
     WHERE environment = $1
       AND pool_id = ANY($2::numeric[])
       AND orphaned_at IS NULL
       AND block_number <= $4
       AND ($3::bigint IS NULL OR block_number > $3::bigint)`,
    [
      environment,
      voucherPoolIds.map((poolId) => poolId.toString()),
      afterBlock?.toString() ?? null,
      upToBlock.toString(),
    ],
  );
  const vouchers = vouchersResult.rows.map((row) => {
    const record = row as Record<string, unknown>;
    return {
      poolId: BigInt(String(record.pool_id)),
      voucherId: String(record.voucher_id).toLowerCase() as Hex,
      txHash: String(record.tx_hash).toLowerCase() as Hex,
      blockNumber: BigInt(String(record.block_number)),
      blockHash:
        record.block_hash === null || record.block_hash === undefined
          ? null
          : (String(record.block_hash).toLowerCase() as Hex),
    };
  });
  return { claims, vouchers };
}

export async function orphanStaleRecordAnchors(
  pool: Pool,
  environment: string,
  chainId: number,
  stale: {
    claims: readonly ActiveClaimAnchor[];
    vouchers: readonly ActiveVoucherAnchor[];
  },
): Promise<{ orphanedClaims: number; orphanedVouchers: number }> {
  if (stale.claims.length === 0 && stale.vouchers.length === 0) {
    return { orphanedClaims: 0, orphanedVouchers: 0 };
  }
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query('SELECT pg_advisory_xact_lock(hashtext($1), $2::integer)', [
      `claim-sync:${environment}`,
      chainId,
    ]);
    let orphanedClaims = 0;
    for (const claim of stale.claims) {
      const updated = await client.query(
        `UPDATE airdrop_record
         SET orphaned_at = now()
         WHERE environment = $1
           AND campaign_id = $2::numeric
           AND account = $3
           AND chain_id = $4
           AND tx_hash = $5
           AND block_number = $6
           AND block_hash = $7
           AND orphaned_at IS NULL`,
        [
          environment,
          claim.campaignId.toString(),
          claim.account,
          chainId,
          claim.txHash,
          claim.blockNumber.toString(),
          claim.blockHash,
        ],
      );
      orphanedClaims += updated.rowCount ?? 0;
    }
    let orphanedVouchers = 0;
    for (const voucher of stale.vouchers) {
      const updated = await client.query(
        `UPDATE voucher_record
         SET orphaned_at = now()
         WHERE environment = $1
           AND pool_id = $2::numeric
           AND voucher_id = $3
           AND tx_hash = $4
           AND block_number = $5
           AND block_hash = $6
           AND orphaned_at IS NULL`,
        [
          environment,
          voucher.poolId.toString(),
          voucher.voucherId,
          voucher.txHash,
          voucher.blockNumber.toString(),
          voucher.blockHash,
        ],
      );
      orphanedVouchers += updated.rowCount ?? 0;
    }
    await client.query('COMMIT');
    return { orphanedClaims, orphanedVouchers };
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    client.release();
  }
}

interface RecoverReconcileReorgInput {
  environment: string;
  chainId: number;
  expectedFinalizedBlock: bigint;
  expectedFinalizedBlockHash: Hex;
  ancestorBlock: bigint | null;
  ancestorBlockHash: Hex | null;
  voucherPoolIds: readonly bigint[];
}

interface RecoverReconcileReorgResult {
  recovered: boolean;
  orphanedClaims: number;
  orphanedVouchers: number;
}

/**
 * Rewinds a chain cursor to the last verified common ancestor and marks every
 * later claim or voucher as orphaned. Rows and their reorg audit history stay
 * in place; canonical replay reinstates a row only if the replacement chain
 * contains the same account or voucher again.
 */
export async function recoverReconcileReorg(
  pool: Pool,
  input: RecoverReconcileReorgInput,
): Promise<RecoverReconcileReorgResult> {
  if ((input.ancestorBlock === null) !== (input.ancestorBlockHash === null)) {
    throw new AirdropError('CONFIG_MISMATCH', 'reorg ancestor block and hash must be paired');
  }
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query('SELECT pg_advisory_xact_lock(hashtext($1), $2::integer)', [
      `claim-sync:${input.environment}`,
      input.chainId,
    ]);
    const stateResult = await client.query(
      `SELECT finalized_block, finalized_block_hash
       FROM airdrop_sync_state
       WHERE environment = $1 AND chain_id = $2
       FOR UPDATE`,
      [input.environment, input.chainId],
    );
    if (stateResult.rows.length === 0) {
      await client.query('COMMIT');
      return { recovered: false, orphanedClaims: 0, orphanedVouchers: 0 };
    }
    const current = mapSyncState(stateResult.rows[0] as Record<string, unknown>);
    if (
      current.finalizedBlock !== input.expectedFinalizedBlock ||
      current.finalizedBlockHash === null ||
      current.finalizedBlockHash.toLowerCase() !== input.expectedFinalizedBlockHash.toLowerCase()
    ) {
      await client.query('COMMIT');
      return { recovered: false, orphanedClaims: 0, orphanedVouchers: 0 };
    }
    if (input.ancestorBlock !== null) {
      const checkpoint = await client.query(
        `SELECT block_hash
         FROM airdrop_finalized_checkpoint
         WHERE environment = $1 AND chain_id = $2 AND block_number = $3`,
        [input.environment, input.chainId, input.ancestorBlock.toString()],
      );
      if (
        checkpoint.rows.length !== 1 ||
        String((checkpoint.rows[0] as Record<string, unknown>).block_hash).toLowerCase() !==
          input.ancestorBlockHash!.toLowerCase()
      ) {
        throw new AirdropError(
          'CONFIG_MISMATCH',
          'reorg common ancestor is not a verified checkpoint',
          { chainId: input.chainId, blockNumber: input.ancestorBlock.toString() },
        );
      }
    }
    const orphanedClaims = await client.query(
      `UPDATE airdrop_record
       SET orphaned_at = now()
       WHERE environment = $1
         AND chain_id = $2
         AND orphaned_at IS NULL
         AND ($3::bigint IS NULL OR block_number > $3::bigint)`,
      [input.environment, input.chainId, input.ancestorBlock?.toString() ?? null],
    );
    const orphanedVouchers =
      input.voucherPoolIds.length === 0
        ? { rowCount: 0 }
        : await client.query(
            `UPDATE voucher_record
             SET orphaned_at = now()
             WHERE environment = $1
               AND pool_id = ANY($2::numeric[])
               AND orphaned_at IS NULL
               AND ($3::bigint IS NULL OR block_number > $3::bigint)`,
            [
              input.environment,
              input.voucherPoolIds.map((poolId) => poolId.toString()),
              input.ancestorBlock?.toString() ?? null,
            ],
          );
    await client.query(
      `DELETE FROM airdrop_finalized_checkpoint
       WHERE environment = $1
         AND chain_id = $2
         AND ($3::bigint IS NULL OR block_number > $3::bigint)`,
      [input.environment, input.chainId, input.ancestorBlock?.toString() ?? null],
    );
    if (input.ancestorBlock === null) {
      await client.query(
        'DELETE FROM airdrop_sync_state WHERE environment = $1 AND chain_id = $2',
        [input.environment, input.chainId],
      );
    } else {
      await client.query(
        `UPDATE airdrop_sync_state
         SET finalized_block = $3, finalized_block_hash = $4, updated_at = now()
         WHERE environment = $1 AND chain_id = $2`,
        [
          input.environment,
          input.chainId,
          input.ancestorBlock.toString(),
          input.ancestorBlockHash!.toLowerCase(),
        ],
      );
    }
    await client.query('COMMIT');
    return {
      recovered: true,
      orphanedClaims: orphanedClaims.rowCount ?? 0,
      orphanedVouchers: orphanedVouchers.rowCount ?? 0,
    };
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    client.release();
  }
}

interface ReconcileChunkInput {
  environment: string;
  chainId: number;
  finalizedBlock: bigint;
  finalizedBlockHash: Hex | null;
  claims: Array<{
    campaignId: bigint;
    account: EvmAddress;
    amountWei: bigint;
    txHash: Hex;
    blockNumber: bigint;
    blockHash: Hex | null;
    logIndex: number;
  }>;
  vouchers: Array<{
    poolId: bigint;
    voucherId: Hex;
    evmAddress: EvmAddress;
    solanaPubkey: Uint8Array;
    amountWei: bigint;
    txHash: Hex;
    blockNumber: bigint;
    blockHash: Hex | null;
    logIndex: number;
  }>;
}

/**
 * Applies all claim records and the finalized cursor for one chain chunk in a
 * single transaction. A conflicting or incomplete record aborts the chunk
 * before the cursor can move past an event that would be unrecoverable.
 */
export async function applyReconcileChunk(
  pool: Pool,
  input: ReconcileChunkInput,
): Promise<'applied' | 'stale'> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query('SELECT pg_advisory_xact_lock(hashtext($1), $2::integer)', [
      `claim-sync:${input.environment}`,
      input.chainId,
    ]);
    const stateResult = await client.query(
      `SELECT finalized_block, finalized_block_hash
       FROM airdrop_sync_state
       WHERE environment = $1 AND chain_id = $2
       FOR UPDATE`,
      [input.environment, input.chainId],
    );
    if (stateResult.rows.length > 0) {
      const current = mapSyncState(stateResult.rows[0] as Record<string, unknown>);
      if (current.finalizedBlock > input.finalizedBlock) {
        await client.query('COMMIT');
        return 'stale';
      }
      if (
        current.finalizedBlock === input.finalizedBlock &&
        current.finalizedBlockHash !== null &&
        (input.finalizedBlockHash === null ||
          current.finalizedBlockHash.toLowerCase() !== input.finalizedBlockHash.toLowerCase())
      ) {
        await client.query('COMMIT');
        return 'stale';
      }
    }
    for (const claim of input.claims) {
      const result = await insertAirdropRecordWith(client, {
        environment: input.environment,
        ...claim,
        chainId: input.chainId,
      });
      if (
        !result.created &&
        (result.record.chainId !== input.chainId ||
          result.record.amountWei !== claim.amountWei ||
          result.record.txHash.toLowerCase() !== claim.txHash.toLowerCase() ||
          result.record.blockNumber !== claim.blockNumber ||
          (claim.blockHash !== null &&
            result.record.blockHash !== null &&
            result.record.blockHash.toLowerCase() !== claim.blockHash.toLowerCase()) ||
          (result.record.logIndex !== null && result.record.logIndex !== claim.logIndex))
      ) {
        throw new AirdropError(
          'CONFIG_MISMATCH',
          'existing claim record disagrees with reconciled chain event',
          { chainId: input.chainId, txHash: claim.txHash },
        );
      }
    }
    for (const voucher of input.vouchers) {
      const result = await insertVoucherRecordWith(client, {
        environment: input.environment,
        ...voucher,
      });
      if (
        !result.created &&
        (result.record.evmAddress.toLowerCase() !== voucher.evmAddress.toLowerCase() ||
          result.record.solanaPubkeyHex.toLowerCase() !==
            `0x${Buffer.from(voucher.solanaPubkey).toString('hex')}` ||
          result.record.amountWei !== voucher.amountWei ||
          result.record.txHash.toLowerCase() !== voucher.txHash.toLowerCase() ||
          result.record.blockNumber !== voucher.blockNumber ||
          (voucher.blockHash !== null &&
            result.record.blockHash !== null &&
            result.record.blockHash.toLowerCase() !== voucher.blockHash.toLowerCase()) ||
          (result.record.logIndex !== null && result.record.logIndex !== voucher.logIndex))
      ) {
        throw new AirdropError(
          'CONFIG_MISMATCH',
          'existing voucher record disagrees with reconciled chain event',
          { chainId: input.chainId, txHash: voucher.txHash },
        );
      }
    }
    await writeSyncStateWith(
      client,
      input.environment,
      input.chainId,
      input.finalizedBlock,
      input.finalizedBlockHash,
    );
    await client.query('COMMIT');
    return 'applied';
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    client.release();
  }
}
