import { readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

import type { Pool } from 'pg';
import type { Hex } from 'viem';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { loadValidatedSnapshot } from '../../src/airdrop/manifest.ts';
import { voucherIdFor } from '../../src/airdrop/merkle.ts';
import {
  activateSnapshot,
  backfillVoucherIds,
  countMissingVoucherIds,
  findSolanaAllocationByVoucherId,
  importValidatedSnapshot,
  listSolanaVoucherRowsForEvm,
  recordSignedAuthorization,
} from '../../src/airdrop/store.ts';
import { useDbSuite } from '../helpers/db-suite.ts';
import {
  CLAIM_TABLES,
  FIXTURE_EVM_0,
  cleanupDir,
  createProductionSnapshotDir,
  rewriteManifestHash,
  writeProductionReview,
} from '../helpers/airdrop-fixtures.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

function createSnapshotDirWithUtc(utc: string): string {
  const dir = createProductionSnapshotDir();
  const summaryPath = join(dir, 'summary.json');
  const summary = JSON.parse(readFileSync(summaryPath, 'utf8')) as Record<string, unknown>;
  summary.snapshot_utc = utc;
  writeFileSync(summaryPath, JSON.stringify(summary, null, 2));
  rewriteManifestHash(dir, 'summary.json');
  const manifestPath = join(dir, 'merkle', 'claim_manifest.json');
  const manifest = JSON.parse(readFileSync(manifestPath, 'utf8')) as Record<string, unknown>;
  manifest.snapshotUtc = utc;
  writeFileSync(manifestPath, JSON.stringify(manifest, null, 2));
  writeProductionReview(dir);
  return dir;
}

describe.skipIf(!databaseUrl)('claim store', () => {
  const getPool = useDbSuite(CLAIM_TABLES);
  const dirs: string[] = [];

  afterEach(() => {
    for (const dir of dirs.splice(0)) cleanupDir(dir);
  });

  function productionSnapshot(utc?: string) {
    const dir = createSnapshotDirWithUtc(utc ?? '2026-12-27T00:00:00Z');
    dirs.push(dir);
    return { dir, snapshot: loadValidatedSnapshot(dir, 'production') };
  }

  async function insertState(pool: Pool, snapshotId: number): Promise<void> {
    await pool.query(
      `INSERT INTO airdrop_chain_lock (environment, campaign_id, account, target_chain_id)
       VALUES ('testnet', '1', '0x00000000000000000000000000000000000000aa', 11155111)`,
    );
    await pool.query(
      `INSERT INTO airdrop_intent (environment, action, actor, nonce, request_hash, snapshot_id, manifest_sha256, deadline)
       VALUES ('testnet', 'merkle_authorize', '0x00000000000000000000000000000000000000aa', '0x01', 'h', $1, 'm', 1)`,
      [snapshotId],
    );
    await pool.query(
      `INSERT INTO airdrop_authorization (environment, mode, chain_id, account, deadline, signature)
       VALUES ('testnet', 'merkle_signer', 11155111, '0x00000000000000000000000000000000000000aa', 1, '0xsig')`,
    );
    await pool.query(
      `INSERT INTO airdrop_record (environment, campaign_id, account, chain_id, amount_wei, tx_hash, block_number)
       VALUES ('testnet', '1', '0x00000000000000000000000000000000000000aa', 11155111, 1, '0xtx', 1)`,
    );
    await pool.query(
      `INSERT INTO solana_binding (environment, pool_id, solana_pubkey, evm_address, base58_address)
       VALUES ('testnet', '1', decode('${'00'.repeat(32)}', 'hex'), '0x00000000000000000000000000000000000000aa', 'addr')`,
    );
    await pool.query(
      `INSERT INTO voucher_record (environment, pool_id, voucher_id, evm_address, solana_pubkey, amount_wei, tx_hash, block_number)
       VALUES ('testnet', '1', '0x01', '0x00000000000000000000000000000000000000aa', decode('${'00'.repeat(32)}', 'hex'), 1, '0xtx', 1)`,
    );
  }

  it('imports inactive snapshots, activates them once and never overwrites approvals', async () => {
    const pool = getPool();
    const { dir, snapshot } = productionSnapshot();
    const imported = await importValidatedSnapshot(pool, 'testnet', snapshot, { activate: false });
    expect(imported).toEqual({ snapshotId: imported.snapshotId, created: true, active: false });

    await expect(
      activateSnapshot(pool, {
        environment: 'testnet',
        campaignId: 2n,
        approvedBy: 'ops',
        approvalRef: 'ref',
      }),
    ).rejects.toMatchObject({ code: 'NOT_FOUND', status: 404 });
    await expect(
      activateSnapshot(pool, {
        environment: 'testnet',
        campaignId: 1n,
        snapshotId: imported.snapshotId + 100,
        approvedBy: 'ops',
        approvalRef: 'ref',
      }),
    ).rejects.toMatchObject({ code: 'NOT_FOUND', status: 404 });

    const activated = await activateSnapshot(pool, {
      environment: 'testnet',
      campaignId: 1n,
      snapshotId: imported.snapshotId,
      approvedBy: 'ops',
      approvalRef: 'TICKET-1',
    });
    expect(activated).toMatchObject({
      id: imported.snapshotId,
      active: true,
      approvedBy: 'ops',
      approvalRef: 'TICKET-1',
    });

    const repeated = await activateSnapshot(pool, {
      environment: 'testnet',
      campaignId: 1n,
      approvedBy: 'other',
      approvalRef: 'TICKET-2',
    });
    expect(repeated.approvedBy).toBe('ops');
    expect(repeated.approvalRef).toBe('TICKET-1');

    const sameImport = await importValidatedSnapshot(pool, 'testnet', snapshot, {
      activate: true,
      approvedBy: 'someone',
      approvalRef: 'TICKET-3',
    });
    expect(sameImport).toEqual({
      snapshotId: imported.snapshotId,
      created: false,
      active: true,
    });
    const { rows } = await pool.query<{ approved_by: string; approval_ref: string }>(
      'SELECT approved_by, approval_ref FROM airdrop_snapshot WHERE id = $1',
      [imported.snapshotId],
    );
    expect(rows[0]).toEqual({ approved_by: 'ops', approval_ref: 'TICKET-1' });
    expect(dir).toBe(snapshot.sourceDir);
  });

  it('activates an existing inactive snapshot on repeated import and enforces production approvals', async () => {
    const pool = getPool();
    const { snapshot } = productionSnapshot();
    await expect(
      importValidatedSnapshot(pool, 'testnet', snapshot, { activate: true }),
    ).rejects.toMatchObject({ code: 'INVALID_REQUEST', status: 400 });

    const imported = await importValidatedSnapshot(pool, 'testnet', snapshot, { activate: false });
    await expect(
      importValidatedSnapshot(pool, 'testnet', snapshot, { activate: true }),
    ).rejects.toMatchObject({ code: 'INVALID_REQUEST', status: 400 });

    const activated = await importValidatedSnapshot(pool, 'testnet', snapshot, {
      activate: true,
      approvedBy: 'ops',
      approvalRef: 'ref',
    });
    expect(activated).toEqual({ snapshotId: imported.snapshotId, created: false, active: true });
    const { rows } = await pool.query<{ active: boolean; approved_by: string }>(
      'SELECT active, approved_by FROM airdrop_snapshot WHERE id = $1',
      [imported.snapshotId],
    );
    expect(rows[0]).toEqual({ active: true, approved_by: 'ops' });
  });

  it('refuses activation while claim state exists and reports all six counts', async () => {
    const pool = getPool();
    const { snapshot } = productionSnapshot();
    const imported = await importValidatedSnapshot(pool, 'testnet', snapshot, { activate: false });
    await insertState(pool, imported.snapshotId);

    let error: unknown;
    try {
      await importValidatedSnapshot(pool, 'testnet', snapshot, {
        activate: true,
        approvedBy: 'ops',
        approvalRef: 'ref',
      });
    } catch (caught) {
      error = caught;
    }
    expect(error).toMatchObject({ code: 'INVALID_REQUEST', status: 409 });
    expect((error as { details: { counts: Record<string, string> } }).details.counts).toEqual({
      chain_locks: '1',
      chain_leases: '0',
      intents: '1',
      authorizations: '1',
      claims: '1',
      bindings: '1',
      vouchers: '1',
    });
    await expect(
      activateSnapshot(pool, {
        environment: 'testnet',
        campaignId: 1n,
        approvedBy: 'ops',
        approvalRef: 'ref',
      }),
    ).rejects.toMatchObject({ code: 'INVALID_REQUEST', status: 409 });
  });

  it('rejects same-directory replacement and replaces inactive empty snapshots in place', async () => {
    const pool = getPool();
    const first = productionSnapshot('2026-12-27T00:00:00Z');
    const imported = await importValidatedSnapshot(pool, 'testnet', first.snapshot, {
      activate: false,
    });

    const summaryPath = join(first.dir, 'summary.json');
    const summary = JSON.parse(readFileSync(summaryPath, 'utf8')) as Record<string, unknown>;
    summary.snapshot_utc = '2026-12-28T00:00:00Z';
    writeFileSync(summaryPath, JSON.stringify(summary, null, 2));
    rewriteManifestHash(first.dir, 'summary.json');
    const manifestPath = join(first.dir, 'merkle', 'claim_manifest.json');
    const manifest = JSON.parse(readFileSync(manifestPath, 'utf8')) as Record<string, unknown>;
    manifest.snapshotUtc = '2026-12-28T00:00:00Z';
    writeFileSync(manifestPath, JSON.stringify(manifest, null, 2));
    writeProductionReview(first.dir);
    const tampered = loadValidatedSnapshot(first.dir, 'production');
    expect(tampered.manifestSha256).not.toBe(first.snapshot.manifestSha256);
    await expect(
      importValidatedSnapshot(pool, 'testnet', tampered, { activate: false }),
    ).rejects.toMatchObject({ code: 'INVALID_REQUEST', status: 409 });

    await pool.query(
      `INSERT INTO airdrop_evm_allocation
         (environment, campaign_id, account, amount_usd, amount_wei, tier, primary_chain, protocols, proof, leaf_hash)
       VALUES ('testnet', '1', '0x00000000000000000000000000000000000000dd', '1', '1', 'T', 'ethereum', '{}', '{}', '0x00')`,
    );
    await pool.query(
      `INSERT INTO airdrop_solana_allocation
         (environment, pool_id, solana_pubkey, solana_address, voucher_id, amount_usd, amount_wei, tier, protocols)
       VALUES ('testnet', '1', decode('${'ff'.repeat(32)}', 'hex'), 'stale', NULL, '1', '1', 'T', '{}')`,
    );
    const second = productionSnapshot('2026-12-29T00:00:00Z');
    const replaced = await importValidatedSnapshot(pool, 'testnet', second.snapshot, {
      activate: false,
    });
    expect(replaced).toEqual({
      snapshotId: imported.snapshotId,
      created: false,
      active: false,
    });
    const { rows } = await pool.query<Record<string, unknown>>(
      'SELECT * FROM airdrop_snapshot WHERE id = $1',
      [imported.snapshotId],
    );
    expect(rows[0]).toMatchObject({
      manifest_sha256: second.snapshot.manifestSha256,
      source_dir: second.snapshot.sourceDir,
      active: false,
      approved_by: null,
      approval_ref: null,
      approved_at: null,
    });
    const evmAlloc = await pool.query<{ count: string }>(
      `SELECT count(*)::text AS count FROM airdrop_evm_allocation
       WHERE environment = 'testnet' AND campaign_id = '1'`,
    );
    expect(evmAlloc.rows[0]?.count).toBe(String(second.snapshot.allocations.length));
    const staleEvm = await pool.query(
      `SELECT 1 FROM airdrop_evm_allocation WHERE account = '0x00000000000000000000000000000000000000dd'`,
    );
    expect(staleEvm.rows).toHaveLength(0);
    const solAlloc = await pool.query<{ count: string }>(
      `SELECT count(*)::text AS count FROM airdrop_solana_allocation WHERE environment = 'testnet' AND pool_id = '1'`,
    );
    expect(solAlloc.rows[0]?.count).toBe(String(second.snapshot.solanaAllocations.length));
    const staleSol = await pool.query(
      `SELECT 1 FROM airdrop_solana_allocation WHERE solana_address = 'stale'`,
    );
    expect(staleSol.rows).toHaveLength(0);
  });

  it('replaces and activates a different directory snapshot in place while preserving its id', async () => {
    const pool = getPool();
    const first = productionSnapshot('2026-12-27T00:00:00Z');
    const imported = await importValidatedSnapshot(pool, 'testnet', first.snapshot, {
      activate: false,
    });
    const second = productionSnapshot('2026-12-29T00:00:00Z');
    await expect(
      importValidatedSnapshot(pool, 'testnet', second.snapshot, {
        activate: true,
      }),
    ).rejects.toMatchObject({ code: 'INVALID_REQUEST', status: 400 });
    const replaced = await importValidatedSnapshot(pool, 'testnet', second.snapshot, {
      activate: true,
      approvedBy: 'ops',
      approvalRef: 'TICKET-9',
    });
    expect(replaced).toEqual({
      snapshotId: imported.snapshotId,
      created: false,
      active: true,
    });
    const { rows } = await pool.query<Record<string, unknown>>(
      'SELECT * FROM airdrop_snapshot WHERE id = $1',
      [imported.snapshotId],
    );
    expect(rows[0]).toMatchObject({
      active: true,
      approved_by: 'ops',
      approval_ref: 'TICKET-9',
      manifest_sha256: second.snapshot.manifestSha256,
    });
    expect(rows[0]?.approved_at).not.toBeNull();
  });

  it('refuses replacement of an active snapshot or when claim state exists', async () => {
    const pool = getPool();
    const first = productionSnapshot('2026-12-27T00:00:00Z');
    await importValidatedSnapshot(pool, 'testnet', first.snapshot, {
      activate: true,
      approvedBy: 'ops',
      approvalRef: 'ref',
    });
    const second = productionSnapshot('2026-12-29T00:00:00Z');
    await expect(
      importValidatedSnapshot(pool, 'testnet', second.snapshot, { activate: false }),
    ).rejects.toMatchObject({ code: 'INVALID_REQUEST', status: 409 });

    const cleanPool = getPool();
    await cleanPool.query(`TRUNCATE ${CLAIM_TABLES.join(', ')}`);
    const imported = await importValidatedSnapshot(cleanPool, 'testnet', first.snapshot, {
      activate: false,
    });
    await cleanPool.query(
      `INSERT INTO airdrop_chain_lock (environment, campaign_id, account, target_chain_id)
       VALUES ('testnet', '1', '0x00000000000000000000000000000000000000aa', 11155111)`,
    );
    await expect(
      importValidatedSnapshot(cleanPool, 'testnet', second.snapshot, { activate: false }),
    ).rejects.toMatchObject({ code: 'INVALID_REQUEST', status: 409 });
    expect(imported.created).toBe(true);
  });

  it('rejects mutations of active snapshot and allocation rows', async () => {
    const pool = getPool();
    const first = productionSnapshot();
    await importValidatedSnapshot(pool, 'testnet', first.snapshot, {
      activate: true,
      approvedBy: 'ops',
      approvalRef: 'ref',
    });

    await expect(
      pool.query(`UPDATE airdrop_snapshot SET merkle_root = $1`, [`0x${'11'.repeat(32)}`]),
    ).rejects.toThrow(/active airdrop snapshots are immutable/);
    await expect(
      pool.query(`DELETE FROM airdrop_snapshot WHERE environment = 'testnet'`),
    ).rejects.toThrow(/active airdrop snapshots are immutable/);
    await expect(pool.query(`UPDATE airdrop_evm_allocation SET amount_wei = '1'`)).rejects.toThrow(
      /active airdrop allocations are immutable/,
    );
    await expect(
      pool.query(`DELETE FROM airdrop_evm_allocation WHERE environment = 'testnet'`),
    ).rejects.toThrow(/active airdrop allocations are immutable/);
    await expect(
      pool.query(
        `INSERT INTO airdrop_evm_allocation
           (environment, campaign_id, account, amount_usd, amount_wei, tier, primary_chain, protocols, proof, leaf_hash)
         VALUES ('testnet', '1', '0x00000000000000000000000000000000000000dd', '1', '1', 'T', 'ethereum', '{}', '{}', '0x00')`,
      ),
    ).rejects.toThrow(/active airdrop allocations are immutable/);
    await expect(
      pool.query(`UPDATE airdrop_solana_allocation SET amount_wei = '1'`),
    ).rejects.toThrow(/active airdrop allocations are immutable/);
    await expect(
      pool.query(`DELETE FROM airdrop_solana_allocation WHERE environment = 'testnet'`),
    ).rejects.toThrow(/active airdrop allocations are immutable/);
    await expect(
      pool.query(
        `INSERT INTO airdrop_solana_allocation
           (environment, pool_id, solana_pubkey, solana_address, voucher_id, amount_usd, amount_wei, tier, protocols)
         VALUES ('testnet', '1', decode('${'ee'.repeat(32)}', 'hex'), 'extra', '0x${'ee'.repeat(32)}', '1', '1', 'T', '{}')`,
      ),
    ).rejects.toThrow(/active airdrop allocations are immutable/);
  });

  it('keeps active claim rows immutable except for audited orphan and reinstate transitions', async () => {
    const pool = getPool();
    await pool.query(
      `INSERT INTO airdrop_record
         (environment, campaign_id, account, chain_id, amount_wei, tx_hash, block_number, block_hash, log_index)
       VALUES ('testnet', '1', $1, 11155111, '10', $2, 90, $3, 0)`,
      [FIXTURE_EVM_0, `0x${'aa'.repeat(32)}`, `0x${'bb'.repeat(32)}`],
    );
    await expect(
      pool.query(`UPDATE airdrop_record SET tx_hash = $1`, [`0x${'cc'.repeat(32)}`]),
    ).rejects.toThrow(/active airdrop_record rows are immutable/);
    await expect(pool.query('DELETE FROM airdrop_record')).rejects.toThrow(
      /airdrop_record rows cannot be deleted/,
    );
    await pool.query('UPDATE airdrop_record SET orphaned_at = now()');
    await expect(
      pool.query(`UPDATE airdrop_record SET orphaned_at = NULL, tx_hash = $1`, [
        `0x${'dd'.repeat(32)}`,
      ]),
    ).resolves.toMatchObject({ rowCount: 1 });
    const audit = await pool.query<{ action: string }>(
      'SELECT action FROM airdrop_reorg_audit ORDER BY id',
    );
    expect(audit.rows).toEqual([{ action: 'orphaned' }, { action: 'reinstated' }]);
    await expect(pool.query(`UPDATE airdrop_reorg_audit SET action = 'orphaned'`)).rejects.toThrow(
      /airdrop_reorg_audit rows are append-only/,
    );
    await expect(pool.query('DELETE FROM airdrop_reorg_audit')).rejects.toThrow(
      /airdrop_reorg_audit rows are append-only/,
    );
  });

  it('backfills missing voucher ids idempotently and uses point lookups', async () => {
    const pool = getPool();
    const pubkeys: Buffer[] = [];
    for (let index = 0; index < 3; index += 1) {
      const pubkey = Buffer.alloc(32, index + 1);
      pubkeys.push(pubkey);
      await pool.query(
        `INSERT INTO airdrop_solana_allocation
           (environment, pool_id, solana_pubkey, solana_address, voucher_id, amount_usd, amount_wei, tier, protocols)
         VALUES ('testnet', '1', $1, $2, NULL, '1', '1', 'T', '{}')`,
        [pubkey, `addr-${index}`],
      );
    }
    expect(await countMissingVoucherIds(pool)).toBe(3);
    expect(await backfillVoucherIds(pool, 2)).toBe(3);
    expect(await countMissingVoucherIds(pool)).toBe(0);
    expect(await backfillVoucherIds(pool, 2)).toBe(0);
    const { rows } = await pool.query<{ solana_pubkey: Buffer; voucher_id: string }>(
      'SELECT solana_pubkey, voucher_id FROM airdrop_solana_allocation ORDER BY solana_address',
    );
    for (const row of rows) {
      const hex = `0x${Buffer.from(row.solana_pubkey).toString('hex')}` as Hex;
      expect(row.voucher_id).toBe(voucherIdFor(1n, hex));
    }

    const voucherId = voucherIdFor(1n, `0x${pubkeys[0]!.toString('hex')}` as Hex);
    const db = {
      query: vi.fn(async () => ({
        rows: [
          {
            environment: 'testnet',
            pool_id: '1',
            solana_pubkey: pubkeys[0]!,
            solana_address: 'addr-0',
            voucher_id: voucherId,
            amount_usd: '1',
            amount_wei: '1',
            tier: 'T',
            protocols: [],
          },
        ],
      })),
    };
    const found = await findSolanaAllocationByVoucherId(db as never, 'testnet', 1n, voucherId);
    expect(found?.solanaAddress).toBe('addr-0');
    expect(db.query).toHaveBeenCalledTimes(1);
    const missingDb = {
      query: vi.fn(async () => ({ rows: [] })),
    };
    expect(
      await findSolanaAllocationByVoucherId(missingDb as never, 'testnet', 1n, voucherId),
    ).toBeNull();
    expect(missingDb.query).toHaveBeenCalledTimes(1);

    const { rows: indexRows } = await pool.query<{ indexdef: string }>(
      `SELECT indexdef FROM pg_indexes
       WHERE schemaname = 'public' AND indexname = 'solana_binding_env_evm_idx'`,
    );
    expect(indexRows).toHaveLength(1);
    expect(indexRows[0]?.indexdef).toContain('(environment, evm_address)');
  });

  it('lists Solana voucher rows for an EVM address in one joined query', async () => {
    const pool = getPool();
    const evmAddress = FIXTURE_EVM_0;
    const pubkeyA = Buffer.alloc(32, 0x11);
    const pubkeyB = Buffer.alloc(32, 0x22);
    const voucherA = voucherIdFor(1n, `0x${pubkeyA.toString('hex')}` as Hex);
    const voucherB = voucherIdFor(1n, `0x${pubkeyB.toString('hex')}` as Hex);
    for (const [pubkey, voucher, address] of [
      [pubkeyA, voucherA, 'addr-a'],
      [pubkeyB, voucherB, 'addr-b'],
    ] as const) {
      await pool.query(
        `INSERT INTO airdrop_solana_allocation
           (environment, pool_id, solana_pubkey, solana_address, voucher_id, amount_usd, amount_wei, tier, protocols)
         VALUES ('testnet', '1', $1, $2, $3, '25', '25000000000000000000', 'T3', '{pump_fun}')`,
        [pubkey, address, voucher],
      );
      await pool.query(
        `INSERT INTO solana_binding
           (environment, pool_id, solana_pubkey, evm_address, base58_address)
         VALUES ('testnet', '1', $1, $2, $3)`,
        [pubkey, evmAddress, address],
      );
    }
    await pool.query(
      `INSERT INTO voucher_record
         (environment, pool_id, voucher_id, evm_address, solana_pubkey, amount_wei, tx_hash, block_number)
       VALUES ('testnet', '1', $1, $2, $3, '25000000000000000000', $4, 90)`,
      [voucherB, evmAddress, pubkeyB, `0x${'bb'.repeat(32)}`],
    );
    const rows = await listSolanaVoucherRowsForEvm(pool, 'testnet', evmAddress, 1n);
    expect(rows).toHaveLength(2);
    const byAddress = new Map(rows.map((row) => [row.solanaAddress, row]));
    expect(byAddress.get('addr-a')).toMatchObject({
      voucherId: voucherA,
      amountUsd: '25',
      amountWei: 25_000_000_000_000_000_000n,
      tier: 'T3',
      protocols: ['pump_fun'],
      txHash: null,
    });
    expect(byAddress.get('addr-b')).toMatchObject({
      voucherId: voucherB,
      txHash: `0x${'bb'.repeat(32)}`,
    });
    expect(
      await listSolanaVoucherRowsForEvm(
        pool,
        'testnet',
        '0x0000000000000000000000000000000000000099',
        1n,
      ),
    ).toEqual([]);
    const pubkeyC = Buffer.alloc(32, 0x33);
    const voucherC = voucherIdFor(2n, `0x${pubkeyC.toString('hex')}` as Hex);
    await pool.query(
      `INSERT INTO airdrop_solana_allocation
         (environment, pool_id, solana_pubkey, solana_address, voucher_id, amount_usd, amount_wei, tier, protocols)
       VALUES ('testnet', '2', $1, 'addr-c', $2, '25', '25000000000000000000', 'T3', '{pump_fun}')`,
      [pubkeyC, voucherC],
    );
    await pool.query(
      `INSERT INTO solana_binding
         (environment, pool_id, solana_pubkey, evm_address, base58_address)
       VALUES ('testnet', '2', $1, $2, 'addr-c')`,
      [pubkeyC, evmAddress],
    );
    expect(await listSolanaVoucherRowsForEvm(pool, 'testnet', evmAddress, 1n)).toHaveLength(2);
    const otherPool = await listSolanaVoucherRowsForEvm(pool, 'testnet', evmAddress, 2n);
    expect(otherPool).toHaveLength(1);
    expect(otherPool[0]?.solanaAddress).toBe('addr-c');
  });

  it('records signed authorizations and intent responses atomically', async () => {
    const pool = getPool();
    const { snapshot } = productionSnapshot();
    const imported = await importValidatedSnapshot(pool, 'testnet', snapshot, { activate: false });
    await pool.query(
      `INSERT INTO airdrop_intent
         (environment, action, actor, nonce, request_hash, snapshot_id, manifest_sha256, deadline)
       VALUES ('testnet', 'merkle_authorize', $1, '0x01', 'hash', $2, $3, 100)`,
      [FIXTURE_EVM_0, imported.snapshotId, snapshot.manifestSha256],
    );
    const response = { ok: true };
    await recordSignedAuthorization(
      pool,
      {
        environment: 'testnet',
        mode: 'merkle_signer',
        chainId: 11155111,
        account: FIXTURE_EVM_0,
        voucherId: null,
        deadline: 100,
        signature: `0x${'aa'.repeat(65)}`,
        action: 'merkle_authorize',
        nonce: '0x01',
      },
      response,
    );
    const auth = await pool.query<{ signature: string }>(
      'SELECT signature FROM airdrop_authorization WHERE account = $1',
      [FIXTURE_EVM_0],
    );
    expect(auth.rows[0]?.signature).toBe(`0x${'aa'.repeat(65)}`);
    const intent = await pool.query<{ response_json: unknown }>(
      'SELECT response_json FROM airdrop_intent WHERE actor = $1',
      [FIXTURE_EVM_0],
    );
    expect(intent.rows[0]?.response_json).toEqual(response);

    await expect(
      recordSignedAuthorization(
        pool,
        {
          environment: 'testnet',
          mode: 'voucher',
          chainId: 11155111,
          account: FIXTURE_EVM_0,
          voucherId: `0x${'11'.repeat(32)}`,
          deadline: 100,
          signature: `0x${'bb'.repeat(65)}`,
          action: 'voucher_authorize',
          nonce: '0x99',
        },
        response,
      ),
    ).rejects.toThrow(/lost its row/);
    const rolledBack = await pool.query<{ count: string }>(
      `SELECT count(*)::text AS count FROM airdrop_authorization WHERE signature = $1`,
      [`0x${'bb'.repeat(65)}`],
    );
    expect(rolledBack.rows[0]?.count).toBe('0');
  });
});

describe('listSolanaVoucherRowsForEvm voucher_id projection', () => {
  it('reuses a.voucher_id lowercased and falls back to voucherIdFor when null', async () => {
    const queries: string[] = [];
    const pubkeyPresent = Buffer.alloc(32, 0x11);
    const pubkeyMissing = Buffer.alloc(32, 0x22);
    const storedUpper = `0x${'AB'.repeat(32)}`;
    const db = {
      query: async (sql: string) => {
        queries.push(sql);
        return {
          rows: [
            {
              pool_id: '1',
              solana_pubkey: pubkeyPresent,
              base58_address: 'addr-present',
              evm_address: FIXTURE_EVM_0,
              created_at: '2026-01-01T00:00:00.000Z',
              amount_usd: '10',
              amount_wei: '10',
              tier: 'T1',
              protocols: [],
              voucher_id: storedUpper,
              voucher_tx_hash: null,
            },
            {
              pool_id: '1',
              solana_pubkey: pubkeyMissing,
              base58_address: 'addr-missing',
              evm_address: FIXTURE_EVM_0,
              created_at: '2026-01-01T00:00:00.000Z',
              amount_usd: '20',
              amount_wei: '20',
              tier: 'T2',
              protocols: [],
              voucher_id: null,
              voucher_tx_hash: null,
            },
          ],
        };
      },
    };

    const rows = await listSolanaVoucherRowsForEvm(db as never, 'testnet', FIXTURE_EVM_0, 1n);
    expect((queries[0] ?? '').split('FROM')[0]).toMatch(/\ba\.voucher_id\b/);
    expect(rows[0]?.voucherId).toBe(storedUpper.toLowerCase());
    expect(rows[1]?.voucherId).toBe(voucherIdFor(1n, `0x${pubkeyMissing.toString('hex')}` as Hex));
  });
});
