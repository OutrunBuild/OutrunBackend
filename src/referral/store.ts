import { DatabaseError, type Pool } from 'pg';
import type { Hex } from 'viem';

import type { CreateReferralCodeProof, NormalizedAddress } from './auth.ts';
import { generateReferralCode } from './code.ts';
import { ReferralError } from './errors.ts';

export interface ReferralCodeRow {
  code: string;
  address: NormalizedAddress;
  appDomain: string;
  chainId: number;
  nonce: Hex;
  deadline: number;
  signature: Hex;
  sigVersion: 1;
  createdAt: string;
}

interface RawReferralCodeRow {
  code: string;
  address: string;
  app_domain: string;
  chain_id: number | string;
  nonce: string;
  deadline: string | number;
  signature: string;
  sig_version: number | string;
  created_at_utc: string;
}

const SELECT_COLUMNS = `
  code,
  address,
  app_domain,
  chain_id,
  nonce,
  deadline,
  signature,
  sig_version,
  to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS created_at_utc
`;

function mapRow(raw: RawReferralCodeRow): ReferralCodeRow {
  return {
    code: raw.code,
    address: raw.address.toLowerCase() as NormalizedAddress,
    appDomain: raw.app_domain,
    chainId: Number(raw.chain_id),
    nonce: raw.nonce.toLowerCase() as Hex,
    deadline: Number(raw.deadline),
    signature: raw.signature.toLowerCase() as Hex,
    sigVersion: 1,
    createdAt: raw.created_at_utc,
  };
}

export async function findReferralCodeByCode(
  pool: Pool,
  code: string,
): Promise<ReferralCodeRow | null> {
  const result = await pool.query<RawReferralCodeRow>(
    `SELECT ${SELECT_COLUMNS} FROM referral_codes WHERE code = $1`,
    [code],
  );
  const row = result.rows[0];
  return row === undefined ? null : mapRow(row);
}

export async function findReferralCodeByAddress(
  pool: Pool,
  address: NormalizedAddress,
): Promise<ReferralCodeRow | null> {
  const result = await pool.query<RawReferralCodeRow>(
    `SELECT ${SELECT_COLUMNS} FROM referral_codes WHERE address = $1`,
    [address],
  );
  const row = result.rows[0];
  return row === undefined ? null : mapRow(row);
}

export interface CreateReferralCodeResult {
  row: ReferralCodeRow;
  created: boolean;
}

export interface CreateReferralCodeOptions {
  generateCode?: () => string;
  maxAttempts?: number;
}

const DEFAULT_MAX_CODE_ATTEMPTS = 8;

function isCodePrimaryKeyCollision(error: unknown): boolean {
  if (!(error instanceof DatabaseError)) return false;
  return error.code === '23505' && error.constraint === 'referral_codes_pkey';
}

/**
 * Atomically allocate a random short code for `proof.account` or return the existing row
 * idempotently if the address already has a code. Retries on the astronomically rare random
 * primary-key collision.
 */
export async function createOrGetReferralCode(
  pool: Pool,
  proof: CreateReferralCodeProof,
  options: CreateReferralCodeOptions = {},
): Promise<CreateReferralCodeResult> {
  const generateCode = options.generateCode ?? (() => generateReferralCode());
  const maxAttempts = options.maxAttempts ?? DEFAULT_MAX_CODE_ATTEMPTS;

  for (let attempt = 0; attempt < maxAttempts; attempt += 1) {
    const code = generateCode();
    try {
      const inserted = await pool.query<RawReferralCodeRow>(
        `INSERT INTO referral_codes (
           code, address, app_domain, chain_id, nonce, deadline, signature, sig_version
         )
         VALUES ($1, $2, $3, $4, $5, $6, $7, 1)
         ON CONFLICT (address) DO NOTHING
         RETURNING ${SELECT_COLUMNS}`,
        [
          code,
          proof.account,
          proof.appDomain,
          proof.chainId,
          proof.nonce,
          proof.deadline,
          proof.signature,
        ],
      );
      if (inserted.rows[0] !== undefined) {
        return { row: mapRow(inserted.rows[0]), created: true };
      }
      const existing = await findReferralCodeByAddress(pool, proof.account);
      if (existing !== null) {
        return { row: existing, created: false };
      }
    } catch (error) {
      if (isCodePrimaryKeyCollision(error)) {
        continue;
      }
      throw error;
    }
  }
  throw new ReferralError('SERVICE_UNAVAILABLE', 'failed to allocate unique referral code');
}

/**
 * Read a consistent, deterministically ordered snapshot of all referral_codes rows inside a
 * REPEATABLE READ READ ONLY transaction for R2 disaster recovery export.
 */
export async function readReferralCodesSnapshot(pool: Pool): Promise<ReferralCodeRow[]> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY');
    const result = await client.query<RawReferralCodeRow>(
      `SELECT ${SELECT_COLUMNS}
         FROM referral_codes
         ORDER BY created_at ASC, code ASC`,
    );
    await client.query('COMMIT');
    return result.rows.map(mapRow);
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    client.release();
  }
}

export interface RestoreResult {
  total: number;
  inserted: number;
  alreadyPresent: number;
}

/**
 * Atomically restore verified referral code rows. Uses ON CONFLICT DO NOTHING and verifies
 * that any pre-existing row matches both code and address; a divergent mapping rolls back
 * the entire transaction so restore never silently overwrites or diverges from the backup.
 */
export async function restoreReferralCodes(
  pool: Pool,
  rows: readonly ReferralCodeRow[],
): Promise<RestoreResult> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    let inserted = 0;
    let alreadyPresent = 0;
    for (const row of rows) {
      const insertResult = await client.query<{ code: string }>(
        `INSERT INTO referral_codes (
           code, address, app_domain, chain_id, nonce, deadline, signature, sig_version, created_at
         )
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::timestamptz)
         ON CONFLICT DO NOTHING
         RETURNING code`,
        [
          row.code,
          row.address,
          row.appDomain,
          row.chainId,
          row.nonce,
          row.deadline,
          row.signature,
          row.sigVersion,
          row.createdAt,
        ],
      );
      if (insertResult.rowCount === 1) {
        inserted += 1;
        continue;
      }
      const existing = await client.query<{ code: string; address: string }>(
        `SELECT code, address FROM referral_codes WHERE code = $1 OR address = $2`,
        [row.code, row.address],
      );
      const exactMatch =
        existing.rows.length === 1 &&
        existing.rows[0]!.code === row.code &&
        existing.rows[0]!.address.toLowerCase() === row.address.toLowerCase();
      if (!exactMatch) {
        throw new Error(
          `referral_codes restore conflict for code=${row.code} address=${row.address}`,
        );
      }
      alreadyPresent += 1;
    }
    await client.query('COMMIT');
    return { total: rows.length, inserted, alreadyPresent };
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    client.release();
  }
}
