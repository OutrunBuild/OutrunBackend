import { privateKeyToAccount } from 'viem/accounts';
import { describe, expect, it } from 'vitest';

import {
  CREATE_REFERRAL_CODE_TYPES,
  REFERRAL_CREATE_ACTION,
  referralTypedDataDomain,
  type CreateReferralCodeProof,
} from '../../src/referral/auth.ts';
import {
  createOrGetReferralCode,
  findReferralCodeByAddress,
  findReferralCodeByCode,
  readReferralCodesSnapshot,
  restoreReferralCodes,
} from '../../src/referral/store.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
const describeDb = describe.skipIf(!databaseUrl);

const ACCOUNT_A = privateKeyToAccount(
  '0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80',
);
const ACCOUNT_B = privateKeyToAccount(
  '0x59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d',
);

async function makeProof(
  account: ReturnType<typeof privateKeyToAccount>,
  nonceByte: string,
): Promise<CreateReferralCodeProof> {
  const nonce = `0x${nonceByte.repeat(32)}` as `0x${string}`;
  const deadline = Math.floor(Date.now() / 1000) + 300;
  const signature = await account.signTypedData({
    domain: referralTypedDataDomain(11155111),
    types: CREATE_REFERRAL_CODE_TYPES,
    primaryType: 'CreateReferralCode',
    message: {
      appDomain: 'outrun.build',
      account: account.address,
      action: REFERRAL_CREATE_ACTION,
      nonce,
      deadline: BigInt(deadline),
    },
  });
  return {
    account: account.address.toLowerCase() as `0x${string}`,
    appDomain: 'outrun.build',
    chainId: 11155111,
    nonce,
    deadline,
    signature,
  };
}

describeDb('referral_codes store (Postgres)', () => {
  const getPool = useDbSuite(['referral_codes']);

  it('creates a permanent code, returns idempotently on double-submit and concurrent races', async () => {
    const pool = getPool();
    const proof = await makeProof(ACCOUNT_A, '11');
    const results = await Promise.all([
      createOrGetReferralCode(pool, proof),
      createOrGetReferralCode(pool, proof),
      createOrGetReferralCode(pool, proof),
    ]);
    const createdCount = results.filter((r) => r.created).length;
    expect(createdCount).toBe(1);
    const codes = new Set(results.map((r) => r.row.code));
    expect(codes.size).toBe(1);

    const code = results[0]!.row.code;
    const byCode = await findReferralCodeByCode(pool, code);
    const byAddr = await findReferralCodeByAddress(pool, proof.account);
    expect(byCode).toEqual(byAddr);
    expect(byCode?.signature).toBe(proof.signature.toLowerCase());
  });

  it('retries automatically when random code collides with another account PK', async () => {
    const pool = getPool();
    const proofA = await makeProof(ACCOUNT_A, '22');
    const proofB = await makeProof(ACCOUNT_B, '33');

    const first = await createOrGetReferralCode(pool, proofA, {
      generateCode: () => 'AAAAAAAA',
    });
    expect(first.created).toBe(true);
    expect(first.row.code).toBe('AAAAAAAA');

    const sequence = ['AAAAAAAA', 'AAAAAAAA', 'BBBBBBBB'];
    let idx = 0;
    const second = await createOrGetReferralCode(pool, proofB, {
      generateCode: () => sequence[idx++]!,
    });
    expect(second.created).toBe(true);
    expect(second.row.code).toBe('BBBBBBBB');
    expect(idx).toBe(3);
  });

  it('restores snapshots idempotently and rolls back on divergent code/address conflicts', async () => {
    const pool = getPool();
    const proofA = await makeProof(ACCOUNT_A, '44');
    const proofB = await makeProof(ACCOUNT_B, '55');
    await createOrGetReferralCode(pool, proofA, { generateCode: () => '22222222' });
    await createOrGetReferralCode(pool, proofB, { generateCode: () => '33333333' });

    const snapshot = await readReferralCodesSnapshot(pool);
    expect(snapshot).toHaveLength(2);

    // Wipe and restore cleanly
    await pool.query('TRUNCATE referral_codes');
    const restored = await restoreReferralCodes(pool, snapshot);
    expect(restored).toEqual({ total: 2, inserted: 2, alreadyPresent: 0 });

    // Re-running restore is idempotent
    const second = await restoreReferralCodes(pool, snapshot);
    expect(second).toEqual({ total: 2, inserted: 0, alreadyPresent: 2 });

    // Divergent mapping (same address, different code) must fail and roll back
    const badRow = { ...snapshot[0]!, code: '99999999' };
    await expect(restoreReferralCodes(pool, [badRow])).rejects.toThrow(/restore conflict/);
    const afterRollback = await readReferralCodesSnapshot(pool);
    expect(afterRollback).toEqual(snapshot);
  });
});
