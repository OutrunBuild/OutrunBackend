import { createHash } from 'node:crypto';
import { gzipSync } from 'node:zlib';

import fc from 'fast-check';
import { privateKeyToAccount } from 'viem/accounts';
import { describe, expect, it } from 'vitest';

import {
  CREATE_REFERRAL_CODE_TYPES,
  normalizeEvmAddress,
  REFERRAL_CREATE_ACTION,
  referralTypedDataDomain,
  validateCreateReferralCodeProof,
  verifyCreateReferralCodeSignature,
} from '../../src/referral/auth.ts';
import {
  ReferralBackupIntegrityError,
  serializeReferralSnapshot,
  verifyReferralSnapshotPayload,
  type ReferralBackupManifest,
} from '../../src/referral/backup.ts';
import {
  generateReferralCode,
  normalizeReferralCode,
  REFERRAL_CODE_ALPHABET,
  REFERRAL_CODE_LENGTH,
  REFERRAL_CODE_PATTERN,
} from '../../src/referral/code.ts';
import { awsUriEncode, signAwsV4Request } from '../../src/referral/r2-client.ts';
import type { ReferralCodeRow } from '../../src/referral/store.ts';

const TEST_ACCOUNT = privateKeyToAccount(
  '0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80',
);
const OTHER_ACCOUNT = privateKeyToAccount(
  '0x59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d',
);

const fiveBytesArb = fc.uint8Array({ minLength: 5, maxLength: 5 });

describe('referral code property invariants', () => {
  it('maps every 5-byte entropy value bijectively to a valid 8-char Crockford Base32 code', () => {
    fc.assert(
      fc.property(fiveBytesArb, fiveBytesArb, (a, b) => {
        const codeA = generateReferralCode(() => a);
        const codeB = generateReferralCode(() => b);

        expect(codeA).toHaveLength(REFERRAL_CODE_LENGTH);
        expect(REFERRAL_CODE_PATTERN.test(codeA)).toBe(true);
        for (const ch of codeA) {
          expect(REFERRAL_CODE_ALPHABET.includes(ch)).toBe(true);
        }
        // Zero ambiguous characters I, L, O, U
        expect(/[ILOU]/.test(codeA)).toBe(false);

        const sameBytes = a.every((byte, idx) => byte === b[idx]);
        expect(codeA === codeB).toBe(sameBytes);
      }),
      { numRuns: 500 },
    );
  });

  it('normalization is idempotent and completely disjoint from 0x EVM address space', () => {
    fc.assert(
      fc.property(fc.string({ maxLength: 64 }), (raw) => {
        const first = normalizeReferralCode(raw);
        if (first === null) return;
        expect(normalizeReferralCode(first)).toBe(first);
        expect(normalizeReferralCode(`  ${first.toLowerCase()}  `)).toBe(first);
        expect(normalizeEvmAddress(first)).toBeNull();
      }),
      { numRuns: 500 },
    );

    const addressArb = fc
      .uint8Array({ minLength: 20, maxLength: 20 })
      .map((bytes) => `0x${Buffer.from(bytes).toString('hex')}`);

    fc.assert(
      fc.property(addressArb, (addr) => {
        expect(normalizeReferralCode(addr)).toBeNull();
      }),
      { numRuns: 200 },
    );
  });

  it('EIP-712 proof verification accepts valid proofs and rejects any single-field tampering', async () => {
    const allowedChains = new Set([1, 8453, 56, 11155111, 84532, 421614]);
    const chainIdArb = fc.constantFrom(1, 8453, 56, 11155111, 84532, 421614);
    const nonceArb = fc
      .uint8Array({ minLength: 32, maxLength: 32 })
      .map((b) => `0x${Buffer.from(b).toString('hex')}` as `0x${string}`);

    await fc.assert(
      fc.asyncProperty(
        chainIdArb,
        nonceArb,
        fc.integer({ min: 1, max: 590 }),
        async (chainId, nonce, ttl) => {
          const nowSec = 1_800_000_000;
          const deadline = nowSec + ttl;
          const appDomain = 'outrun.build';
          const signature = await TEST_ACCOUNT.signTypedData({
            domain: referralTypedDataDomain(chainId),
            types: CREATE_REFERRAL_CODE_TYPES,
            primaryType: 'CreateReferralCode',
            message: {
              appDomain,
              account: TEST_ACCOUNT.address,
              action: REFERRAL_CREATE_ACTION,
              nonce,
              deadline: BigInt(deadline),
            },
          });

          const baseProof = {
            account: TEST_ACCOUNT.address.toLowerCase() as `0x${string}`,
            appDomain,
            chainId,
            nonce,
            deadline,
            signature,
          };

          const ok = await validateCreateReferralCodeProof(baseProof, {
            expectedAppDomain: appDomain,
            allowedChainIds: allowedChains,
            nowSeconds: nowSec,
          });
          expect(ok.ok).toBe(true);

          // Wrong signer/account claim must fail
          expect(
            await verifyCreateReferralCodeSignature({
              ...baseProof,
              account: OTHER_ACCOUNT.address.toLowerCase() as `0x${string}`,
            }),
          ).toBe(false);

          // Tampered deadline must fail
          expect(
            await verifyCreateReferralCodeSignature({
              ...baseProof,
              deadline: deadline + 1,
            }),
          ).toBe(false);

          // Tampered domain must fail
          expect(
            await verifyCreateReferralCodeSignature({
              ...baseProof,
              appDomain: 'evil.example',
            }),
          ).toBe(false);

          // Flipped nibble in signature must fail
          const flippedLast = signature.endsWith('0') ? '1' : '0';
          const tamperedSig = `${signature.slice(0, -1)}${flippedLast}` as `0x${string}`;
          expect(
            await verifyCreateReferralCodeSignature({
              ...baseProof,
              signature: tamperedSig,
            }),
          ).toBe(false);
        },
      ),
      { numRuns: 20 },
    );
  });

  it('backup snapshot serialization round-trips and detects any byte tampering', async () => {
    const nonce = `0x${'ab'.repeat(32)}` as `0x${string}`;
    const deadline = 1_800_000_300;
    const signature = await TEST_ACCOUNT.signTypedData({
      domain: referralTypedDataDomain(11155111),
      types: CREATE_REFERRAL_CODE_TYPES,
      primaryType: 'CreateReferralCode',
      message: {
        appDomain: 'outrun.build',
        account: TEST_ACCOUNT.address,
        action: REFERRAL_CREATE_ACTION,
        nonce,
        deadline: BigInt(deadline),
      },
    });
    const row: ReferralCodeRow = {
      code: generateReferralCode(() => new Uint8Array([1, 2, 3, 4, 5])),
      address: TEST_ACCOUNT.address.toLowerCase() as `0x${string}`,
      appDomain: 'outrun.build',
      chainId: 11155111,
      nonce,
      deadline,
      signature,
      sigVersion: 1,
      createdAt: '2027-01-01T00:00:00.000000Z',
    };

    const serialized = serializeReferralSnapshot([row]);
    const manifest: ReferralBackupManifest = {
      schemaVersion: 1,
      createdAt: '2027-01-01T03:15:00.000Z',
      rowCount: 1,
      jsonlBytes: serialized.jsonl.byteLength,
      gzipBytes: serialized.gzip.byteLength,
      jsonlSha256: serialized.jsonlSha256,
      gzipSha256: serialized.gzipSha256,
      snapshotKey: 'referral-codes/snapshots/2027/01/01/test.jsonl.gz',
      manifestKey: 'referral-codes/snapshots/2027/01/01/test.manifest.json',
      firstCode: row.code,
      lastCode: row.code,
    };

    const verified = await verifyReferralSnapshotPayload(manifest, serialized.gzip);
    expect(verified).toEqual([row]);

    // Flipping any single byte in the compressed payload must fail verification
    const mutated = new Uint8Array(serialized.gzip);
    mutated[mutated.length - 1] = (mutated[mutated.length - 1]! ^ 0xff) & 0xff;
    await expect(verifyReferralSnapshotPayload(manifest, mutated)).rejects.toThrow(
      ReferralBackupIntegrityError,
    );

    // Re-hashing a forged row with an invalid signature must still fail cryptographic check
    const forgedRow = { ...row, address: OTHER_ACCOUNT.address.toLowerCase() as `0x${string}` };
    const forgedJsonl = Buffer.from(`${JSON.stringify(forgedRow)}\n`, 'utf8');
    const forgedGzip = gzipSync(forgedJsonl, { level: 9 });
    const forgedManifest: ReferralBackupManifest = {
      ...manifest,
      jsonlBytes: forgedJsonl.byteLength,
      gzipBytes: forgedGzip.byteLength,
      jsonlSha256: createHash('sha256').update(forgedJsonl).digest('hex'),
      gzipSha256: createHash('sha256').update(forgedGzip).digest('hex'),
    };
    await expect(verifyReferralSnapshotPayload(forgedManifest, forgedGzip)).rejects.toThrow(
      /invalid EIP-712 signature/,
    );
  });

  it('matches official AWS SigV4 S3 GetObject reference test vector', () => {
    // Official AWS SigV4 S3 Example: GET /test.txt
    // https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html
    const signed = signAwsV4Request({
      method: 'GET',
      url: new URL('https://examplebucket.s3.amazonaws.com/test.txt'),
      headers: {
        range: 'bytes=0-9',
      },
      payloadHash: 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855',
      accessKeyId: 'AKIAIOSFODNN7EXAMPLE',
      secretAccessKey: 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY',
      region: 'us-east-1',
      service: 's3',
      date: new Date('2013-05-24T00:00:00.000Z'),
    });
    expect(signed['x-amz-date']).toBe('20130524T000000Z');
    expect(signed.authorization).toBe(
      'AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41',
    );
    expect(awsUriEncode('a b/c~d-e_f.g', false)).toBe('a%20b/c~d-e_f.g');
    expect(awsUriEncode('a b/c', true)).toBe('a%20b%2Fc');
  });
});
