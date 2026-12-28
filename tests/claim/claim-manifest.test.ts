import { cpSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import type { Hex } from 'viem';
import { afterEach, describe, expect, it } from 'vitest';

import { SnapshotValidationError, loadValidatedSnapshot } from '../../src/claim/manifest.ts';
import {
  buildMerkleRoot,
  decimalUsdToWei,
  decodeBase58,
  decodeSolanaAddress,
  hashLeaf,
  parseWei,
  verifyProof,
  voucherIdFor,
} from '../../src/claim/merkle.ts';
import {
  FIXTURE_GLOBAL,
  MERKLE_ROOT,
  cleanupDir,
  createProductionSnapshotDir,
  rewriteManifestHash,
  sha256,
  writeProductionReview,
} from '../helpers/claim-fixtures.ts';

const created: string[] = [];

afterEach(() => {
  for (const dir of created.splice(0)) cleanupDir(dir);
});

function copyFixture(): string {
  const dir = mkdtempSync(join(tmpdir(), 'claim-manifest-'));
  cpSync(FIXTURE_GLOBAL, dir, { recursive: true });
  created.push(dir);
  return dir;
}

function readJson<T>(dir: string, relativePath: string): T {
  return JSON.parse(readFileSync(join(dir, relativePath), 'utf8')) as T;
}

function writeJson(dir: string, relativePath: string, value: unknown, rehash = true): void {
  writeFileSync(join(dir, relativePath), JSON.stringify(value));
  if (rehash && relativePath !== 'merkle/claim_manifest.json') {
    rewriteManifestHash(dir, relativePath);
  }
}

function mutateJson<T>(
  dir: string,
  relativePath: string,
  mutate: (value: T) => void,
  rehash = true,
): void {
  const value = readJson<T>(dir, relativePath);
  mutate(value);
  writeJson(dir, relativePath, value, rehash);
}

function mutateManifest(dir: string, mutate: (manifest: Record<string, unknown>) => void): void {
  mutateJson<Record<string, unknown>>(dir, 'merkle/claim_manifest.json', mutate, false);
}

function expectSnapshotError(
  dir: string,
  pattern: RegExp,
  mode: 'fixture' | 'production' = 'fixture',
  errorType: 'snapshot' | 'any' = 'snapshot',
): void {
  let caught: unknown;
  try {
    loadValidatedSnapshot(dir, mode);
  } catch (error) {
    caught = error;
  }
  expect(caught).toBeInstanceOf(Error);
  if (errorType === 'snapshot') expect(caught).toBeInstanceOf(SnapshotValidationError);
  expect((caught as Error).message).toMatch(pattern);
}

describe('loadValidatedSnapshot', () => {
  it('validates the shared fixture and production snapshots', () => {
    const fixture = loadValidatedSnapshot(FIXTURE_GLOBAL, 'fixture');
    expect(fixture.merkleRoot).toBe(MERKLE_ROOT);
    expect(fixture.allocations).toHaveLength(3);
    expect(fixture.solanaAllocations).toHaveLength(1);
    expect(fixture.reviewSha256).toBeNull();
    expect(buildMerkleRoot(fixture.allocations.map((row) => row.leafHash))).toBe(MERKLE_ROOT);
    expect(() => loadValidatedSnapshot(FIXTURE_GLOBAL, 'production')).toThrow(/simulation/);

    const productionDir = createProductionSnapshotDir();
    created.push(productionDir);
    const production = loadValidatedSnapshot(productionDir, 'production');
    expect(production.mode).toBe('production');
    expect(production.reviewSha256).toBeTypeOf('string');
    expect(production.summary.simulation).toBe(false);
  });

  it('rejects malformed manifests and file-set mismatches', () => {
    const badJson = copyFixture();
    writeFileSync(join(badJson, 'merkle', 'claim_manifest.json'), '{bad');
    expectSnapshotError(badJson, /not valid JSON/);

    const missingManifest = copyFixture();
    rmSync(join(missingManifest, 'merkle', 'claim_manifest.json'));
    expectSnapshotError(missingManifest, /missing merkle\/claim_manifest.json/);

    const arrayManifest = copyFixture();
    writeFileSync(join(arrayManifest, 'merkle', 'claim_manifest.json'), '[]');
    expectSnapshotError(arrayManifest, /must be an object/);

    const cases: Array<[string, (manifest: Record<string, unknown>) => void, RegExp]> = [
      ['schemaVersion', (m) => (m.schemaVersion = 2), /schemaVersion must be 1/],
      ['campaignId', (m) => (m.campaignId = 2), /campaignId must be 1/],
      ['solanaPoolId', (m) => (m.solanaPoolId = 2), /solanaPoolId must be 1/],
      ['tokenSymbol', (m) => (m.tokenSymbol = 'OTHER'), /tokenSymbol must be crUUSD/],
      ['decimals', (m) => (m.decimals = 17), /decimals must be 18/],
      ['merkleRoot', (m) => (m.merkleRoot = '0x1234'), /bytes32/],
      ['files', (m) => (m.files = []), /manifest\.files must be an object/],
      [
        'files mismatch',
        (m) => {
          const files = m.files as Record<string, string>;
          files['merkle/shards/extra.json'] = 'a'.repeat(64);
        },
        /must exactly cover/,
      ],
      [
        'file hash format',
        (m) => {
          const files = m.files as Record<string, string>;
          files['summary.json'] = 'not-a-hash';
        },
        /lowercase sha256 hex/,
      ],
      ['snapshotUtc', (m) => (m.snapshotUtc = ''), /snapshotUtc/],
    ];
    for (const [name, mutate, pattern] of cases) {
      const dir = copyFixture();
      mutateManifest(dir, mutate);
      expectSnapshotError(dir, pattern);
      void name;
    }
    for (const [field, value] of [
      ['campaignId', 'abc'],
      ['solanaPoolId', 'abc'],
      ['decimals', 'abc'],
      ['decimals', 0],
      ['evmLeafCount', 'abc'],
      ['evmTotalAmountWei', 'abc'],
      ['solanaCount', 'abc'],
      ['solanaTotalAmountWei', 'abc'],
      ['campaignId', true],
      ['evmTotalAmountWei', -1],
    ] as const) {
      const dir = copyFixture();
      mutateManifest(dir, (m) => (m[field] = value));
      expectSnapshotError(dir, new RegExp(field === 'evmLeafCount' ? 'evmLeafCount' : field));
    }

    const extraShard = copyFixture();
    writeJson(extraShard, 'merkle/shards/aa.json', {}, false);
    expectSnapshotError(extraShard, /must exactly cover/);

    const badShardJson = copyFixture();
    writeFileSync(join(badShardJson, 'merkle', 'shards', '3c.json'), '{bad');
    rewriteManifestHash(badShardJson, 'merkle/shards/3c.json');
    expectSnapshotError(badShardJson, /invalid JSON/);

    const missingSummary = copyFixture();
    rmSync(join(missingSummary, 'summary.json'));
    expectSnapshotError(missingSummary, /missing file|must exactly cover/);

    const summaryBadJson = copyFixture();
    writeFileSync(join(summaryBadJson, 'summary.json'), '{bad');
    rewriteManifestHash(summaryBadJson, 'summary.json');
    expectSnapshotError(summaryBadJson, /invalid JSON/);

    const summaryArray = copyFixture();
    writeJson(summaryArray, 'summary.json', []);
    expectSnapshotError(summaryArray, /summary\.json must be an object/);

    const merkleMetaBadJson = copyFixture();
    writeFileSync(join(merkleMetaBadJson, 'merkle', 'merkle_root.json'), '{bad');
    rewriteManifestHash(merkleMetaBadJson, 'merkle/merkle_root.json');
    expectSnapshotError(merkleMetaBadJson, /invalid JSON/);

    const bindingBadJson = copyFixture();
    writeFileSync(join(bindingBadJson, 'merkle', 'solana_evm_binding.json'), '{bad');
    rewriteManifestHash(bindingBadJson, 'merkle/solana_evm_binding.json');
    expectSnapshotError(bindingBadJson, /invalid JSON/);

    const missingRoot = copyFixture();
    rmSync(join(missingRoot, 'merkle', 'merkle_root.json'));
    expectSnapshotError(missingRoot, /must exactly cover|missing file/);
  });

  it('rejects summary and merkle metadata mismatches', () => {
    const simulationDir = createProductionSnapshotDir();
    created.push(simulationDir);
    mutateJson<Record<string, unknown>>(simulationDir, 'summary.json', (s) => {
      s.simulation = true;
    });
    expectSnapshotError(simulationDir, /simulation/, 'production');

    const summaryCases: Array<[string, (summary: Record<string, unknown>) => void, RegExp]> = [
      ['budget_closed', (s) => (s.budget_closed = false), /budget_closed must be true/],
      ['snapshot_utc', (s) => (s.snapshot_utc = '2027-01-01T00:00:00Z'), /snapshot_utc must equal/],
      ['total missing', (s) => delete s.total_allocated_usd, /total_allocated_usd is required/],
      ['total bad', (s) => (s.total_allocated_usd = 'abc'), /non-negative decimal/],
      [
        'total mismatch',
        (s) => (s.total_allocated_usd = 186),
        /must equal summary\.total_allocated_usd/,
      ],
      [
        'evm usd',
        (s) => ((s.allocated_usd as Record<string, unknown>).evm = 150),
        /allocated_usd\.evm/,
      ],
      [
        'sol usd',
        (s) => ((s.allocated_usd as Record<string, unknown>).solana = 24),
        /allocated_usd\.solana/,
      ],
      [
        'sol usd bad',
        (s) => ((s.allocated_usd as Record<string, unknown>).solana = 'x'),
        /non-negative decimal/,
      ],
      [
        'total format',
        (s) => (s.total_allocated_usd = '1.1234567890123456789'),
        /more than 18 decimals/,
      ],
    ];
    for (const [, mutate, pattern] of summaryCases) {
      const dir = copyFixture();
      mutateJson<Record<string, unknown>>(dir, 'summary.json', mutate);
      expectSnapshotError(dir, pattern, 'fixture', 'any');
    }

    const metaCases: Array<[string, (meta: Record<string, unknown>) => void, RegExp]> = [
      ['merkleRoot', (m) => (m.merkleRoot = `0x${'ab'.repeat(32)}`), /merkleRoot mismatch/],
      ['campaignId', (m) => (m.campaignId = 2), /campaignId mismatch/],
      ['campaignId bad', (m) => (m.campaignId = 'abc'), /merkle_root\.json campaignId/],
      ['solanaPoolId', (m) => (m.solanaPoolId = 2), /solanaPoolId mismatch/],
      ['solanaPoolId bad', (m) => (m.solanaPoolId = 'abc'), /merkle_root\.json solanaPoolId/],
      ['tokenSymbol', (m) => (m.tokenSymbol = 'OTHER'), /tokenSymbol mismatch/],
      ['decimals', (m) => (m.decimals = 17), /decimals mismatch/],
      ['decimals bad', (m) => (m.decimals = 'abc'), /merkle_root\.json decimals/],
      ['leafCount', (m) => (m.leafCount = 'abc'), /merkle_root\.json leafCount/],
      ['leafCount mismatch', (m) => (m.leafCount = 2), /leafCount mismatch/],
      ['totalAmountWei', (m) => (m.totalAmountWei = '1'), /totalAmountWei mismatch/],
      [
        'totalAmountWei bad',
        (m) => (m.totalAmountWei = 'abc'),
        /amountWei must be a decimal string/,
      ],
    ];
    for (const [, mutate, pattern] of metaCases) {
      const dir = copyFixture();
      mutateJson<Record<string, unknown>>(dir, 'merkle/merkle_root.json', mutate);
      expectSnapshotError(dir, pattern, 'fixture', 'any');
    }
  });

  it('rejects invalid EVM shard entries and totals', () => {
    const shardPath = 'merkle/shards/3c.json';
    const mutateShard = (
      dir: string,
      mutate: (shard: Record<string, Record<string, unknown>>) => void,
    ) => mutateJson<Record<string, Record<string, unknown>>>(dir, shardPath, mutate);

    const cases: Array<[RegExp, (shard: Record<string, Record<string, unknown>>) => void]> = [
      [
        /must be an object/,
        () => {
          // Replaced wholesale below.
        },
      ],
    ];
    void cases;
    const nonObject = copyFixture();
    writeJson(nonObject, shardPath, []);
    expectSnapshotError(nonObject, /must be an object/);

    const tests: Array<[string, string, RegExp]> = [];
    const firstKeyOf = (dir: string) =>
      Object.keys(readJson<Record<string, unknown>>(dir, shardPath))[0]!;

    const invalidAddress = copyFixture();
    mutateShard(invalidAddress, (shard) => {
      const key = Object.keys(shard)[0]!;
      shard['not-an-address'] = shard[key]!;
      delete shard[key];
    });
    expectSnapshotError(invalidAddress, /invalid address/);

    const zeroAddress = copyFixture();
    mutateShard(zeroAddress, (shard) => {
      const key = Object.keys(shard)[0]!;
      shard['0x0000000000000000000000000000000000000000'] = shard[key]!;
      delete shard[key];
    });
    expectSnapshotError(zeroAddress, /zero address allocation/);

    const duplicate = copyFixture();
    const otherFile = 'merkle/shards/70.json';
    const otherPayload = Object.values(
      readJson<Record<string, unknown>>(duplicate, otherFile),
    )[0] as Record<string, unknown>;
    mutateShard(duplicate, (shard) => {
      const key = Object.keys(shard)[0]!;
      // Add the same address under another shard requires rewriting that shard instead.
      void key;
    });
    const targetKey = firstKeyOf(duplicate);
    mutateJson<Record<string, Record<string, unknown>>>(duplicate, otherFile, (shard) => {
      shard[targetKey] = otherPayload;
    });
    expectSnapshotError(duplicate, /duplicate EVM address/);

    const make = (
      mutate: (payload: Record<string, unknown>, account: string) => void,
      pattern: RegExp,
      errorType: 'snapshot' | 'any' = 'snapshot',
    ) => {
      const dir = copyFixture();
      mutateShard(dir, (shard) => {
        const key = Object.keys(shard)[0]!;
        mutate(shard[key]!, key);
      });
      expectSnapshotError(dir, pattern, 'fixture', errorType);
      return dir;
    };
    make((payload) => (payload.amountWei = '0'), /amountWei must be positive/);
    make((payload) => (payload.amountWei = 'abc'), /amountWei must be a decimal string/, 'any');
    make((payload) => (payload.tier = ''), /tier must be a non-empty string/);
    make((payload) => (payload.primaryChain = 'solana'), /invalid primaryChain/);
    make((payload) => (payload.protocols = 'bad'), /protocols must be a string array/);
    make((payload) => (payload.protocols = [1]), /protocols must be a string array/);
    make((payload) => (payload.proof = 'bad'), /proof must be an array/);
    make((payload) => (payload.proof = ['0x1234']), /proof element must be bytes32 hex/);
    make((payload) => (payload.proof = [`0x${'00'.repeat(32)}`]), /invalid Merkle proof/);
    void tests;

    const countMismatch = copyFixture();
    mutateManifest(countMismatch, (m) => (m.evmLeafCount = 2));
    mutateJson<Record<string, unknown>>(countMismatch, 'merkle/merkle_root.json', (m) => {
      m.leafCount = 2;
    });
    expectSnapshotError(countMismatch, /EVM allocation count does not match/);

    const sumMismatch = copyFixture();
    mutateManifest(sumMismatch, (m) => (m.evmTotalAmountWei = (10n ** 18n).toString()));
    mutateJson<Record<string, unknown>>(sumMismatch, 'merkle/merkle_root.json', (m) => {
      m.totalAmountWei = (10n ** 18n).toString();
    });
    mutateJson<Record<string, unknown>>(sumMismatch, 'summary.json', (s) => {
      s.total_allocated_usd = 26;
      (s.allocated_usd as Record<string, unknown>).evm = 1;
    });
    expectSnapshotError(sumMismatch, /EVM allocation sum does not match/);
  });

  it('rejects invalid Solana bindings and review gates', () => {
    const bindingPath = 'merkle/solana_evm_binding.json';
    const mutateBinding = (mutate: (item: Record<string, unknown>) => void): string => {
      const dir = copyFixture();
      mutateJson<Array<Record<string, unknown>>>(dir, bindingPath, (items) => mutate(items[0]!));
      return dir;
    };
    const cases: Array<[RegExp, (item: Record<string, unknown>) => void]> = [
      [/must be a non-empty string/, (item) => (item.solanaAddress = '')],
      [/not a base58 Solana address/, (item) => (item.solanaAddress = 'bad')],
      [/poolId mismatch/, (item) => (item.poolId = 2)],
      [/poolId must be a positive integer/, (item) => (item.poolId = 'abc')],
      [/amountWei must be positive/, (item) => (item.amountWei = '0')],
      [/amountWei must be a decimal string/, (item) => (item.amountWei = 'abc')],
      [/amountUsd is required/, (item) => (item.amountUsd = null)],
      [/amountUsd must equal/, (item) => (item.amountUsd = 24)],
      [/claimChain must be ethereum/, (item) => (item.claimChain = 'base')],
      [/requiresEvmBinding must be true/, (item) => (item.requiresEvmBinding = false)],
      [/claimMode must be voucher/, (item) => (item.claimMode = undefined)],
      [/claimMode must be voucher/, (item) => (item.claimMode = 'direct')],
      [/tier must be a non-empty string/, (item) => (item.tier = '')],
      [/matchedProtocols must be a string array/, (item) => (item.matchedProtocols = [1])],
      [/matchedProtocols must be a string array/, (item) => (item.matchedProtocols = 'bad')],
    ];
    for (const [pattern, mutate] of cases) {
      expectSnapshotError(mutateBinding(mutate), pattern, 'fixture', 'any');
    }
    const nonArray = copyFixture();
    writeJson(nonArray, bindingPath, {});
    expectSnapshotError(nonArray, /must be an array/);
    const nonObjectItem = copyFixture();
    writeJson(nonObjectItem, bindingPath, [1]);
    expectSnapshotError(nonObjectItem, /must be an object/);
    const protocolsFallback = copyFixture();
    mutateJson<Array<Record<string, unknown>>>(protocolsFallback, bindingPath, (items) => {
      const item = items[0]!;
      delete item.matchedProtocols;
      item.protocols = ['fallback'];
    });
    expect(
      loadValidatedSnapshot(protocolsFallback, 'fixture').solanaAllocations[0]?.protocols,
    ).toEqual(['fallback']);
    const duplicateSolana = copyFixture();
    mutateJson<Array<Record<string, unknown>>>(duplicateSolana, bindingPath, (items) => {
      items.push({ ...items[0]! });
    });
    expectSnapshotError(duplicateSolana, /duplicate Solana address/);
    const countMismatch = copyFixture();
    mutateManifest(countMismatch, (m) => (m.solanaCount = 2));
    expectSnapshotError(countMismatch, /Solana allocation count does not match/);
    const sumMismatch = copyFixture();
    mutateManifest(sumMismatch, (m) => (m.solanaTotalAmountWei = (10n ** 18n).toString()));
    mutateJson<Record<string, unknown>>(sumMismatch, 'summary.json', (s) => {
      s.total_allocated_usd = 161;
      (s.allocated_usd as Record<string, unknown>).solana = 1;
    });
    expectSnapshotError(sumMismatch, /Solana allocation sum does not match/);

    const missingReview = createProductionSnapshotDir();
    created.push(missingReview);
    rmSync(join(missingReview, 'review.json'));
    expectSnapshotError(missingReview, /requires review\.json/, 'production');

    const invalidReview = createProductionSnapshotDir();
    created.push(invalidReview);
    writeFileSync(join(invalidReview, 'review.json'), '{bad');
    expectSnapshotError(invalidReview, /review\.json is not valid JSON/, 'production');

    const wrongStatus = createProductionSnapshotDir();
    created.push(wrongStatus);
    writeFileSync(
      join(wrongStatus, 'review.json'),
      JSON.stringify({ status: 'approved', claim_manifest_sha256: 'x' }),
    );
    expectSnapshotError(wrongStatus, /status must be review_only/, 'production');

    const wrongHash = createProductionSnapshotDir();
    created.push(wrongHash);
    writeFileSync(
      join(wrongHash, 'review.json'),
      JSON.stringify({ status: 'review_only', claim_manifest_sha256: 'a'.repeat(64) }),
    );
    expectSnapshotError(wrongHash, /claim_manifest_sha256 mismatch/, 'production');

    const notObjectReview = createProductionSnapshotDir();
    created.push(notObjectReview);
    writeFileSync(join(notObjectReview, 'review.json'), '[]');
    expectSnapshotError(notObjectReview, /review\.json must be an object/, 'production');

    const regenerated = createProductionSnapshotDir();
    created.push(regenerated);
    mutateJson<Record<string, unknown>>(regenerated, 'summary.json', (s) => {
      s.simulation = false;
    });
    writeProductionReview(regenerated);
    expect(loadValidatedSnapshot(regenerated, 'production').mode).toBe('production');
    void sha256;
  });
});

describe('merkle primitives', () => {
  it('computes deterministic voucher ids, leaf hashes and roots', () => {
    const pubkey = '0x03a107bff3ce10be1d70dd18e74bc09967e4d6309ba50d5f1ddc8664125531b8' as Hex;
    expect(voucherIdFor(1n, pubkey)).toBe(
      '0xb703801f719a67b54ee33c972363126e95feeb3e23e3872201f591ca7cf1d426',
    );
    expect(hashLeaf('0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266', 10n * 10n ** 18n)).toBe(
      '0xdf6009557d8c5d09490c008453617dc47d70a3eede299d0e5fe9f718b43fb5f5',
    );
    const leaves = [
      hashLeaf('0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266', 1n),
      hashLeaf('0x70997970c51812dc3a010c7d01b50e0d17dc79c8', 2n),
      hashLeaf('0x3c44cdddb6a900fa2b585dd299e03d12fa4293bc', 3n),
    ];
    const root = buildMerkleRoot(leaves);
    expect(root).toMatch(/^0x[0-9a-f]{64}$/);
    expect(buildMerkleRoot([leaves[0]!])).toBe(leaves[0]!.toLowerCase());
    expect(() => buildMerkleRoot([])).toThrow(/zero leaves/);
    expect(verifyProof([], leaves[0]!, leaves[0]!.toUpperCase() as Hex)).toBe(true);
    expect(verifyProof(['0x1234'], leaves[0]!, root)).toBe(false);
  });

  it('parses decimal USD, wei and base58 values strictly', () => {
    expect(decimalUsdToWei(185)).toBe(185n * 10n ** 18n);
    expect(decimalUsdToWei('1.5')).toBe(1_500_000_000_000_000_000n);
    expect(decimalUsdToWei(2n)).toBe(2n * 10n ** 18n);
    expect(decimalUsdToWei(0)).toBe(0n);
    expect(() => decimalUsdToWei(-1)).toThrow(/non-negative decimal/);
    expect(() => decimalUsdToWei('1.1234567890123456789')).toThrow(/more than 18 decimals/);
    expect(() => decimalUsdToWei(null)).toThrow(/non-negative decimal/);
    expect(parseWei(5n)).toBe(5n);
    expect(parseWei(5)).toBe(5n);
    expect(parseWei('5')).toBe(5n);
    expect(() => parseWei(1.5)).toThrow(/amountWei must be an integer/);
    expect(() => parseWei(-1)).toThrow(/amountWei must be an integer/);
    expect(() => parseWei('0x10')).toThrow(/decimal string/);

    expect(() => decodeBase58('')).toThrow(/empty base58/);
    expect(() => decodeBase58('0OIl')).toThrow(/invalid base58 character/);
    expect(Array.from(decodeBase58('11'))).toEqual([0, 0]);
    const decoded = decodeSolanaAddress('FAe4sisG95oZ42w7buUn5qEE4TAnfTTFPiguZUHmhiF');
    expect(decoded.bytes).toHaveLength(32);
    expect(decoded.hex).toMatch(/^0x[0-9a-f]{64}$/);
    expect(() => decodeSolanaAddress('short')).toThrow(/not a base58 Solana address/);
    expect(() => decodeSolanaAddress('z'.repeat(32))).toThrow(/must be 32 bytes/);
    expect(() => decodeSolanaAddress('z'.repeat(44))).toThrow();
  });
});
