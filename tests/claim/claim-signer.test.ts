import { bytesToHex, recoverAddress, type Hex } from 'viem';
import { generatePrivateKey, privateKeyToAccount } from 'viem/accounts';
import { describe, expect, it } from 'vitest';

import { ClaimError } from '../../src/claim/errors.ts';
import {
  createAwsKmsSigner,
  createLocalSigner,
  createSignerFromConfig,
  createUnavailableSigner,
  type KmsSignClient,
} from '../../src/claim/signer.ts';

const SECP256K1_N = 0xfffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141n;
const SECP256K1_HALF_N = SECP256K1_N >> 1n;
const SPKI_PREFIX = Buffer.from('3056301006072a8648ce3d020106052b8104000a034200', 'hex');

function encodeInteger(value: bigint): Buffer {
  let hex = value.toString(16);
  if (hex.length % 2 === 1) hex = `0${hex}`;
  let bytes = Buffer.from(hex, 'hex');
  if (bytes.length === 0) bytes = Buffer.from([0]);
  if ((bytes[0]! & 0x80) !== 0) bytes = Buffer.concat([Buffer.from([0]), bytes]);
  return Buffer.concat([Buffer.from([0x02, bytes.length]), bytes]);
}

function encodeDerSignature(r: bigint, s: bigint): Uint8Array {
  const body = Buffer.concat([encodeInteger(r), encodeInteger(s)]);
  return Buffer.from(Buffer.concat([Buffer.from([0x30, body.length]), body]));
}

function parseRawSignature(signature: Hex): { r: bigint; s: bigint } {
  const hex = signature.slice(2);
  return {
    r: BigInt(`0x${hex.slice(0, 64)}`),
    s: BigInt(`0x${hex.slice(64, 128)}`),
  };
}

interface KeyMaterial {
  privateKey: Hex;
  account: ReturnType<typeof privateKeyToAccount>;
  address: `0x${string}`;
  spki: Uint8Array;
}

function makeKey(): KeyMaterial {
  const privateKey = generatePrivateKey();
  const account = privateKeyToAccount(privateKey);
  const publicKeyBytes = Buffer.from(account.publicKey.slice(2), 'hex');
  return {
    privateKey,
    account,
    address: account.address.toLowerCase() as `0x${string}`,
    spki: new Uint8Array(Buffer.concat([SPKI_PREFIX, publicKeyBytes])),
  };
}

function mockKms(
  key: KeyMaterial,
  overrides: Partial<KmsSignClient> = {},
): KmsSignClient & {
  calls: { getPublicKey: number; sign: unknown[] };
} {
  const calls = { getPublicKey: 0, sign: [] as unknown[] };
  return {
    calls,
    async getPublicKey() {
      calls.getPublicKey += 1;
      return overrides.getPublicKey ? await overrides.getPublicKey() : { PublicKey: key.spki };
    },
    async sign(input) {
      calls.sign.push(input);
      if (overrides.sign) return await overrides.sign(input);
      const raw = await key.account.sign({ hash: bytesToHex(input.Message) });
      const { r, s } = parseRawSignature(raw);
      return { Signature: encodeDerSignature(r, s) };
    },
  };
}

describe('local and unavailable signers', () => {
  it('creates a testnet local signer that signs digests', async () => {
    const key = makeKey();
    const signer = createLocalSigner({
      privateKey: key.privateKey,
      environment: 'testnet',
      nodeEnv: 'test',
    });
    expect(await signer.getAddress()).toBe(key.address);
    const digest = `0x${'12'.repeat(32)}` as Hex;
    const signature = await signer.signDigest(digest);
    expect((await recoverAddress({ hash: digest, signature })).toLowerCase()).toBe(key.address);
  });

  it('rejects local signers outside non-production testnet', () => {
    const key = makeKey();
    expect(() =>
      createLocalSigner({ privateKey: key.privateKey, environment: 'mainnet', nodeEnv: 'test' }),
    ).toThrow(/forbidden/);
    expect(() =>
      createLocalSigner({
        privateKey: key.privateKey,
        environment: 'testnet',
        nodeEnv: 'production',
      }),
    ).toThrow(/forbidden/);
  });

  it('throws SIGNER_UNAVAILABLE from the unavailable signer', async () => {
    const signer = createUnavailableSigner('disabled');
    await expect(signer.getAddress()).rejects.toMatchObject({
      code: 'SIGNER_UNAVAILABLE',
      message: 'disabled',
    });
    await expect(signer.signDigest(`0x${'00'.repeat(32)}` as Hex)).rejects.toBeInstanceOf(
      ClaimError,
    );
  });
});

describe('createSignerFromConfig', () => {
  it('reports the concrete env name when a local key is missing', async () => {
    await expect(
      createSignerFromConfig({
        provider: 'local',
        environment: 'testnet',
        localPrivateKeyEnvName: 'CLAIM_SIGNER_EVM_PRIVATE_KEY',
      }),
    ).rejects.toThrow(/CLAIM_SIGNER_EVM_PRIVATE_KEY is required/);
    await expect(
      createSignerFromConfig({ provider: 'local', environment: 'testnet' }),
    ).rejects.toThrow(/CLAIM_SIGNER_PRIVATE_KEY is required/);
  });

  it('does not reject expected addresses at construction time', async () => {
    const key = makeKey();
    const signer = await createSignerFromConfig({
      provider: 'local',
      environment: 'testnet',
      nodeEnv: 'test',
      localPrivateKey: key.privateKey,
    });
    expect(await signer.getAddress()).toBe(key.address);
  });

  it('requires a KMS key ARN and injected client and defers KMS address reads', async () => {
    await expect(
      createSignerFromConfig({
        provider: 'aws-kms',
        environment: 'testnet',
        kmsClient: mockKms(makeKey()),
      }),
    ).rejects.toThrow(/KMS_KEY_ARN/);
    await expect(
      createSignerFromConfig({
        provider: 'aws-kms',
        environment: 'testnet',
        kmsKeyArn: 'arn:aws:kms:key',
      }),
    ).rejects.toThrow(/requires an injected KMS client/);
    const key = makeKey();
    const client = mockKms(key);
    const signer = await createSignerFromConfig({
      provider: 'aws-kms',
      environment: 'testnet',
      kmsKeyArn: 'arn:aws:kms:key',
      kmsClient: client,
    });
    expect(client.calls.getPublicKey).toBe(0);
    expect(await signer.getAddress()).toBe(key.address);
    expect(client.calls.getPublicKey).toBe(1);
    expect(await signer.getAddress()).toBe(key.address);
    expect(client.calls.getPublicKey).toBe(1);
  });
});

describe('createAwsKmsSigner', () => {
  it('derives the address from raw and SPKI public keys and caches it', async () => {
    const key = makeKey();
    const rawClient: KmsSignClient = {
      async getPublicKey() {
        return { PublicKey: new Uint8Array(Buffer.from(key.account.publicKey.slice(2), 'hex')) };
      },
      async sign() {
        throw new Error('unused');
      },
    };
    const rawSigner = createAwsKmsSigner({ keyArn: 'arn', client: rawClient });
    expect(await rawSigner.getAddress()).toBe(key.address);

    const spkiSigner = createAwsKmsSigner({ keyArn: 'arn', client: mockKms(key) });
    expect(await spkiSigner.getAddress()).toBe(key.address);
  });

  it('rejects malformed KMS public keys and DER signatures', async () => {
    const key = makeKey();
    const shortKey = createAwsKmsSigner({
      keyArn: 'arn',
      client: {
        async getPublicKey() {
          return { PublicKey: new Uint8Array([0x04, 0x01]) };
        },
        async sign() {
          return { Signature: new Uint8Array() };
        },
      },
    });
    await expect(shortKey.getAddress()).rejects.toThrow(/invalid KMS public key/);

    const badPoint = createAwsKmsSigner({
      keyArn: 'arn',
      client: {
        async getPublicKey() {
          return {
            PublicKey: new Uint8Array(Buffer.concat([SPKI_PREFIX, Buffer.alloc(65, 0x01)])),
          };
        },
        async sign() {
          return { Signature: new Uint8Array() };
        },
      },
    });
    await expect(badPoint.getAddress()).rejects.toThrow(/invalid KMS public key point/);

    const badDers = [
      new Uint8Array([0x30, 0x00]),
      new Uint8Array(Buffer.from('3006020101020102', 'hex')).slice(0, 5),
      encodeDerSignature(1n, 1n).map((byte, index, array) =>
        index === 0 ? 0x31 : index === 2 ? 0x03 : byte,
      ),
    ];
    for (const signature of badDers) {
      const signer = createAwsKmsSigner({
        keyArn: 'arn',
        client: mockKms(key, {
          async sign() {
            return { Signature: signature as Uint8Array };
          },
        }),
      });
      await expect(signer.signDigest(`0x${'11'.repeat(32)}` as Hex)).rejects.toThrow(
        /invalid DER signature/,
      );
    }
  });

  it('normalizes high-s signatures and selects a working recovery id', async () => {
    const key = makeKey();
    const digest = `0x${'22'.repeat(32)}` as Hex;
    const raw = await key.account.sign({ hash: digest });
    const { r, s } = parseRawSignature(raw);
    const highS = s <= SECP256K1_HALF_N ? SECP256K1_N - s : s;
    const client = mockKms(key, {
      async sign(input) {
        expect(input.KeyId).toBe('arn:aws:kms:key');
        expect(input.SigningAlgorithm).toBe('ECDSA_SHA_256');
        expect(input.MessageType).toBe('DIGEST');
        expect(input.Message).toHaveLength(32);
        return { Signature: encodeDerSignature(r, highS) };
      },
    });
    const signer = createAwsKmsSigner({ keyArn: 'arn:aws:kms:key', client });
    const signature = await signer.signDigest(digest);
    expect((await recoverAddress({ hash: digest, signature })).toLowerCase()).toBe(key.address);
    expect(parseRawSignature(signature).s).toBeLessThanOrEqual(SECP256K1_HALF_N);
  });

  it('supports long-form DER lengths and rejects signatures from another key', async () => {
    const key = makeKey();
    const digest = `0x${'33'.repeat(32)}` as Hex;
    const raw = await key.account.sign({ hash: digest });
    const { r, s } = parseRawSignature(raw);
    // DER with a leading 0x81 long-form length byte.
    const body = Buffer.concat([
      Buffer.from('022100', 'hex'),
      Buffer.from(r.toString(16).padStart(64, '0'), 'hex'),
      Buffer.from('022100', 'hex'),
      Buffer.from(s.toString(16).padStart(64, '0'), 'hex'),
    ]);
    const longDer = new Uint8Array(Buffer.concat([Buffer.from([0x30, 0x81, body.length]), body]));
    const signer = createAwsKmsSigner({
      keyArn: 'arn',
      client: mockKms(key, {
        async sign() {
          return { Signature: longDer };
        },
      }),
    });
    const signature = await signer.signDigest(digest);
    expect((await recoverAddress({ hash: digest, signature })).toLowerCase()).toBe(key.address);

    const other = makeKey();
    const mismatched = createAwsKmsSigner({
      keyArn: 'arn',
      client: mockKms(other, {
        async sign() {
          const otherRaw = await key.account.sign({ hash: digest });
          const parsed = parseRawSignature(otherRaw);
          return { Signature: encodeDerSignature(parsed.r, parsed.s) };
        },
      }),
    });
    await expect(mismatched.signDigest(digest)).rejects.toThrow(/recovery failed/);
  });

  it('propagates KMS client failures and invalid DER structures', async () => {
    const key = makeKey();
    const getKeyFailure = createAwsKmsSigner({
      keyArn: 'arn',
      client: mockKms(key, {
        async getPublicKey() {
          throw new Error('kms getPublicKey down');
        },
      }),
    });
    await expect(getKeyFailure.getAddress()).rejects.toThrow(/kms getPublicKey down/);

    const signFailure = createAwsKmsSigner({
      keyArn: 'arn',
      client: mockKms(key, {
        async sign() {
          throw new Error('kms sign down');
        },
      }),
    });
    await expect(signFailure.signDigest(`0x${'44'.repeat(32)}` as Hex)).rejects.toThrow(
      /kms sign down/,
    );

    const malformed = [
      new Uint8Array([0x30, 0x06, 0x02, 0x01, 0x01, 0x03, 0x01, 0x01]),
      new Uint8Array([0x30, 0x08, 0x02, 0x01, 0x01, 0x03, 0x01, 0x02, 0x00, 0x00]),
    ];
    for (const signature of malformed) {
      const signer = createAwsKmsSigner({
        keyArn: 'arn',
        client: mockKms(key, {
          async sign() {
            return { Signature: signature };
          },
        }),
      });
      await expect(signer.signDigest(`0x${'55'.repeat(32)}` as Hex)).rejects.toThrow(
        /invalid DER signature/,
      );
    }
  });
});
