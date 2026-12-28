import { bytesToHex, hexToBytes, recoverAddress, type Hex } from 'viem';
import { privateKeyToAccount, publicKeyToAddress } from 'viem/accounts';

import type { EvmAddress } from './chains.ts';
import { ClaimError } from './errors.ts';

export interface ClaimSigner {
  getAddress(): Promise<EvmAddress>;
  signDigest(digest: Hex): Promise<Hex>;
}

export function createUnavailableSigner(reason: string): ClaimSigner {
  return {
    async getAddress() {
      throw new ClaimError('SIGNER_UNAVAILABLE', reason);
    },
    async signDigest() {
      throw new ClaimError('SIGNER_UNAVAILABLE', reason);
    },
  };
}

export interface LocalSignerOptions {
  privateKey: Hex;
  environment: 'testnet' | 'mainnet';
  nodeEnv?: string | undefined;
}

/** Local development signer. Allowed only for non-production testnet runs. */
export function createLocalSigner(options: LocalSignerOptions): ClaimSigner {
  if (options.environment !== 'testnet' || options.nodeEnv === 'production') {
    throw new Error('local test signer is forbidden outside non-production testnet');
  }
  const account = privateKeyToAccount(options.privateKey);
  return {
    async getAddress() {
      return account.address.toLowerCase() as EvmAddress;
    },
    async signDigest(digest) {
      return account.sign({ hash: digest });
    },
  };
}

export interface KmsSignClient {
  getPublicKey(): Promise<{ PublicKey: Uint8Array }>;
  sign(input: {
    KeyId: string;
    SigningAlgorithm: 'ECDSA_SHA_256';
    MessageType: 'DIGEST';
    Message: Uint8Array;
  }): Promise<{ Signature: Uint8Array }>;
}

export interface AwsKmsSignerOptions {
  keyArn: string;
  client: KmsSignClient;
}

const SECP256K1_N = 0xfffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141n;
const SECP256K1_HALF_N = SECP256K1_N >> 1n;

function derToRawSignature(der: Uint8Array): { r: bigint; s: bigint } {
  if (der.length < 8 || der[0] !== 0x30) throw new Error('invalid DER signature');
  let offset = 2;
  if ((der[1]! & 0x80) !== 0) offset += der[1]! & 0x7f;
  if (der[offset] !== 0x02) throw new Error('invalid DER signature r');
  const rLength = der[offset + 1]!;
  const rBytes = der.slice(offset + 2, offset + 2 + rLength);
  offset += 2 + rLength;
  if (der[offset] !== 0x02) throw new Error('invalid DER signature s');
  const sLength = der[offset + 1]!;
  const sBytes = der.slice(offset + 2, offset + 2 + sLength);
  const r = BigInt(`0x${Buffer.from(rBytes).toString('hex') || '0'}`);
  const s = BigInt(`0x${Buffer.from(sBytes).toString('hex') || '0'}`);
  return { r, s };
}

function spkiToUncompressedPublicKey(spki: Uint8Array): Hex {
  if (spki.length === 65 && spki[0] === 0x04) return bytesToHex(spki);
  if (spki.length < 65) throw new Error('invalid KMS public key');
  const slice = spki.slice(spki.length - 65);
  if (slice[0] !== 0x04) throw new Error('invalid KMS public key point');
  return bytesToHex(slice);
}

/**
 * AWS KMS asymmetric signer (ECC_SECG_P256K1, SIGN_VERIFY). The client is
 * injected so production wiring owns the SDK/credential boundary while tests
 * can exercise DER conversion and low-s recovery without AWS.
 */
export function createAwsKmsSigner(options: AwsKmsSignerOptions): ClaimSigner {
  let cachedAddress: EvmAddress | undefined;
  const resolveAddress = async (): Promise<EvmAddress> => {
    if (cachedAddress !== undefined) return cachedAddress;
    const { PublicKey } = await options.client.getPublicKey();
    const address = publicKeyToAddress(spkiToUncompressedPublicKey(PublicKey)).toLowerCase();
    cachedAddress = address as EvmAddress;
    return cachedAddress;
  };

  return {
    getAddress: resolveAddress,
    async signDigest(digest) {
      const { Signature } = await options.client.sign({
        KeyId: options.keyArn,
        SigningAlgorithm: 'ECDSA_SHA_256',
        MessageType: 'DIGEST',
        Message: hexToBytes(digest),
      });
      const { r, s } = derToRawSignature(Signature);
      const lowS = s > SECP256K1_HALF_N ? SECP256K1_N - s : s;
      const expected = await resolveAddress();
      for (const v of [27n, 28n]) {
        const signature = `0x${r.toString(16).padStart(64, '0')}${lowS
          .toString(16)
          .padStart(64, '0')}${v === 27n ? '1b' : '1c'}` as Hex;
        try {
          const recovered = (await recoverAddress({ hash: digest, signature })).toLowerCase();
          if (recovered === expected) return signature;
        } catch {
          // Try the other recovery id.
        }
      }
      throw new Error('KMS signature recovery failed');
    },
  };
}

export interface SignerProviderConfig {
  provider: 'local' | 'aws-kms';
  environment: 'testnet' | 'mainnet';
  nodeEnv?: string | undefined;
  localPrivateKey?: Hex | undefined;
  localPrivateKeyEnvName?: string | undefined;
  kmsKeyArn?: string | undefined;
  kmsClient?: KmsSignClient | undefined;
}

export async function createSignerFromConfig(config: SignerProviderConfig): Promise<ClaimSigner> {
  if (config.provider === 'local') {
    if (config.localPrivateKey === undefined) {
      const envName = config.localPrivateKeyEnvName ?? 'CLAIM_SIGNER_PRIVATE_KEY';
      throw new Error(`${envName} is required for the local signer`);
    }
    return createLocalSigner({
      privateKey: config.localPrivateKey,
      environment: config.environment,
      nodeEnv: config.nodeEnv,
    });
  }
  if (config.kmsKeyArn === undefined || config.kmsKeyArn.length === 0) {
    throw new Error('CLAIM_EVM_KMS_KEY_ARN/CLAIM_VOUCHER_KMS_KEY_ARN is required for aws-kms');
  }
  if (config.kmsClient === undefined) {
    throw new Error('aws-kms provider requires an injected KMS client');
  }
  return createAwsKmsSigner({
    keyArn: config.kmsKeyArn,
    client: config.kmsClient,
  });
}
