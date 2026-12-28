import { bytesToHex, hexToBytes, recoverAddress, type Hex } from 'viem';
import { privateKeyToAccount, publicKeyToAddress } from 'viem/accounts';
import { z } from 'zod';

import {
  merkleClaimDigest,
  verifyClaimChainIntent,
  verifyVoucherAuthorizationIntent,
  voucherClaimDigest,
} from './auth.ts';
import type { EvmAddress } from './chains.ts';
import { ClaimError } from './errors.ts';

export interface MerkleSignRequest {
  kind: 'merkle';
  appDomain: string;
  environment: string;
  campaignId: string;
  account: EvmAddress;
  targetChainId: number;
  nonce: Hex;
  deadline: number;
  userSignature: Hex;
  chainId: number;
  verifyingContract: EvmAddress;
  credit: EvmAddress;
}

export interface VoucherSignRequest {
  kind: 'voucher';
  appDomain: string;
  environment: string;
  poolId: string;
  voucherId: Hex;
  amount: string;
  account: EvmAddress;
  targetChainId: number;
  nonce: Hex;
  deadline: number;
  userSignature: Hex;
  chainId: number;
  verifyingContract: EvmAddress;
  credit: EvmAddress;
}

export type ClaimSignRequest = MerkleSignRequest | VoucherSignRequest;

const addressSchema = z
  .string()
  .regex(/^0x[0-9a-fA-F]{40}$/)
  .transform((value) => value.toLowerCase() as EvmAddress);

const bytes32Schema = z
  .string()
  .regex(/^0x[0-9a-fA-F]{64}$/)
  .transform((value) => value.toLowerCase() as Hex);

const signatureSchema = z
  .string()
  .regex(/^0x[0-9a-fA-F]{130}$/)
  .transform((value) => value.toLowerCase() as Hex);

const uint256DecimalSchema = z.string().regex(/^(0|[1-9][0-9]{0,77})$/);

const commonSignFields = {
  appDomain: z.string().min(1).max(255),
  environment: z.string().min(1).max(64),
  account: addressSchema,
  targetChainId: z.number().int().positive(),
  nonce: bytes32Schema,
  deadline: z.number().int().positive(),
  userSignature: signatureSchema,
  chainId: z.number().int().positive(),
  verifyingContract: addressSchema,
  credit: addressSchema,
};

const merkleSignRequestSchema = z
  .object({
    kind: z.literal('merkle'),
    campaignId: uint256DecimalSchema,
    ...commonSignFields,
  })
  .strict();

const voucherSignRequestSchema = z
  .object({
    kind: z.literal('voucher'),
    poolId: uint256DecimalSchema,
    voucherId: bytes32Schema,
    amount: uint256DecimalSchema,
    ...commonSignFields,
  })
  .strict();

const claimSignRequestSchema = z.discriminatedUnion('kind', [
  merkleSignRequestSchema,
  voucherSignRequestSchema,
]);

export function parseClaimSignRequest(value: unknown): ClaimSignRequest {
  const parsed = claimSignRequestSchema.safeParse(value);
  if (!parsed.success) {
    throw new ClaimError('INVALID_REQUEST', 'invalid sign request');
  }
  return parsed.data;
}

export function digestForSignRequest(request: ClaimSignRequest): Hex {
  if (request.kind === 'merkle') {
    return merkleClaimDigest({
      chainId: request.chainId,
      verifyingContract: request.verifyingContract,
      campaignId: BigInt(request.campaignId),
      credit: request.credit,
      account: request.account,
      deadline: request.deadline,
    });
  }
  return voucherClaimDigest({
    chainId: request.chainId,
    verifyingContract: request.verifyingContract,
    poolId: BigInt(request.poolId),
    voucherId: request.voucherId,
    credit: request.credit,
    account: request.account,
    amount: BigInt(request.amount),
    deadline: request.deadline,
  });
}

export async function verifySignRequestUserSignature(request: ClaimSignRequest): Promise<boolean> {
  if (request.kind === 'merkle') {
    return await verifyClaimChainIntent(
      {
        appDomain: request.appDomain,
        environment: request.environment,
        campaignId: BigInt(request.campaignId),
        account: request.account,
        targetChainId: request.targetChainId,
        nonce: request.nonce,
        deadline: request.deadline,
      },
      request.userSignature,
    );
  }
  return await verifyVoucherAuthorizationIntent(
    {
      appDomain: request.appDomain,
      environment: request.environment,
      poolId: BigInt(request.poolId),
      voucherId: request.voucherId,
      account: request.account,
      targetChainId: request.targetChainId,
      nonce: request.nonce,
      deadline: request.deadline,
    },
    request.userSignature,
  );
}

export interface ClaimSigner {
  getAddress(): Promise<EvmAddress>;
  signDigest(digest: Hex): Promise<Hex>;
  signClaim?(request: ClaimSignRequest): Promise<Hex>;
}

export async function signClaimRequest(
  signer: ClaimSigner,
  request: ClaimSignRequest,
): Promise<Hex> {
  if (signer.signClaim !== undefined) return await signer.signClaim(request);
  return await signer.signDigest(digestForSignRequest(request));
}

export function createUnavailableSigner(reason: string): ClaimSigner {
  return {
    async getAddress() {
      throw new ClaimError('SIGNER_UNAVAILABLE', reason);
    },
    async signDigest() {
      throw new ClaimError('SIGNER_UNAVAILABLE', reason);
    },
    async signClaim() {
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
  const signDigest = async (digest: Hex): Promise<Hex> => account.sign({ hash: digest });
  return {
    async getAddress() {
      return account.address.toLowerCase() as EvmAddress;
    },
    signDigest,
    async signClaim(request) {
      return await signDigest(digestForSignRequest(request));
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
  const signDigest = async (digest: Hex): Promise<Hex> => {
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
  };

  return {
    getAddress: resolveAddress,
    signDigest,
    async signClaim(request) {
      return await signDigest(digestForSignRequest(request));
    },
  };
}

export interface RemoteClaimSignerOptions {
  baseUrl: string;
  token: string;
  kind: 'evm' | 'voucher';
  timeoutMs?: number | undefined;
  fetchImpl?: typeof fetch | undefined;
}

export function createRemoteClaimSigner(options: RemoteClaimSignerOptions): ClaimSigner {
  const fetchImpl = options.fetchImpl ?? fetch;
  const timeoutMs = options.timeoutMs ?? 3_000;
  const baseUrl = options.baseUrl.replace(/\/+$/, '');
  let cachedAddress: EvmAddress | undefined;
  let addressRequest: Promise<EvmAddress> | undefined;

  const request = async <T>(path: string, init: RequestInit): Promise<T> => {
    let response: Response;
    try {
      response = await fetchImpl(`${baseUrl}${path}`, {
        ...init,
        headers: {
          authorization: `Bearer ${options.token}`,
          'content-type': 'application/json',
          ...(init.headers ?? {}),
        },
        signal: AbortSignal.timeout(timeoutMs),
      });
    } catch {
      throw new ClaimError('SIGNER_UNAVAILABLE', 'signer service request failed');
    }
    let body: unknown;
    try {
      body = await response.json();
    } catch {
      throw new ClaimError('SIGNER_UNAVAILABLE', 'signer service returned invalid JSON');
    }
    if (!response.ok) {
      throw new ClaimError('SIGNER_UNAVAILABLE', 'signer service rejected the request');
    }
    return body as T;
  };

  const getAddress = async (): Promise<EvmAddress> => {
    if (cachedAddress !== undefined) return cachedAddress;
    if (addressRequest !== undefined) return await addressRequest;
    addressRequest = request<{ evmAddress?: unknown; voucherAddress?: unknown }>('/v1/identities', {
      method: 'GET',
    })
      .then((body) => {
        const raw = options.kind === 'evm' ? body.evmAddress : body.voucherAddress;
        if (typeof raw !== 'string' || !/^0x[0-9a-fA-F]{40}$/.test(raw)) {
          throw new ClaimError('SIGNER_UNAVAILABLE', 'signer service returned an invalid address');
        }
        cachedAddress = raw.toLowerCase() as EvmAddress;
        return cachedAddress;
      })
      .finally(() => {
        addressRequest = undefined;
      });
    return await addressRequest;
  };

  return {
    getAddress,
    async signDigest() {
      throw new ClaimError(
        'SIGNER_UNAVAILABLE',
        'remote signer requires a structured claim request',
      );
    },
    async signClaim(requestBody) {
      const expectedKind = options.kind === 'evm' ? 'merkle' : 'voucher';
      if (requestBody.kind !== expectedKind) {
        throw new ClaimError('SIGNER_UNAVAILABLE', 'remote signer key kind mismatch');
      }
      const body = await request<{ signature?: unknown }>('/v1/sign', {
        method: 'POST',
        body: JSON.stringify({ request: requestBody }),
      });
      if (typeof body.signature !== 'string' || !/^0x[0-9a-fA-F]{130}$/.test(body.signature)) {
        throw new ClaimError('SIGNER_UNAVAILABLE', 'signer service returned an invalid signature');
      }
      const signature = body.signature.toLowerCase() as Hex;
      try {
        const expectedAddress = await getAddress();
        const recovered = (
          await recoverAddress({ hash: digestForSignRequest(requestBody), signature })
        ).toLowerCase();
        if (recovered !== expectedAddress) {
          throw new ClaimError(
            'SIGNER_UNAVAILABLE',
            'signer service signature does not match its identity',
          );
        }
      } catch (error) {
        if (error instanceof ClaimError) throw error;
        throw new ClaimError('SIGNER_UNAVAILABLE', 'signer service returned an invalid signature');
      }
      return signature;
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
