import type { Logger } from 'pino';
import type { Hex } from 'viem';

import { logger } from '../logger.ts';
import { errorMessageOf } from '../redact.ts';
import {
  AirdropConfigError,
  type AirdropPolicyConfig,
  type SignerServiceTlsClientConfig,
} from './config.ts';
import {
  createRemoteAirdropSigner,
  createSignerFromConfig,
  createUnavailableSigner,
  type AirdropSigner,
  type KmsSignClient,
} from './signer.ts';

function requireEnv(env: Record<string, string | undefined>, name: string): string {
  const value = env[name]?.trim();
  if (value === undefined || value.length === 0)
    throw new AirdropConfigError(`${name} is required`);
  return value;
}

export function parsePrivateKey(env: Record<string, string | undefined>, name: string): Hex {
  const value = requireEnv(env, name);
  if (!/^0x[0-9a-fA-F]{64}$/.test(value)) {
    throw new AirdropConfigError(`${name} must be a 32-byte hex private key`);
  }
  return value as Hex;
}

export type KmsModuleLoader = () => Promise<Record<string, unknown>>;

export async function createSdkKmsClient(
  keyArn: string,
  loader: KmsModuleLoader = () =>
    import('@aws-sdk/client-kms') as unknown as Promise<Record<string, unknown>>,
): Promise<KmsSignClient> {
  let sdk: Record<string, unknown>;
  try {
    sdk = await loader();
  } catch {
    throw new AirdropConfigError(
      'AIRDROP_SIGNER_PROVIDER=aws-kms requires @aws-sdk/client-kms in the runtime image',
    );
  }
  const KMSClient = sdk.KMSClient as new () => { send(command: unknown): Promise<unknown> };
  const GetPublicKeyCommand = sdk.GetPublicKeyCommand as new (input: unknown) => unknown;
  const SignCommand = sdk.SignCommand as new (input: unknown) => unknown;
  const client = new KMSClient();
  return {
    async getPublicKey() {
      const result = (await client.send(new GetPublicKeyCommand({ KeyId: keyArn }))) as {
        PublicKey: Uint8Array;
      };
      return { PublicKey: result.PublicKey };
    },
    async sign(input) {
      const result = (await client.send(new SignCommand(input))) as { Signature: Uint8Array };
      return { Signature: result.Signature };
    },
  };
}

interface SignerBuildConfig extends AirdropPolicyConfig {
  signerServiceUrl?: string | undefined;
  signerServiceToken?: string | undefined;
  signerServiceTimeoutMs?: number | undefined;
  signerServiceTls?: SignerServiceTlsClientConfig | undefined;
}

export async function buildSigner(
  env: Record<string, string | undefined>,
  kind: 'evm' | 'voucher',
  config: SignerBuildConfig,
  log: Logger = logger,
  kmsLoader: KmsModuleLoader = () =>
    import('@aws-sdk/client-kms') as unknown as Promise<Record<string, unknown>>,
): Promise<AirdropSigner> {
  if (!config.signingEnabled) {
    return createUnavailableSigner('claim signing is disabled');
  }
  const prefix = kind === 'evm' ? 'EVM' : 'VOUCHER';
  try {
    if (config.signerProvider === 'signer-service') {
      if (config.signerServiceUrl === undefined || config.signerServiceToken === undefined) {
        throw new AirdropConfigError(
          'signer-service provider requires AIRDROP_SIGNER_SERVICE_URL and AIRDROP_SIGNER_SERVICE_TOKEN',
        );
      }
      return createRemoteAirdropSigner({
        baseUrl: config.signerServiceUrl,
        token: config.signerServiceToken,
        kind,
        timeoutMs: config.signerServiceTimeoutMs ?? 3_000,
        tls: config.signerServiceTls,
      });
    }
    if (config.signerProvider === 'local') {
      const envName = `AIRDROP_SIGNER_${prefix}_PRIVATE_KEY`;
      const privateKey = parsePrivateKey(env, envName);
      return await createSignerFromConfig({
        provider: 'local',
        environment: config.environment,
        nodeEnv: env.NODE_ENV,
        localPrivateKey: privateKey,
        localPrivateKeyEnvName: envName,
      });
    }
    const keyArn = kind === 'evm' ? config.evmKmsKeyArn : config.voucherKmsKeyArn;
    if (keyArn === undefined) {
      throw new AirdropConfigError(
        `AIRDROP_${prefix}_KMS_KEY_ARN is required for the aws-kms signer provider`,
      );
    }
    const kmsClient = await createSdkKmsClient(keyArn, kmsLoader);
    return await createSignerFromConfig({
      provider: 'aws-kms',
      environment: config.environment,
      nodeEnv: env.NODE_ENV,
      kmsKeyArn: keyArn,
      kmsClient,
    });
  } catch (error) {
    log.warn({ kind, error: errorMessageOf(error) }, 'claim signer is unavailable');
    return createUnavailableSigner('claim signer is unavailable');
  }
}
