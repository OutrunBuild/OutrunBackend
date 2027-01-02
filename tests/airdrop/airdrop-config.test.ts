import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { describe, expect, it } from 'vitest';

import {
  campaignStatus,
  chainStatus,
  defaultTargetChainId,
  ENVIRONMENT_CHAINS,
  resolveChainId,
  type AirdropChainStatus,
} from '../../src/airdrop/chains.ts';
import {
  AirdropConfigError,
  loadAirdropConfig,
  loadSignerServicePolicyConfig,
  parseAirdropChainsConfig,
  type AirdropChainConfig,
} from '../../src/airdrop/config.ts';
import { loadSignerServiceConfig } from '../../src/airdrop/signer-service.ts';
import {
  API_TOKEN,
  BASE_CREDIT,
  BASE_DISTRIBUTOR,
  ETH_CREDIT,
  ETH_DISTRIBUTOR,
} from '../helpers/airdrop-fixtures.ts';

function mainnetChainTemplate(): AirdropChainConfig[] {
  return parseAirdropChainsConfig(
    {
      chains: [
        {
          key: 'ethereum',
          chainId: ENVIRONMENT_CHAINS.mainnet.ethereum,
          enabled: true,
          tracked: true,
          distributor: '0x0000000000000000000000000000000000000001',
          credit: '0x0000000000000000000000000000000000000002',
          rpcUrl: 'https://ethereum.invalid',
          capWei: '1',
          startBlock: '1',
          voucherPool: {
            poolId: '1',
            claimChainId: 1,
            capWei: '1',
            maxClaimAmountWei: '1',
          },
        },
        {
          key: 'bsc',
          chainId: ENVIRONMENT_CHAINS.mainnet.bsc,
          enabled: true,
          tracked: true,
          distributor: '0x0000000000000000000000000000000000000003',
          credit: '0x0000000000000000000000000000000000000004',
          rpcUrl: 'https://bsc.invalid',
          capWei: '1',
          startBlock: '2',
        },
        {
          key: 'base',
          chainId: ENVIRONMENT_CHAINS.mainnet.base,
          enabled: true,
          tracked: true,
          distributor: '0x0000000000000000000000000000000000000005',
          credit: '0x0000000000000000000000000000000000000006',
          rpcUrl: 'https://base.invalid',
          capWei: '1',
          startBlock: '3',
        },
      ],
    },
    'mainnet',
  );
}

function baseEnv(): Record<string, string | undefined> {
  return {
    AIRDROP_ENVIRONMENT: 'testnet',
    AIRDROP_API_TOKEN: API_TOKEN,
    AIRDROP_APP_DOMAIN: 'airdrop-testnet.outrun.local',
    AIRDROP_ETHEREUM_DISTRIBUTOR: ETH_DISTRIBUTOR,
    AIRDROP_ETHEREUM_CREDIT: ETH_CREDIT,
    AIRDROP_BASE_DISTRIBUTOR: BASE_DISTRIBUTOR,
    AIRDROP_BASE_CREDIT: BASE_CREDIT,
    AIRDROP_ETHEREUM_START_BLOCK: '100',
    AIRDROP_BASE_START_BLOCK: '200',
  };
}

function jsonEnv(
  extra: Record<string, string | undefined> = {},
): Record<string, string | undefined> {
  return {
    AIRDROP_ENVIRONMENT: 'testnet',
    AIRDROP_API_TOKEN: API_TOKEN,
    AIRDROP_APP_DOMAIN: 'airdrop-testnet.outrun.local',
    ...extra,
  };
}

const ethChainJson = {
  key: 'ethereum',
  chainId: 11155111,
  enabled: true,
  tracked: true,
  distributor: ETH_DISTRIBUTOR,
  credit: ETH_CREDIT,
  rpcUrl: 'http://fake-eth',
  capWei: '160000000000000000000',
  startBlock: '100',
  voucherPool: {
    poolId: '1',
    claimChainId: 11155111,
    capWei: '25000000000000000000',
    maxClaimAmountWei: '300000000000000000000',
  },
};

const baseChainJson = {
  key: 'base',
  chainId: 84532,
  enabled: true,
  tracked: true,
  distributor: BASE_DISTRIBUTOR,
  credit: BASE_CREDIT,
  rpcUrl: 'http://fake-base',
  capWei: '160000000000000000000',
  startBlock: '200',
};

describe('claim chains helpers', () => {
  it('derives status and default target chain rules', () => {
    expect(chainStatus(100, false, 0, 0)).toBe('active');
    expect(chainStatus(100, false, 200, 0)).toBe('not_started');
    expect(chainStatus(100, false, 0, 50)).toBe('ended');
    expect(chainStatus(100, true, 0, 0)).toBe('paused');
    expect(campaignStatus(['ended', 'paused'])).toBe('paused');
    expect(campaignStatus(['ended'])).toBe('ended');
    expect(campaignStatus(['not_started', 'ended'])).toBe('not_started');
    expect(campaignStatus(['unavailable'])).toBe('unavailable');
    expect(campaignStatus([] as AirdropChainStatus[])).toBe('unavailable');
    expect(defaultTargetChainId('testnet', 'bsc', [11155111, 84532])).toBe(11155111);
    expect(defaultTargetChainId('testnet', 'base', [11155111, 84532])).toBe(84532);
    expect(defaultTargetChainId('mainnet', 'bsc', [1, 56, 8453])).toBe(56);
    expect(defaultTargetChainId('testnet', 'base', [11155111])).toBe(11155111);
    expect(defaultTargetChainId('testnet', 'ethereum', [])).toBeNull();
    expect(resolveChainId('testnet', 'bsc')).toBeNull();
    expect(resolveChainId('mainnet', 'bsc')).toBe(56);
  });
});

describe('parseAirdropChainsConfig', () => {
  it('parses the mainnet three-chain template and testnet passthrough', () => {
    const mainnet = mainnetChainTemplate();
    expect(mainnet.map((chain) => chain.chainId)).toEqual([1, 56, 8453]);
    expect(mainnet[0]?.displayName).toBe('Ethereum');
    expect(
      parseAirdropChainsConfig(
        { chains: [{ ...mainnet[0]!, key: 'ethereum', chainId: 11155111 }] },
        'testnet',
      ),
    ).toHaveLength(1);
    const disabledTracked = parseAirdropChainsConfig(
      {
        chains: [
          {
            ...baseChainJson,
            enabled: false,
            tracked: true,
            displayName: 'Custom Base',
            capWei: 5,
            startBlock: 7,
          },
        ],
      },
      'testnet',
    )[0]!;
    expect(disabledTracked.enabled).toBe(false);
    expect(disabledTracked.tracked).toBe(true);
    expect(disabledTracked.capWei).toBe(5n);
    expect(disabledTracked.startBlock).toBe(7n);
    expect(disabledTracked.displayName).toBe('Custom Base');
    expect(disabledTracked.startTime).toBe(0);
    expect(disabledTracked.endTime).toBe(0);
    const defaultTracked = parseAirdropChainsConfig(
      { chains: [{ ...baseChainJson, tracked: undefined }] },
      'testnet',
    )[0]!;
    expect(defaultTracked.tracked).toBe(true);
    const defaultPoolId = parseAirdropChainsConfig(
      {
        chains: [
          { ...ethChainJson, voucherPool: { ...ethChainJson.voucherPool, poolId: undefined } },
        ],
      },
      'testnet',
    )[0]!;
    expect(defaultPoolId.voucherPool?.poolId).toBe(1n);
  });

  it('rejects malformed chain JSON values and unsafe bigint coercion', () => {
    const parseOne = (patch: Record<string, unknown>) =>
      parseAirdropChainsConfig({ chains: [{ ...baseChainJson, ...patch }] }, 'testnet');
    for (const capWei of [true, '0x10', '', ' 1', '01', -1, 1.5, 1e20, null]) {
      expect(() => parseOne({ capWei }), `capWei=${String(capWei)}`).toThrow(AirdropConfigError);
    }
    for (const startBlock of [true, '0x10', '', -1, 1e20]) {
      expect(() => parseOne({ startBlock }), `startBlock=${String(startBlock)}`).toThrow(
        AirdropConfigError,
      );
    }
    expect(() =>
      parseOne({
        voucherPool: { ...ethChainJson.voucherPool, poolId: '0' },
      }),
    ).toThrow(AirdropConfigError);
    expect(() =>
      parseOne({
        voucherPool: { ...ethChainJson.voucherPool, poolId: -1 },
      }),
    ).toThrow(AirdropConfigError);
    expect(() =>
      parseOne({
        voucherPool: { ...ethChainJson.voucherPool, maxClaimAmountWei: '0' },
      }),
    ).toThrow(AirdropConfigError);
    expect(() => parseOne({ chainId: 84532.5 })).toThrow(AirdropConfigError);
    expect(() => parseOne({ distributor: 'not-an-address' })).toThrow(AirdropConfigError);
    expect(() => parseOne({ enabled: 'yes' })).toThrow(AirdropConfigError);
  });

  it('rejects duplicate, mis-mapped, untracked-enabled and Season 1-unlisted chains', () => {
    expect(() =>
      parseAirdropChainsConfig({ chains: [baseChainJson, baseChainJson] }, 'testnet'),
    ).toThrow(/duplicate chainId/);
    expect(() =>
      parseAirdropChainsConfig({ chains: [{ ...baseChainJson, chainId: 11155111 }] }, 'testnet'),
    ).toThrow(/must map to/);
    expect(() =>
      parseAirdropChainsConfig({ chains: [{ ...baseChainJson, tracked: false }] }, 'testnet'),
    ).toThrow(/must be tracked/);
    expect(() =>
      parseAirdropChainsConfig(
        {
          chains: [
            {
              ...baseChainJson,
              key: 'bsc',
              chainId: 56,
            },
          ],
        },
        'testnet',
      ),
    ).toThrow(/must map to/);
    expect(() => parseAirdropChainsConfig({ chains: [] }, 'testnet')).toThrow(AirdropConfigError);
  });
});

describe('loadAirdropConfig', () => {
  it('loads dedicated testnet defaults and explicit overrides', () => {
    const config = loadAirdropConfig(baseEnv());
    expect(config.environment).toBe('testnet');
    expect(config.apiHost).toBe('127.0.0.1');
    expect(config.apiPort).toBe(4177);
    expect(config.campaignId).toBe(1n);
    expect(config.poolId).toBe(1n);
    expect(config.signingEnabled).toBe(false);
    expect(config.signerProvider).toBe('local');
    expect(config.chains.map((chain) => chain.chainId)).toEqual([11155111, 84532]);
    expect(config.chains[0]).toMatchObject({
      key: 'ethereum',
      enabled: true,
      tracked: true,
      displayName: 'Ethereum Sepolia',
      startBlock: 100n,
      capWei: 160_000_000_000_000_000_000n,
    });
    expect(config.chains[0]?.voucherPool).toEqual({
      poolId: 1n,
      claimChainId: 11155111,
      capWei: 25_000_000_000_000_000_000n,
      maxClaimAmountWei: 300_000_000_000_000_000_000n,
    });
    expect(config.chains[1]).toMatchObject({
      key: 'base',
      startBlock: 200n,
    });
    expect(config.chains[1]?.voucherPool).toBeUndefined();
    expect(config.finalityConfirmations).toBe(12);
    expect(config.logBlockRange).toBe(2000n);
    expect(config.rateLimit).toEqual({
      windowMs: 60_000,
      globalMax: 600,
      perAddressMax: 30,
      perSolanaMax: 30,
      reportCooldownMs: 10_000,
    });

    const overridden = loadAirdropConfig({
      ...baseEnv(),
      AIRDROP_API_PORT: '5000',
      AIRDROP_CAMPAIGN_ID: '9',
      AIRDROP_SIGNING_ENABLED: 'true',
      AIRDROP_SIGNER_EVM_ADDRESS: ETH_DISTRIBUTOR,
      AIRDROP_SIGNER_VOUCHER_ADDRESS: BASE_DISTRIBUTOR,
      AIRDROP_FINALITY_CONFIRMATIONS: '0',
      AIRDROP_LOG_BLOCK_RANGE: '500',
      AIRDROP_RATE_WINDOW_MS: '1000',
      AIRDROP_RATE_GLOBAL_MAX: '10',
      AIRDROP_RATE_ADDRESS_MAX: '2',
      AIRDROP_RATE_SOLANA_MAX: '3',
      AIRDROP_ETHEREUM_ENABLED: 'false',
      AIRDROP_ETHEREUM_RPC: 'http://override-eth',
      AIRDROP_BASE_RPC: 'http://override-base',
      AIRDROP_START_TIME: '10',
      AIRDROP_END_TIME: '20',
      AIRDROP_CAMPAIGN_CAP_WEI: '123',
      AIRDROP_SOLANA_POOL_CAP_WEI: '456',
      AIRDROP_SOLANA_MAX_CLAIM_WEI: '789',
      AIRDROP_EVM_KMS_KEY_ARN: 'arn:aws:kms:evm',
      AIRDROP_VOUCHER_KMS_KEY_ARN: 'arn:aws:kms:voucher',
    });
    expect(overridden.apiPort).toBe(5000);
    expect(overridden.campaignId).toBe(9n);
    expect(overridden.signingEnabled).toBe(true);
    expect(overridden.expectedEvmSignerAddress).toBe(ETH_DISTRIBUTOR);
    expect(overridden.expectedVoucherSignerAddress).toBe(BASE_DISTRIBUTOR);
    expect(overridden.evmKmsKeyArn).toBe('arn:aws:kms:evm');
    expect(overridden.voucherKmsKeyArn).toBe('arn:aws:kms:voucher');
    expect(overridden.finalityConfirmations).toBe(0);
    expect(overridden.logBlockRange).toBe(500n);
    expect(() => loadAirdropConfig({ ...baseEnv(), AIRDROP_API_HOST: '0.0.0.0' })).toThrow(
      /must bind loopback/,
    );
    expect(overridden.rateLimit).toEqual({
      windowMs: 1000,
      globalMax: 10,
      perAddressMax: 2,
      perSolanaMax: 3,
      reportCooldownMs: 10_000,
    });
    expect(overridden.chains[0]?.enabled).toBe(false);
    expect(overridden.chains[0]?.tracked).toBe(true);
    expect(overridden.chains[0]?.rpcUrl).toBe('http://override-eth');
    expect(overridden.chains[1]?.rpcUrl).toBe('http://override-base');
    expect(overridden.chains[0]?.startTime).toBe(10);
    expect(overridden.chains[0]?.endTime).toBe(20);
    expect(overridden.chains[0]?.capWei).toBe(123n);
    expect(overridden.chains[0]?.voucherPool?.capWei).toBe(456n);
    expect(overridden.chains[0]?.voucherPool?.maxClaimAmountWei).toBe(789n);
  });

  it('rejects static configuration errors', () => {
    const env = baseEnv();
    expect(() => loadAirdropConfig({ ...env, AIRDROP_ENVIRONMENT: 'mainnet' })).toThrow(
      /AIRDROP_ENVIRONMENT must be testnet/,
    );
    expect(loadAirdropConfig({ ...env, AIRDROP_ENVIRONMENT: '' }).environment).toBe('testnet');
    expect(loadAirdropConfig({ ...env, AIRDROP_ENVIRONMENT: '   ' }).environment).toBe('testnet');
    expect(() => loadAirdropConfig({ ...env, AIRDROP_API_TOKEN: 'short' })).toThrow(
      /at least 32 bytes/,
    );
    expect(() => loadAirdropConfig({ ...env, AIRDROP_API_TOKEN: undefined })).toThrow(
      /AIRDROP_API_TOKEN is required/,
    );
    expect(() => loadAirdropConfig({ ...env, AIRDROP_APP_DOMAIN: '' })).toThrow(/required/);
    for (const port of ['abc', '0', '-1', '65536', '1.5', '']) {
      expect(() => loadAirdropConfig({ ...env, AIRDROP_API_PORT: port }), `port=${port}`).toThrow(
        /valid port/i,
      );
    }
    for (const campaignId of ['0', 'abc', '1'.repeat(79), '9'.repeat(78)]) {
      expect(() => loadAirdropConfig({ ...env, AIRDROP_CAMPAIGN_ID: campaignId })).toThrow(
        /AIRDROP_CAMPAIGN_ID/,
      );
    }
    for (const poolId of ['0', 'abc', '1'.repeat(79), '9'.repeat(78)]) {
      expect(() => loadAirdropConfig({ ...env, AIRDROP_POOL_ID: poolId })).toThrow(
        /AIRDROP_POOL_ID/,
      );
    }
    for (const key of ['AIRDROP_CAMPAIGN_CAP_WEI', 'AIRDROP_ETHEREUM_START_BLOCK']) {
      expect(() => loadAirdropConfig({ ...env, [key]: '9'.repeat(78) })).toThrow(
        /uint256 decimal string/,
      );
    }
    expect(() => loadAirdropConfig({ ...env, AIRDROP_SIGNER_PROVIDER: 'nope' })).toThrow(
      /AIRDROP_SIGNER_PROVIDER/,
    );
    expect(() =>
      loadAirdropConfig({ ...env, NODE_ENV: 'production', AIRDROP_SIGNER_PROVIDER: 'local' }),
    ).toThrow(/signer-service/);
    expect(() =>
      loadAirdropConfig({
        ...env,
        NODE_ENV: 'production',
        AIRDROP_SIGNER_PROVIDER: 'aws-kms',
        AIRDROP_EVM_KMS_KEY_ARN: 'arn:evm',
        AIRDROP_VOUCHER_KMS_KEY_ARN: 'arn:voucher',
      }),
    ).toThrow(/signer-service/);
    expect(() => loadAirdropConfig({ ...env, AIRDROP_RATE_GLOBAL_MAX: '1x' })).toThrow(
      /AIRDROP_RATE_GLOBAL_MAX/,
    );
    expect(loadAirdropConfig({ ...env, AIRDROP_RATE_GLOBAL_MAX: '' }).rateLimit.globalMax).toBe(
      600,
    );
    for (const key of [
      'AIRDROP_RATE_WINDOW_MS',
      'AIRDROP_RATE_GLOBAL_MAX',
      'AIRDROP_RATE_ADDRESS_MAX',
      'AIRDROP_RATE_SOLANA_MAX',
    ]) {
      expect(() => loadAirdropConfig({ ...env, [key]: 'abc' })).toThrow(new RegExp(key));
      expect(() => loadAirdropConfig({ ...env, [key]: '0' })).toThrow(new RegExp(key));
      expect(() => loadAirdropConfig({ ...env, [key]: '-1' })).toThrow(new RegExp(key));
    }
    expect(() => loadAirdropConfig({ ...env, AIRDROP_LOG_BLOCK_RANGE: '0' })).toThrow(
      /AIRDROP_LOG_BLOCK_RANGE/,
    );
    for (const confirmations of ['abc', '-1', '1.5', '0x10']) {
      expect(() =>
        loadAirdropConfig({ ...env, AIRDROP_FINALITY_CONFIRMATIONS: confirmations }),
      ).toThrow(/AIRDROP_FINALITY_CONFIRMATIONS/);
    }
    expect(
      loadAirdropConfig({ ...env, AIRDROP_FINALITY_CONFIRMATIONS: '' }).finalityConfirmations,
    ).toBe(12);
    expect(
      loadAirdropConfig({ ...env, AIRDROP_FINALITY_CONFIRMATIONS: '   ' }).finalityConfirmations,
    ).toBe(12);
    expect(() => loadAirdropConfig({ ...env, AIRDROP_ETHEREUM_ENABLED: 'yes' })).toThrow(
      /AIRDROP_ETHEREUM_ENABLED must be true or false/,
    );
    expect(() =>
      loadAirdropConfig({
        ...env,
        AIRDROP_ETHEREUM_ENABLED: 'false',
        AIRDROP_BASE_ENABLED: 'false',
      }),
    ).toThrow(/at least one enabled claim chain/);
    expect(() => loadAirdropConfig({ ...env, AIRDROP_ETHEREUM_START_BLOCK: undefined })).toThrow(
      /tracked chain 11155111 requires startBlock/,
    );
    expect(() => loadAirdropConfig({ ...env, AIRDROP_BASE_START_BLOCK: '0x10' })).toThrow(
      /uint256 decimal string/,
    );
    expect(() => loadAirdropConfig({ ...env, AIRDROP_SIGNER_EVM_ADDRESS: 'not-address' })).toThrow(
      /not an address/,
    );
    expect(() =>
      loadAirdropConfig({
        ...env,
        AIRDROP_SIGNER_EVM_ADDRESS: ETH_DISTRIBUTOR,
        AIRDROP_SIGNER_VOUCHER_ADDRESS: ETH_DISTRIBUTOR.toUpperCase().replace('0X', '0x'),
      }),
    ).toThrow(/must be distinct/);
    expect(() => loadAirdropConfig({ ...env, AIRDROP_SIGNER_PROVIDER: 'aws-kms' })).toThrow(
      /KMS_KEY_ARN/,
    );
    expect(() =>
      loadAirdropConfig({
        ...env,
        AIRDROP_SIGNER_PROVIDER: 'aws-kms',
        AIRDROP_EVM_KMS_KEY_ARN: 'arn:same',
        AIRDROP_VOUCHER_KMS_KEY_ARN: 'arn:same',
      }),
    ).toThrow(/must be distinct/);
  });

  it('loads JSON chain configs and rejects conflicting dedicated env keys', () => {
    const config = loadAirdropConfig(
      jsonEnv({
        AIRDROP_CHAINS_JSON: JSON.stringify({ chains: [ethChainJson, baseChainJson] }),
      }),
    );
    expect(config.chains.map((chain) => chain.chainId)).toEqual([11155111, 84532]);
    expect(config.chains[0]?.startBlock).toBe(100n);

    const disabledVoucher = loadAirdropConfig(
      jsonEnv({
        AIRDROP_CHAINS_JSON: JSON.stringify({
          chains: [
            { ...ethChainJson, enabled: false, tracked: true },
            { ...baseChainJson, enabled: true, tracked: true },
          ],
        }),
      }),
    );
    expect(disabledVoucher.chains[0]?.enabled).toBe(false);
    expect(disabledVoucher.chains[0]?.voucherPool?.poolId).toBe(1n);

    const untrackedNoStartBlock = loadAirdropConfig(
      jsonEnv({
        AIRDROP_CHAINS_JSON: JSON.stringify({
          chains: [
            { ...ethChainJson, enabled: false, tracked: false, startBlock: undefined },
            baseChainJson,
          ],
        }),
      }),
    );
    expect(untrackedNoStartBlock.chains).toHaveLength(2);
    expect(untrackedNoStartBlock.chains[0]?.startBlock).toBeUndefined();

    expect(() =>
      loadAirdropConfig(
        jsonEnv({
          AIRDROP_CHAINS_JSON: '{not json',
        }),
      ),
    ).toThrow(/not valid JSON/);
    expect(() =>
      loadAirdropConfig(
        jsonEnv({
          AIRDROP_CHAINS_JSON: JSON.stringify({ chains: [baseEnv()] }),
        }),
      ),
    ).toThrow(/failed validation/);
    expect(() =>
      loadAirdropConfig({
        ...baseEnv(),
        AIRDROP_CHAINS_JSON: JSON.stringify({ chains: [ethChainJson, baseChainJson] }),
      }),
    ).toThrow(/conflicts with dedicated chain env/);
    expect(() =>
      loadAirdropConfig(
        jsonEnv({
          AIRDROP_CHAINS_JSON: JSON.stringify({ chains: [ethChainJson, baseChainJson] }),
          AIRDROP_START_TIME: '5',
        }),
      ),
    ).toThrow(/AIRDROP_START_TIME/);
    expect(() =>
      loadAirdropConfig(
        jsonEnv({
          AIRDROP_CHAINS_JSON: JSON.stringify({
            chains: [
              {
                ...ethChainJson,
                voucherPool: { ...ethChainJson.voucherPool, claimChainId: 84532 },
              },
              baseChainJson,
            ],
          }),
        }),
      ),
    ).toThrow(/voucherPool.claimChainId must equal/);
    expect(() =>
      loadAirdropConfig(
        jsonEnv({
          AIRDROP_CHAINS_JSON: JSON.stringify({
            chains: [ethChainJson, baseChainJson],
          }),
          AIRDROP_POOL_ID: '2',
        }),
      ),
    ).toThrow(/AIRDROP_POOL_ID must equal/);
    expect(() =>
      loadAirdropConfig(
        jsonEnv({
          AIRDROP_CHAINS_JSON: JSON.stringify({
            chains: [
              ethChainJson,
              {
                ...baseChainJson,
                voucherPool: {
                  poolId: '1',
                  claimChainId: 84532,
                  capWei: '1',
                  maxClaimAmountWei: '1',
                },
              },
            ],
          }),
        }),
      ),
    ).toThrow(/only one VoucherPool chain/);
    expect(() =>
      loadAirdropConfig(
        jsonEnv({
          AIRDROP_CHAINS_JSON: JSON.stringify({
            chains: [
              { ...ethChainJson, enabled: false },
              { ...baseChainJson, enabled: false },
            ],
          }),
        }),
      ),
    ).toThrow(/at least one enabled claim chain/);
    expect(() =>
      loadAirdropConfig(
        jsonEnv({
          AIRDROP_CHAINS_JSON: JSON.stringify({
            chains: [ethChainJson, { ...baseChainJson, startBlock: undefined }],
          }),
        }),
      ),
    ).toThrow(/tracked chain 84532 requires startBlock/);

    const dir = mkdtempSync(join(tmpdir(), 'claim-config-'));
    try {
      const path = join(dir, 'chains.json');
      writeFileSync(path, JSON.stringify({ chains: [ethChainJson, baseChainJson] }));
      const fromFile = loadAirdropConfig(jsonEnv({ AIRDROP_CHAINS_JSON: path }));
      expect(fromFile.chains).toHaveLength(2);
      // An unreadable path (a directory here) is a configuration error, not a
      // raw fs exception escaping the loader.
      expect(() => loadAirdropConfig(jsonEnv({ AIRDROP_CHAINS_JSON: dir }))).toThrow(
        AirdropConfigError,
      );
      expect(() => loadAirdropConfig(jsonEnv({ AIRDROP_CHAINS_JSON: dir }))).toThrow(
        /not valid JSON or a readable file path/,
      );
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('rejects unsupported channel/chain fields and accepts 32-byte tokens', () => {
    expect(loadAirdropConfig({ ...baseEnv(), AIRDROP_API_TOKEN: 'a'.repeat(32) }).apiToken).toBe(
      'a'.repeat(32),
    );
    expect(() => loadAirdropConfig({ ...baseEnv(), AIRDROP_ENVIRONMENT: 'staging' })).toThrow(
      /AIRDROP_ENVIRONMENT/,
    );
    expect(() =>
      loadAirdropConfig({
        ...baseEnv(),
        AIRDROP_ETHEREUM_DISTRIBUTOR: '0x1234',
      }),
    ).toThrow(/not an address/);
    expect(() =>
      loadAirdropConfig({
        ...baseEnv(),
        AIRDROP_ETHEREUM_START_BLOCK: 'abc',
      }),
    ).toThrow(/uint256 decimal string/);
    const parsed = loadAirdropConfig({
      ...baseEnv(),
      AIRDROP_ETHEREUM_ENABLED: 'false',
    });
    expect(parsed.chains[0]?.enabled).toBe(false);
    expect(parsed.chains[1]?.enabled).toBe(true);
    const emptyRpc = loadAirdropConfig({
      ...baseEnv(),
      AIRDROP_ETHEREUM_RPC: '   ',
    });
    expect(emptyRpc.chains[0]?.rpcUrl).toContain('ethereum-sepolia');
    expect(() =>
      loadAirdropConfig(
        jsonEnv({
          AIRDROP_CHAINS_JSON: JSON.stringify({
            chains: [
              {
                ...ethChainJson,
                key: 'bsc',
                chainId: 56,
                enabled: false,
                tracked: true,
                startBlock: '1',
                voucherPool: undefined,
              },
            ],
          }),
        }),
      ),
    ).toThrow(/must map to/);
  });

  it('loads the remote signer-service provider and validates its connection settings', () => {
    const base = {
      ...baseEnv(),
      AIRDROP_SIGNER_PROVIDER: 'signer-service',
      AIRDROP_SIGNER_SERVICE_URL: 'http://127.0.0.1:4180/',
      AIRDROP_SIGNER_SERVICE_TOKEN: 's'.repeat(40),
      AIRDROP_SIGNER_SERVICE_TIMEOUT_MS: '2500',
    };
    const config = loadAirdropConfig(base);
    expect(config.signerProvider).toBe('signer-service');
    expect(config.signerServiceUrl).toBe('http://127.0.0.1:4180');
    expect(config.signerServiceToken).toBe('s'.repeat(40));
    expect(config.signerServiceTimeoutMs).toBe(2500);
    expect(() =>
      loadAirdropConfig({ ...base, AIRDROP_SIGNER_SERVICE_URL: 'http://signer.internal:4180' }),
    ).toThrow(/https unless it targets loopback/);

    expect(() => loadAirdropConfig({ ...base, AIRDROP_SIGNER_SERVICE_URL: undefined })).toThrow(
      /AIRDROP_SIGNER_SERVICE_URL/,
    );
    expect(() =>
      loadAirdropConfig({ ...base, AIRDROP_SIGNER_SERVICE_URL: 'ftp://signer' }),
    ).toThrow(/http or https/);
    expect(() => loadAirdropConfig({ ...base, AIRDROP_SIGNER_SERVICE_TOKEN: 'short' })).toThrow(
      /AIRDROP_SIGNER_SERVICE_TOKEN/,
    );
    expect(() => loadAirdropConfig({ ...base, AIRDROP_SIGNER_SERVICE_TIMEOUT_MS: '0' })).toThrow(
      /AIRDROP_SIGNER_SERVICE_TIMEOUT_MS/,
    );
  });

  it('loads signer-service listener settings with safe defaults', () => {
    expect(
      loadSignerServiceConfig({
        AIRDROP_SIGNER_SERVICE_TOKEN: 'a'.repeat(40),
      }),
    ).toMatchObject({ token: 'a'.repeat(40) });
    expect(
      loadSignerServiceConfig({
        SIGNER_SERVICE_TOKEN: 's'.repeat(40),
      }),
    ).toEqual({
      host: '127.0.0.1',
      port: 4180,
      token: 's'.repeat(40),
      maxDeadlineSeconds: 900,
      dbPoolMax: 2,
    });
    expect(() => loadSignerServiceConfig({})).toThrow(/TOKEN/);
    expect(() =>
      loadSignerServiceConfig({
        SIGNER_SERVICE_TOKEN: 's'.repeat(40),
        SIGNER_SERVICE_PORT: '70000',
      }),
    ).toThrow(/valid port/);
    expect(() =>
      loadSignerServiceConfig({
        SIGNER_SERVICE_TOKEN: 's'.repeat(40),
        SIGNER_SERVICE_HOST: '0.0.0.0',
      }),
    ).toThrow(/loopback or configure mTLS/);
  });

  it('loads signer policy without Airdrop API credentials and enforces service role boundaries', () => {
    const env = baseEnv();
    const policy = loadSignerServicePolicyConfig({
      ...env,
      AIRDROP_API_TOKEN: undefined,
      AIRDROP_API_PORT: undefined,
      AIRDROP_SIGNER_SERVICE_URL: undefined,
      AIRDROP_SIGNER_SERVICE_TOKEN: undefined,
      AIRDROP_SIGNER_PROVIDER: 'local',
    });
    expect(policy.signerProvider).toBe('local');
    expect(policy.appDomain).toBe(env.AIRDROP_APP_DOMAIN);

    expect(() =>
      loadSignerServicePolicyConfig({
        ...env,
        AIRDROP_SIGNER_PROVIDER: 'signer-service',
      }),
    ).toThrow(/cannot use AIRDROP_SIGNER_PROVIDER=signer-service/);
    expect(() =>
      loadSignerServicePolicyConfig({
        ...env,
        NODE_ENV: 'production',
        AIRDROP_SIGNER_PROVIDER: 'local',
      }),
    ).toThrow(/production Signer Service requires AIRDROP_SIGNER_PROVIDER=aws-kms/);
    expect(() =>
      loadSignerServicePolicyConfig({
        ...env,
        NODE_ENV: 'production',
        AIRDROP_SIGNER_PROVIDER: 'aws-kms',
        AIRDROP_EVM_KMS_KEY_ARN: 'arn:evm',
        AIRDROP_VOUCHER_KMS_KEY_ARN: 'arn:voucher',
        AIRDROP_ETHEREUM_RPC: 'http://ethereum.internal',
      }),
    ).toThrow(/production chain 11155111 rpcUrl must use https/);

    const production = loadSignerServicePolicyConfig({
      ...env,
      NODE_ENV: 'production',
      AIRDROP_API_TOKEN: undefined,
      AIRDROP_SIGNER_PROVIDER: 'aws-kms',
      AIRDROP_EVM_KMS_KEY_ARN: 'arn:evm',
      AIRDROP_VOUCHER_KMS_KEY_ARN: 'arn:voucher',
    });
    expect(production.signerProvider).toBe('aws-kms');
  });
});
