// Production assembly shared by the worker and the backfill CLI. Nothing here
// computes a metric: it reads config/chains.json once (the same validated
// document loadConfig validates), builds the viem ports the lanes need, and
// wires the real Graph readers. The treasury price snapshot is a cached
// Chainlink read (src/prices/usd-snapshot.ts): the 20-minute treasury pass only
// consumes the cache, so it still issues no RPC. `prices` stays injectable for
// tests; production defaults to the family snapshot mapped onto every chain.
import { readFileSync } from 'node:fs';

import type { Pool } from 'pg';
import { createPublicClient, defineChain, http, isAddress, type Address } from 'viem';

import {
  loadConfig,
  parseChainsConfig,
  type ChainConfigEntry,
  type Config,
  type Env,
} from './config.ts';
import { createDatabasePool } from './db.ts';
import { createDirtyStore, type DirtyStore } from './ingest/dirty.ts';
import { createGraphReader, type GraphReader } from './ingest/graph.ts';
import { createWatermarkStore, type WatermarkStore } from './ingest/watermark.ts';
import { createPriceGraphReader, type PriceGraphReader } from './lanes/price.ts';
import { createViemStructurePorts, type StructureLanePorts } from './lanes/structure.ts';
import {
  createViemTreasuryBalanceReader,
  type TreasuryBalanceReader,
  type TreasuryGovernorReader,
} from './lanes/treasury.ts';
import type { Logger } from 'pino';

import { logger as defaultLogger } from './logger.ts';
import { errorMessageOf, isAbortError } from './redact.ts';
import type { TreasuryPriceSnapshot } from './metrics/treasury-assets.ts';
import {
  createUsdSnapshotReader,
  NATIVE_FAMILY_CHAIN_ID,
  toTreasuryPriceSnapshot,
  type UsdSnapshotReader,
} from './prices/usd-snapshot.ts';

const ZERO_ADDRESS = '0x0000000000000000000000000000000000000000';
const UASSET_CONTRACT_KEYS = ['UAsset.UUSD', 'UAsset.UETH', 'UAsset.UBNB'] as const;

/** Worker pool size pinned by spec §12 (worker `max=4`). */
const WORKER_POOL_MAX = 4;

/** The per-chain lane wiring derived from config/chains.json. */
export type LaneChain = {
  chainId: number;
  rpcUrl: string;
  launcher: Address;
  uAssets: Address[];
};

export type Runtime = {
  config: Config;
  pool: Pool;
  structure: {
    reader: GraphReader;
    watermark: WatermarkStore;
    dirty: DirtyStore;
    ports: StructureLanePorts;
  };
  priceReader: PriceGraphReader;
  /** Cached Chainlink USD snapshot; the worker refreshes it on the price tick. */
  usdSnapshot: UsdSnapshotReader;
  treasury: {
    balances: TreasuryBalanceReader;
    governors: TreasuryGovernorReader;
    prices: () => TreasuryPriceSnapshot;
  };
};

export type RuntimeOptions = {
  /** Override the ETH/BNB feed snapshot (×1e8), supplied by the host. */
  prices?: () => TreasuryPriceSnapshot;
  /** Override the Chainlink reader (tests inject a fake transport). */
  usdSnapshot?: UsdSnapshotReader;
  logger?: Logger;
};

/** Read + validate the deployment manifest without requiring the runtime env. */
export function readChainEntries(): ChainConfigEntry[] {
  const raw = readFileSync(new URL('../config/chains.json', import.meta.url), 'utf8');
  return parseChainsConfig(JSON.parse(raw));
}

/**
 * The viem lane options for each chain: first public RPC, the MemeverseLauncher
 * (verse -> memecoin + fund metadata) and the uAsset addresses the threshold
 * poll reads. A configured chain missing either is a deployment error, not a
 * run-time skip: the lane would silently stop maintaining that chain.
 */
export function laneChainOptions(entries: readonly ChainConfigEntry[]): LaneChain[] {
  return [...entries]
    .sort((a, b) => a.chainId - b.chainId)
    .map((entry) => {
      const rpcUrl = entry.rpc.public[0];
      if (rpcUrl === undefined) {
        throw new Error(`chain ${entry.chainId} has no public RPC in config/chains.json`);
      }
      const launcher = entry.contracts.MemeverseLauncher;
      if (launcher === undefined || !isAddress(launcher)) {
        throw new Error(`chain ${entry.chainId} has no MemeverseLauncher in config/chains.json`);
      }
      const uAssets = UASSET_CONTRACT_KEYS.map((key) => entry.contracts[key])
        .filter((value): value is string => value !== undefined && isAddress(value))
        .map((value) => value.toLowerCase() as Address);
      return {
        chainId: entry.chainId,
        rpcUrl,
        launcher: launcher.toLowerCase() as Address,
        uAssets,
      };
    });
}

// Primary-key read: the Graph entity id is "{chainId}-{verseId}" (the same id
// the ingest reader uses as its keyset cursor). Looking up by `verseId` would
// be an unindexed filter scan on the deployed subgraph.
const GOVERNOR_QUERY = `query VerseGovernor($id: ID!) {
  verse(id: $id) { governor }
}`;

type GovernorBody = {
  data?: { verse?: { governor?: string | null } | null };
  errors?: { message: string }[];
};

/**
 * Treasury governor resolution from the subgraph (`Verse.governor`), the
 * non-RPC port the treasury lane expects. A zero address means the verse has no
 * governor deployed; a malformed answer is an error, never a silent null.
 */
export function createGraphGovernorReader(
  config: Pick<Config, 'subgraphUrls' | 'graphRequestTimeoutMs'>,
): TreasuryGovernorReader {
  return {
    async resolveGovernor(chainId, verseId) {
      const endpoint = config.subgraphUrls[chainId];
      if (endpoint === undefined) {
        throw new Error(`no subgraph endpoint configured for chain ${chainId}`);
      }
      let response: Response;
      try {
        response = await fetch(endpoint, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({
            query: GOVERNOR_QUERY,
            variables: { id: `${chainId}-${verseId.toString()}` },
          }),
          signal: AbortSignal.timeout(config.graphRequestTimeoutMs),
        });
      } catch (cause) {
        throw new Error(
          `governor read for chain ${chainId} failed: ${errorMessageOf(cause)}`,
        );
      }
      let body: GovernorBody;
      try {
        body = (await response.json()) as GovernorBody;
      } catch (cause) {
        if (isAbortError(cause)) {
          throw new Error(
            `governor read for chain ${chainId} timed out after ${config.graphRequestTimeoutMs}ms (HTTP ${response.status})`,
          );
        }
        throw new Error(
          `governor read for chain ${chainId} returned non-JSON (HTTP ${response.status})`,
        );
      }
      if (!response.ok) {
        throw new Error(`governor read for chain ${chainId} answered HTTP ${response.status}`);
      }
      if (body.errors !== undefined && body.errors.length > 0) {
        throw new Error(
          `governor query errors on chain ${chainId}: ${body.errors.map((e) => e.message).join('; ')}`,
        );
      }
      const governor = body.data?.verse?.governor ?? null;
      if (governor === null) return null;
      if (!isAddress(governor)) {
        throw new Error(`governor query on chain ${chainId} returned a non-address: ${governor}`);
      }
      return governor.toLowerCase() === ZERO_ADDRESS ? null : (governor.toLowerCase() as Address);
    },
  };
}

/**
 * Build the process runtime. `prices` stays injectable so tests never touch the
 * network; production wires the cached Chainlink reader from the deployment
 * manifest. Every collaborator is the real one.
 */
export function createRuntime(env: Env = process.env, options: RuntimeOptions = {}): Runtime {
  const log = options.logger ?? defaultLogger;
  const config = loadConfig(env);
  const entries = readChainEntries();
  const laneChains = laneChainOptions(entries);
  const pool = createDatabasePool(config.databaseUrl, WORKER_POOL_MAX);

  const launcher: Record<number, Address> = {};
  const uAssets: Record<number, readonly Address[]> = {};
  const rpcChains: { chainId: number; rpcUrl: string }[] = [];
  for (const chain of laneChains) {
    rpcChains.push({ chainId: chain.chainId, rpcUrl: chain.rpcUrl });
    launcher[chain.chainId] = chain.launcher;
    uAssets[chain.chainId] = chain.uAssets;
  }

  // The native (ETH) family is priced off its designated feed chain only; a
  // chain without its own feed (Base Sepolia) is still valued from that one.
  const nativeFeed = entries.find((entry) => entry.chainId === NATIVE_FAMILY_CHAIN_ID)?.nativeUsdFeed;
  const nativeChain = laneChains.find((chain) => chain.chainId === NATIVE_FAMILY_CHAIN_ID);
  const nativeUsdFeed =
    nativeFeed !== undefined && nativeFeed !== null && isAddress(nativeFeed) ? nativeFeed : null;
  const usdSnapshot =
    options.usdSnapshot ??
    createUsdSnapshotReader({
      client:
        nativeChain === undefined || nativeUsdFeed === null
          ? null
          : createPublicClient({
              chain: defineChain({
                id: nativeChain.chainId,
                name: 'ethereum-sepolia',
                nativeCurrency: { name: 'Ether', symbol: 'ETH', decimals: 18 },
                rpcUrls: { default: { http: [nativeChain.rpcUrl] } },
              }),
              transport: http(nativeChain.rpcUrl),
            }),
      nativeUsdFeed,
      ttlMs: config.priceSnapshotTtlMs,
      logger: log,
    });

  log.info(
    {
      chains: laneChains.map((chain) => chain.chainId),
      pricesInjected: options.prices !== undefined,
      nativeUsdFeed,
    },
    'runtime assembled',
  );

  return {
    config,
    pool,
    structure: {
      reader: createGraphReader(config),
      watermark: createWatermarkStore(pool),
      dirty: createDirtyStore(pool),
      ports: createViemStructurePorts({ chains: rpcChains, launcher, uAssets }),
    },
    priceReader: createPriceGraphReader(config),
    usdSnapshot,
    treasury: {
      balances: createViemTreasuryBalanceReader({ chains: rpcChains }),
      governors: createGraphGovernorReader(config),
      prices:
        options.prices ??
        (() => toTreasuryPriceSnapshot(usdSnapshot.current(), config.chains)),
    },
  };
}
