// Production assembly shared by the worker and the backfill CLI. Nothing here
// computes a metric: it reads config/chains.json once (the same validated
// document loadConfig validates), builds the viem ports the lanes need, and
// wires the real Graph readers. The only injectable input is the treasury price
// snapshot: the 20-minute treasury pass must issue no RPC, so it consumes a
// snapshot supplied by the host. This service has no feed reader of its own
// (adding one is out of scope), so the default snapshot is empty — native/bnb
// assets stay in treasury_assets, are excluded from treasury_usd, and health
// reports them as unpriced.
import { readFileSync } from 'node:fs';

import { Pool } from 'pg';
import { isAddress, type Address } from 'viem';

import {
  loadConfig,
  parseChainsConfig,
  type ChainConfigEntry,
  type Config,
  type Env,
} from './config.ts';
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
import type { TreasuryPriceSnapshot } from './metrics/treasury-assets.ts';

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
  treasury: {
    balances: TreasuryBalanceReader;
    governors: TreasuryGovernorReader;
    prices: () => TreasuryPriceSnapshot;
  };
};

export type RuntimeOptions = {
  /** Current ETH/BNB feed snapshot (×1e8), supplied by the host. */
  prices?: () => TreasuryPriceSnapshot;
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
  config: Pick<Config, 'subgraphUrls'>,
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
        });
      } catch (cause) {
        throw new Error(
          `governor read for chain ${chainId} failed: ${cause instanceof Error ? cause.message : String(cause)}`,
        );
      }
      let body: GovernorBody;
      try {
        body = (await response.json()) as GovernorBody;
      } catch {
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
 * Build the process runtime. `prices` stays injectable so this assembly never
 * invents a feed reader; every other collaborator is the real one.
 */
export function createRuntime(env: Env = process.env, options: RuntimeOptions = {}): Runtime {
  const log = options.logger ?? defaultLogger;
  const config = loadConfig(env);
  const laneChains = laneChainOptions(readChainEntries());
  const pool = new Pool({ connectionString: config.databaseUrl, max: WORKER_POOL_MAX });

  const launcher: Record<number, Address> = {};
  const uAssets: Record<number, readonly Address[]> = {};
  const rpcChains: { chainId: number; rpcUrl: string }[] = [];
  for (const chain of laneChains) {
    rpcChains.push({ chainId: chain.chainId, rpcUrl: chain.rpcUrl });
    launcher[chain.chainId] = chain.launcher;
    uAssets[chain.chainId] = chain.uAssets;
  }

  log.info(
    { chains: laneChains.map((chain) => chain.chainId), pricesInjected: options.prices !== undefined },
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
    treasury: {
      balances: createViemTreasuryBalanceReader({ chains: rpcChains }),
      governors: createGraphGovernorReader(config),
      prices: options.prices ?? (() => ({})),
    },
  };
}
