// Production assembly shared by the worker and the backfill CLI. Nothing here
// computes a metric: it reads config/chains.json once (readChainEntries parses
// the manifest; loadConfig reuses that parse for the effective config),
// builds the viem ports the lanes need, and wires the real Graph readers. The
// treasury price snapshot is a cached Chainlink read (src/prices/usd-snapshot.ts):
// the 20-minute treasury pass only consumes the cache, so it still issues no
// RPC. `prices` stays injectable for tests; production defaults to the family
// snapshot mapped onto every chain.
import { readFileSync } from 'node:fs';

import type { Pool } from 'pg';
import { isAddress, type Address } from 'viem';

import {
  loadConfig,
  parseChainsConfig,
  type ChainConfigEntry,
  type Config,
  type Env,
} from './config.ts';
import { createDatabasePool } from './db.ts';
import { createDirtyStore, type DirtyStore } from './ingest/dirty.ts';
import {
  createGraphReader,
  executeRaw,
  GRAPH_PAGE_MAX,
  type GraphReader,
  type SubgraphFailure,
  type TreasuryEventReader,
} from './ingest/graph.ts';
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
import { errorMessageOf } from './redact.ts';
import { createOutrunClient } from './rpc.ts';
import type { TreasuryPriceSnapshot } from './metrics/treasury-assets.ts';
import {
  createUsdSnapshotReader,
  NATIVE_FAMILY_CHAIN_ID,
  toTreasuryPriceSnapshot,
  type UsdSnapshotReader,
} from './prices/usd-snapshot.ts';

const ZERO_ADDRESS = '0x0000000000000000000000000000000000000000';
const UASSET_CONTRACT_KEYS = ['UAsset.UUSD', 'UAsset.UETH', 'UAsset.UBNB'] as const;

/**
 * Worker pool size (`max=8`). The five lanes plus the loopback recompute
 * endpoint share this pool; reconcile/treasury long scans can hold a client
 * for up to the elevated statement timeout, so four left too little headroom
 * for the 1 s connection deadline. Eight keeps the steady state unchanged and
 * does not add a Postgres backend cost worth accounting for on the 4C/8G box.
 */
const WORKER_POOL_MAX = 8;

/** The per-chain lane wiring derived from config/chains.json. */
export type LaneChain = {
  chainId: number;
  /** The chain's ordered `rpc.public` list: first entry preferred, the rest failover. */
  rpcUrls: string[];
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
    /** Governance-event feed the treasury lane polls for snapshot invalidation. */
    events: TreasuryEventReader;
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
 * The viem lane options for each chain: the ordered public RPC list (first
 * entry preferred, the rest failover), the MemeverseLauncher (verse ->
 * memecoin + fund metadata) and the uAsset addresses the threshold poll
 * reads. A configured chain missing either is a deployment error, not a
 * run-time skip: the lane would silently stop maintaining that chain.
 */
export function laneChainOptions(entries: readonly ChainConfigEntry[]): LaneChain[] {
  return [...entries]
    .sort((a, b) => a.chainId - b.chainId)
    .map((entry) => {
      const rpcUrls = entry.rpc.public;
      const launcher = entry.contracts.MemeverseLauncher;
      if (launcher === undefined || !isAddress(launcher)) {
        throw new Error(`chain ${entry.chainId} has no MemeverseLauncher in config/chains.json`);
      }
      const missingUAssets = UASSET_CONTRACT_KEYS.filter((key) => {
        const value = entry.contracts[key];
        return value === undefined || !isAddress(value);
      });
      if (missingUAssets.length > 0) {
        throw new Error(
          `chain ${entry.chainId} missing UAsset contracts in config/chains.json: ${missingUAssets.join(', ')}`,
        );
      }
      const uAssets = UASSET_CONTRACT_KEYS.map(
        (key) => entry.contracts[key]!.toLowerCase() as Address,
      );
      return {
        chainId: entry.chainId,
        rpcUrls,
        launcher: launcher.toLowerCase() as Address,
        uAssets,
      };
    });
}

// Primary-key reads: the Graph entity id is "{chainId}-{verseId}" (the same id
// the ingest reader uses as its keyset cursor). Looking up by `verseId` would
// be an unindexed filter scan on the deployed subgraph, so both the single and
// the batch read address verses by their primary key.
const GOVERNOR_QUERY = `query VerseGovernor($id: ID!) {
  verse(id: $id) { governor }
}`;

const GOVERNOR_BATCH_QUERY = `query VerseGovernors($ids: [ID!]!, $first: Int!) {
  verses(where: { id_in: $ids }, first: $first) {
    verseId
    governor
  }
}`;

type GovernorBatchBody = {
  data?: { verses?: unknown } | null;
  errors?: { message: string }[];
};

/**
 * A governor-query failure. `transport` separates an endpoint/transport
 * failure (a page timeout or non-2xx: fail the rest of the chain fast) from a
 * data-level Graph error (the query answered, so later pages may still work).
 */
class GovernorQueryError extends Error {
  readonly transport: boolean;

  constructor(message: string, transport: boolean) {
    super(message);
    this.name = 'GovernorQueryError';
    this.transport = transport;
  }
}

/** Governor readers keep their own messages and transport classification. */
function governorFailure(failure: SubgraphFailure): Error {
  switch (failure.kind) {
    case 'unconfigured':
      return new GovernorQueryError(
        `no subgraph endpoint configured for chain ${failure.chainId}`,
        true,
      );
    case 'transport':
      return new GovernorQueryError(
        `governor read for chain ${failure.chainId} failed: ${errorMessageOf(failure.cause)}`,
        true,
      );
    case 'timeout': {
      const status = failure.status === null ? '' : ` (HTTP ${failure.status})`;
      return new GovernorQueryError(
        `governor read for chain ${failure.chainId} timed out after ${failure.timeoutMs}ms${status}`,
        true,
      );
    }
    case 'non-json':
      return new GovernorQueryError(
        `governor read for chain ${failure.chainId} returned non-JSON (HTTP ${failure.status})`,
        true,
      );
    case 'http':
      return new GovernorQueryError(
        `governor read for chain ${failure.chainId} answered HTTP ${failure.status}`,
        true,
      );
    case 'graphql':
      return new GovernorQueryError(
        `governor query errors on chain ${failure.chainId}: ${failure.errors.map((e) => e.message).join('; ')}`,
        false,
      );
  }
}

/**
 * Treasury governor resolution from the subgraph (`Verse.governor`), the
 * non-RPC port the treasury lane expects. A zero address means the verse has no
 * governor deployed; a malformed answer is an error, never a silent null.
 */
export function createGraphGovernorReader(
  config: Pick<Config, 'subgraphUrls' | 'graphRequestTimeoutMs'>,
): TreasuryGovernorReader {
  const isRecord = (value: unknown): value is Record<string, unknown> =>
    typeof value === 'object' && value !== null && !Array.isArray(value);
  return {
    async resolveGovernor(chainId, verseId, signal) {
      const data = (await executeRaw(
        config,
        chainId,
        GOVERNOR_QUERY,
        { id: `${chainId}-${verseId.toString()}` },
        governorFailure,
        signal,
      )) as unknown;
      if (!isRecord(data) || !Object.hasOwn(data, 'verse')) {
        throw new Error(`governor query on chain ${chainId} returned malformed data`);
      }
      const verse = data.verse;
      if (verse === null) return null;
      if (!isRecord(verse) || !Object.hasOwn(verse, 'governor')) {
        throw new Error(`governor query on chain ${chainId} returned malformed verse`);
      }
      const governor = verse.governor;
      if (governor === null) return null;
      if (typeof governor !== 'string' || !isAddress(governor)) {
        throw new Error(
          `governor query on chain ${chainId} returned a non-address: ${String(governor)}`,
        );
      }
      return governor.toLowerCase() === ZERO_ADDRESS ? null : (governor.toLowerCase() as Address);
    },

    async resolveGovernors(chainId, verseIds, signal) {
      const resolved = new Map<string, Address | null>();
      for (const verseId of verseIds) resolved.set(verseId.toString(), null);
      let failed = 0;
      let failure: string | undefined;
      for (let start = 0; start < verseIds.length; start += GRAPH_PAGE_MAX) {
        const page = verseIds.slice(start, start + GRAPH_PAGE_MAX);
        let data: GovernorBatchBody['data'];
        try {
          data = (await executeRaw(
            config,
            chainId,
            GOVERNOR_BATCH_QUERY,
            {
              ids: page.map((verseId) => `${chainId}-${verseId.toString()}`),
              first: page.length,
            },
            governorFailure,
            signal,
          )) as GovernorBatchBody['data'];
        } catch (error) {
          // The shutdown ends the read with the abort itself; it is not one of
          // the page failures counted below.
          if (signal?.aborted) throw error;
          // Keep the pages that already resolved; the caller reports the round
          // partial from the count instead of losing the whole chain. A
          // transport failure fails the rest of the chain fast: a hung or
          // rejected endpoint would otherwise burn the timeout on every page.
          failed += 1;
          failure ??= errorMessageOf(error);
          if (error instanceof GovernorQueryError && error.transport) break;
          continue;
        }
        if (!isRecord(data) || !Array.isArray(data.verses)) {
          failed += 1;
          failure ??= `governor batch on chain ${chainId} returned malformed data`;
          continue;
        }
        for (const row of data.verses) {
          if (!isRecord(row) || typeof row.verseId !== 'string' || !/^[0-9]+$/.test(row.verseId)) {
            failed += 1;
            failure ??= `governor row on chain ${chainId} is missing a verseId`;
            continue;
          }
          if (!Object.hasOwn(row, 'governor')) {
            failed += 1;
            failure ??= `governor row on chain ${chainId} is missing a governor`;
            continue;
          }
          const governor = row.governor;
          if (governor !== null && (typeof governor !== 'string' || !isAddress(governor))) {
            // A malformed row is a failed entry, not a silent null: the count
            // makes the caller's round partial while the rest of the page lands.
            failed += 1;
            failure ??= `non-address governor on chain ${chainId}: ${String(governor)}`;
            continue;
          }
          resolved.set(
            row.verseId,
            governor === null || governor.toLowerCase() === ZERO_ADDRESS
              ? null
              : (governor.toLowerCase() as Address),
          );
        }
      }
      return failure === undefined ? { resolved, failed } : { resolved, failed, failure };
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
  const entries = readChainEntries();
  const config = loadConfig(env, entries);
  const laneChains = laneChainOptions(entries);
  const pool = createDatabasePool(config.databaseUrl, WORKER_POOL_MAX, (error) => {
    log.warn(
      { error: errorMessageOf(error) },
      'idle database connection lost; the pool replaces it',
    );
  });

  const launcher: Record<number, Address> = {};
  const uAssets: Record<number, readonly Address[]> = {};
  const rpcChains: { chainId: number; rpcUrls: string[] }[] = [];
  for (const chain of laneChains) {
    rpcChains.push({ chainId: chain.chainId, rpcUrls: chain.rpcUrls });
    launcher[chain.chainId] = chain.launcher;
    uAssets[chain.chainId] = chain.uAssets;
  }

  // The native (ETH) family is priced off its designated feed chain only; a
  // chain without its own feed (Base Sepolia) is still valued from that one.
  const nativeFeed = entries.find(
    (entry) => entry.chainId === NATIVE_FAMILY_CHAIN_ID,
  )?.nativeUsdFeed;
  const nativeChain = laneChains.find((chain) => chain.chainId === NATIVE_FAMILY_CHAIN_ID);
  const nativeUsdFeed =
    nativeFeed !== undefined && nativeFeed !== null && isAddress(nativeFeed) ? nativeFeed : null;
  const usdSnapshot =
    options.usdSnapshot ??
    createUsdSnapshotReader({
      client:
        nativeChain === undefined || nativeUsdFeed === null
          ? null
          : createOutrunClient(nativeChain.chainId, nativeChain.rpcUrls, {
              name: 'ethereum-sepolia',
              multicall3: false,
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

  // One reader serves both the verse walks and the treasury event feed; the
  // event method is part of createGraphReader's concrete return type.
  const graphReader = createGraphReader(config);

  return {
    config,
    pool,
    structure: {
      reader: graphReader,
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
        options.prices ?? (() => toTreasuryPriceSnapshot(usdSnapshot.current(), config.chains)),
      events: graphReader,
    },
  };
}
