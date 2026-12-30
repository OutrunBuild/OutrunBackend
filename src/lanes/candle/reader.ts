import { chunked } from '../../chunk.ts';
import type { Config } from '../../config.ts';
import { GRAPH_PAGE_MAX, GraphError, executeRaw } from '../../ingest/graph.ts';

import { swapOrderKey } from './math.ts';
import type { CandleGraphReader, CandlePoolMeta, RawCandleSwap } from './types.ts';

function resolveUAssetDecimals(
  whitelist: Config['treasuryWhitelist'],
  chainId: number,
  uAssetAddress: string,
): number | null {
  const entries = whitelist[chainId] ?? [];
  const address = uAssetAddress.toLowerCase();
  return entries.find((asset) => asset.address.toLowerCase() === address)?.decimals ?? null;
}

const MAIN_POOL_SWAPS_QUERY = `query MainPoolSwaps($fromTs: BigInt!, $afterSwapKey: BigInt!, $first: Int!) {
  poolSwaps(
    where: { verseId_not: null, blockTimestamp_gte: $fromTs, swapKey_gt: $afterSwapKey }
    first: $first
    orderBy: swapKey
    orderDirection: asc
  ) {
    id
    chainId
    poolId
    verseId
    amount0
    amount1
    sqrtPriceX96
    blockNumber
    logIndex
    blockTimestamp
  }
}`;

const POOLS_META_QUERY = `query CandlePoolsMeta($poolIds: [Bytes!]!, $first: Int!) {
  pools(where: { poolId_in: $poolIds }, first: $first) {
    poolId
    verseId
    currency0
    currency1
    startPriceX96
  }
}`;

const VERSES_META_QUERY = `query CandleVersesMeta($verseIds: [BigInt!]!, $first: Int!) {
  verses(where: { verseId_in: $verseIds }, first: $first) {
    verseId
    uAsset
  }
}`;

type RawSwapPayload = {
  id: string;
  chainId: number;
  poolId: string;
  verseId: string | null;
  amount0: string;
  amount1: string;
  sqrtPriceX96: string;
  blockNumber: string;
  logIndex: number;
  blockTimestamp: string;
};

type SwapsBody = { poolSwaps: RawSwapPayload[] };

type PoolsMetaBody = {
  pools: Array<{
    poolId: string;
    verseId: string | null;
    currency0: string;
    currency1: string;
    startPriceX96: string | null;
  }>;
};

type VersesMetaBody = {
  verses: Array<{
    verseId: string;
    uAsset: string;
  }>;
};

/** Max pages per lane round so one catch-up tick stays bounded and never stalls shutdown. */
const MAX_PAGES_PER_ROUND = 20;
const MAX_POOL_META_CACHE_ENTRIES = 100_000;

export function createCandleGraphReader(
  config: Config,
  whitelist: Config['treasuryWhitelist'] = config.treasuryWhitelist,
): CandleGraphReader {
  // Bounded positive-only LRU cache keyed by "${chainId}:${poolId}"; misses and null startPriceX96 stay uncached.
  const metaCache = new Map<string, CandlePoolMeta>();
  const readCachedMeta = (key: string): CandlePoolMeta | undefined => {
    const cached = metaCache.get(key);
    if (cached === undefined) return undefined;
    metaCache.delete(key);
    metaCache.set(key, cached);
    return cached;
  };
  const writeCachedMeta = (key: string, meta: CandlePoolMeta): void => {
    metaCache.delete(key);
    metaCache.set(key, meta);
    while (metaCache.size > MAX_POOL_META_CACHE_ENTRIES) {
      const oldest = metaCache.keys().next().value;
      if (oldest === undefined) break;
      metaCache.delete(oldest);
    }
  };

  return {
    async fetchMainPoolSwaps(chainId, fromTimestampSec, signal) {
      const out: RawCandleSwap[] = [];
      let afterSwapKey = -1n;
      let truncated = false;

      for (let pageIndex = 0; pageIndex < MAX_PAGES_PER_ROUND; pageIndex += 1) {
        signal?.throwIfAborted();
        const data = (await executeRaw(
          config,
          chainId,
          MAIN_POOL_SWAPS_QUERY,
          {
            fromTs: fromTimestampSec.toString(),
            afterSwapKey: afterSwapKey.toString(),
            first: GRAPH_PAGE_MAX,
          },
          undefined,
          signal,
        )) as SwapsBody | undefined;

        const page = data?.poolSwaps;
        if (!Array.isArray(page)) {
          throw new GraphError(`subgraph for chain ${chainId} answered without poolSwaps`, chainId);
        }
        if (page.length === 0) break;

        let lastKeyOnPage = afterSwapKey;
        for (const row of page) {
          const blockNumber = BigInt(row.blockNumber);
          const key = swapOrderKey(blockNumber, row.logIndex);
          if (key > lastKeyOnPage) lastKeyOnPage = key;
          if (row.verseId === null) continue;
          out.push({
            id: row.id,
            chainId: row.chainId,
            poolId: row.poolId.toLowerCase(),
            verseId: BigInt(row.verseId),
            amount0: BigInt(row.amount0),
            amount1: BigInt(row.amount1),
            sqrtPriceX96: BigInt(row.sqrtPriceX96),
            blockNumber,
            logIndex: row.logIndex,
            blockTimestamp: BigInt(row.blockTimestamp),
          });
        }

        if (page.length < GRAPH_PAGE_MAX) break;
        if (lastKeyOnPage <= afterSwapKey) break;
        afterSwapKey = lastKeyOnPage;
        if (pageIndex === MAX_PAGES_PER_ROUND - 1) {
          truncated = true;
        }
      }
      return { swaps: out, truncated };
    },

    async fetchPoolMetas(chainId, poolIds, _verseIds, signal) {
      const out = new Map<string, CandlePoolMeta>();
      if (poolIds.length === 0) return out;

      const uAssetByVerse = new Map<string, string>();
      const rawPools: PoolsMetaBody['pools'] = [];

      const uniquePools = [...new Set(poolIds.map((id) => id.toLowerCase()))];
      const uncachedPools: string[] = [];
      for (const poolId of uniquePools) {
        const cached = readCachedMeta(`${chainId}:${poolId}`);
        if (cached !== undefined) {
          out.set(poolId, cached);
        } else {
          uncachedPools.push(poolId);
        }
      }
      if (uncachedPools.length === 0) return out;

      for (const poolChunk of chunked(uncachedPools, GRAPH_PAGE_MAX)) {
        signal?.throwIfAborted();
        const data = (await executeRaw(
          config,
          chainId,
          POOLS_META_QUERY,
          {
            poolIds: poolChunk,
            first: GRAPH_PAGE_MAX,
          },
          undefined,
          signal,
        )) as PoolsMetaBody | undefined;

        for (const pool of data?.pools ?? []) {
          rawPools.push(pool);
        }
      }

      const uniqueVerses = [
        ...new Set(rawPools.flatMap((pool) => (pool.verseId == null ? [] : [pool.verseId]))),
      ];
      if (uniqueVerses.length === 0) return out;

      for (const verseChunk of chunked(uniqueVerses, GRAPH_PAGE_MAX)) {
        signal?.throwIfAborted();
        const data = (await executeRaw(
          config,
          chainId,
          VERSES_META_QUERY,
          {
            verseIds: verseChunk,
            first: GRAPH_PAGE_MAX,
          },
          undefined,
          signal,
        )) as VersesMetaBody | undefined;

        for (const verse of data?.verses ?? []) {
          uAssetByVerse.set(verse.verseId, verse.uAsset.toLowerCase());
        }
      }

      for (const pool of rawPools) {
        if (pool.verseId == null) continue;
        const uAsset = uAssetByVerse.get(pool.verseId);
        if (uAsset === undefined) continue;
        const resolvedUAssetDecimals = resolveUAssetDecimals(whitelist, chainId, uAsset);
        if (resolvedUAssetDecimals === null) continue;
        const poolId = pool.poolId.toLowerCase();
        const meta: CandlePoolMeta = {
          poolId,
          verseId: BigInt(pool.verseId),
          currency0: pool.currency0.toLowerCase(),
          currency1: pool.currency1.toLowerCase(),
          uAsset,
          startPriceX96: pool.startPriceX96 == null ? null : BigInt(pool.startPriceX96),
          memecoinDecimals: 18,
          uAssetDecimals: resolvedUAssetDecimals,
        };
        if (meta.startPriceX96 !== null) {
          writeCachedMeta(`${chainId}:${poolId}`, meta);
        }
        out.set(poolId, meta);
      }
      return out;
    },
  };
}
