// ---------------------------------------------------------------------------
// Graph reader: the two price-lane documents (hand-written GraphQL over fetch)
// ---------------------------------------------------------------------------

import { chunked as chunkedBy } from '../../chunk.ts';
import type { Config } from '../../config.ts';
import { GRAPH_PAGE_MAX, executeRaw } from '../../ingest/graph.ts';
import { createHourBucketReader } from '../../ingest/hour-buckets.ts';

import type { PriceGraphBody, PriceGraphReader, PricePool } from './types.ts';

const MAIN_POOLS_QUERY = `query MainPools($ids: [BigInt!]!, $first: Int!) {
  pools(
    where: { verseId_in: $ids }
    first: $first
    orderBy: id
    orderDirection: asc
  ) { verseId currency0 currency1 lastSqrtPriceX96 }
}`;

async function execute(
  config: Config,
  chainId: number,
  query: string,
  variables: Record<string, unknown>,
  signal?: AbortSignal,
): Promise<PriceGraphBody['data']> {
  const data = await executeRaw(config, chainId, query, variables, undefined, signal);
  return data as PriceGraphBody['data'];
}

export function createPriceGraphReader(config: Config): PriceGraphReader {
  const buckets = createHourBucketReader(config);
  return {
    fetchHourBuckets: buckets.fetchHourBuckets,

    async fetchMainPools(chainId, verseIds, signal) {
      const out = new Map<string, PricePool>();
      for (const chunk of chunkedBy(verseIds, GRAPH_PAGE_MAX)) {
        const data = await execute(
          config,
          chainId,
          MAIN_POOLS_QUERY,
          {
            ids: chunk.map((id) => id.toString()),
            first: chunk.length,
          },
          signal,
        );
        for (const pool of data?.pools ?? []) {
          out.set(pool.verseId, {
            verseId: BigInt(pool.verseId),
            currency0: pool.currency0,
            currency1: pool.currency1,
            sqrtPriceX96: pool.lastSqrtPriceX96 === null ? null : BigInt(pool.lastSqrtPriceX96),
          });
        }
      }
      return out;
    },
  };
}
