// ---------------------------------------------------------------------------
// Graph reader: the rollup documents (hand-written GraphQL over fetch)
// ---------------------------------------------------------------------------

import type { Config } from '../../config.ts';
import { GRAPH_PAGE_MAX, executeRaw } from '../../ingest/graph.ts';
import { createHourBucketReader } from '../../ingest/hour-buckets.ts';

import type {
  RollupGraphData,
  RollupGraphReader,
  RollupVault,
  RollupVaultPage,
  VaultPayload,
} from './types.ts';

// The client is change-driven; `Vault.lastRateAt` and `Verse.yieldVault` are not
// indexed in the current subgraph schema, so the indexer should add `@index` to
// both before production scale (indexing both keeps the request count flat; the
// server scan still grows with the data).
// The watermark is the subgraph's indexed head, not the worker's wall clock:
// an accrual written while the indexer lags is still ahead of the head, so the
// next round's `since` cannot have stepped over it.
const VAULTS_CHANGED_QUERY = `query RollupVaultsChanged($since: BigInt!, $afterId: ID!, $first: Int!) {
  vaults(
    where: { lastRateAt_gte: $since, id_gt: $afterId }
    first: $first
    orderBy: id
    orderDirection: asc
  ) {
    id
    vault
    deployedAt
    lastRate
    lastRateAt
    startRate7d
  }
  _meta { block { timestamp } hasIndexingErrors }
}`;

const VAULTS_PAGE_QUERY = `query RollupVaultsPage($afterId: ID!, $first: Int!) {
  vaults(
    where: { id_gt: $afterId }
    first: $first
    orderBy: id
    orderDirection: asc
  ) {
    id
    vault
    deployedAt
    lastRate
    lastRateAt
    startRate7d
  }
  _meta { block { timestamp } hasIndexingErrors }
}`;

const VERSE_IDS_BY_VAULT_QUERY = `query RollupVerseIdsByVault($vaults: [Bytes!]!, $first: Int!) {
  verses(where: { yieldVault_in: $vaults }, first: $first) {
    verseId
    yieldVault
  }
}`;

function toVault(row: VaultPayload): RollupVault {
  return {
    id: row.id,
    vault: row.vault,
    deployedAt: BigInt(row.deployedAt),
    lastRate: BigInt(row.lastRate),
    lastRateAt: BigInt(row.lastRateAt),
    startRate7d: BigInt(row.startRate7d),
  };
}

async function execute(
  config: Config,
  chainId: number,
  query: string,
  variables: Record<string, unknown>,
  signal?: AbortSignal,
): Promise<RollupGraphData> {
  const data = await executeRaw(config, chainId, query, variables, undefined, signal);
  return (data ?? {}) as RollupGraphData;
}

function parseVaultPageMeta(
  meta: RollupGraphData['_meta'],
): Pick<RollupVaultPage, 'headTimestamp' | 'hasIndexingErrors'> {
  const head = meta?.block?.timestamp;
  // Accept both wire shapes: graph-node returns Int, but a self-hosted
  // indexer may serialize the same field as a BigInt string.
  const headSec =
    typeof head === 'number' ? head : typeof head === 'string' ? Number(head) : Number.NaN;
  return {
    headTimestamp: Number.isInteger(headSec) && headSec > 0 ? BigInt(headSec) : null,
    hasIndexingErrors: meta?.hasIndexingErrors === true,
  };
}

export function createRollupGraphReader(config: Config): RollupGraphReader {
  const buckets = createHourBucketReader(config);
  return {
    fetchHourBuckets: buckets.fetchHourBuckets,

    async fetchVaultsChangedPage(chainId, sinceSec, afterId, signal) {
      const data = await execute(
        config,
        chainId,
        VAULTS_CHANGED_QUERY,
        {
          since: sinceSec.toString(),
          afterId,
          first: GRAPH_PAGE_MAX,
        },
        signal,
      );
      return {
        rows: (data.vaults ?? []).map(toVault),
        ...parseVaultPageMeta(data._meta),
      };
    },

    async fetchVaultsPage(chainId, afterId, signal) {
      const data = await execute(
        config,
        chainId,
        VAULTS_PAGE_QUERY,
        {
          afterId,
          first: GRAPH_PAGE_MAX,
        },
        signal,
      );
      return {
        rows: (data.vaults ?? []).map(toVault),
        ...parseVaultPageMeta(data._meta),
      };
    },

    async fetchVerseIdsByVault(chainId, vaults, signal) {
      if (vaults.length === 0) return new Map();
      const data = await execute(
        config,
        chainId,
        VERSE_IDS_BY_VAULT_QUERY,
        {
          vaults: vaults.map((vault) => vault.toLowerCase()),
          first: GRAPH_PAGE_MAX,
        },
        signal,
      );
      const out = new Map<string, bigint>();
      for (const row of data.verses ?? []) {
        if (row.yieldVault === null) continue;
        out.set(row.yieldVault.toLowerCase(), BigInt(row.verseId));
      }
      return out;
    },
  };
}
