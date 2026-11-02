// Graph reader: hand-written GraphQL documents over fetch (no client library).
// Paging is keyset style — The Graph caps responses at 1000 rows and deep
// `skip` is unusable, so pages advance the (lastActivityAt, id) cursor instead.
// Every document also reads `_meta { block { number } }` so callers get the
// chain's index head alongside the data. BigInt-typed fields arrive as JSON
// strings and convert to bigint exactly once here; they never touch Number.
import type { Config } from '../config.ts';

/** The Graph hard cap on rows returned per query. */
export const GRAPH_PAGE_MAX = 1000;

/** Raised for unknown chains, transport failures, HTTP errors, and GraphQL error payloads. */
export class GraphError extends Error {
  readonly chainId: number;

  constructor(message: string, chainId: number) {
    super(message);
    this.name = 'GraphError';
    this.chainId = chainId;
  }
}

/** One Verse entity as the reader hands it to lanes — numbers already in bigint. */
export type VerseRow = {
  /** Graph entity id "{chainId}-{verseId}" — the keyset cursor component. */
  id: string;
  chainId: number;
  verseId: bigint;
  uAsset: string;
  /** genesis | locked | unlocked | refund */
  stage: string;
  flashGenesis: boolean;
  genesisRaised: bigint;
  leverageInterest: bigint;
  preorderRaised: bigint;
  participantCount: number;
  endTime: bigint;
  unlockTime: bigint;
  registeredAtTimestamp: bigint;
  /** Landed chain ids (schema `omnichainIds: [BigInt!]!`). */
  omnichainIds: bigint[];
  lastActivityAt: bigint;
};

/** One GraphQL response: a page of verses plus that request's `_meta` head block. */
export type VersePage = {
  verses: VerseRow[];
  headBlock: bigint;
};

export type GraphReader = {
  /**
   * Walk verses with lastActivityAt >= since (ties broken by id ascending)
   * page by page until exhausted. Yields one VersePage per request; the cursor
   * advances to the last row of each page, so ties split across pages are
   * neither duplicated nor dropped. `limit` is the page size (capped at
   * GRAPH_PAGE_MAX) and defaults to it.
   */
  fetchChangedVerses(
    chainId: number,
    since: bigint,
    afterId: string,
    limit?: number,
  ): AsyncGenerator<VersePage, void, unknown>;
  /** Batch read by verse id (`verseId_in`), chunked at the Graph row cap. */
  fetchVersesByIds(chainId: number, verseIds: readonly bigint[]): Promise<VersePage>;
};

const VERSE_FIELDS = `
    id
    verseId
    uAsset
    stage
    flashGenesis
    totalGenesisFunds
    totalLeveragedInterest
    totalPreorderFunds
    participantCount
    endTime
    unlockTime
    registeredAtTimestamp
    omnichainIds
    lastActivityAt`;

const CHANGED_VERSES_QUERY = `query ChangedVerses($since: BigInt!, $afterId: ID!, $first: Int!) {
  verses(
    where: { lastActivityAt_gte: $since, id_gt: $afterId }
    first: $first
    orderBy: lastActivityAt
    orderDirection: asc
  ) {${VERSE_FIELDS}}
  _meta { block { number } }
}`;

const VERSES_BY_IDS_QUERY = `query VersesByIds($ids: [BigInt!]!, $first: Int!) {
  verses(
    where: { verseId_in: $ids }
    first: $first
    orderBy: id
    orderDirection: asc
  ) {${VERSE_FIELDS}}
  _meta { block { number } }
}`;

type GraphVersePayload = {
  id: string;
  chainId: number;
  verseId: string;
  uAsset: string;
  stage: string;
  flashGenesis: boolean;
  totalGenesisFunds: string;
  totalLeveragedInterest: string;
  totalPreorderFunds: string;
  participantCount: number;
  endTime: string;
  unlockTime: string;
  registeredAtTimestamp: string;
  omnichainIds: string[];
  lastActivityAt: string;
};

type GraphResponseBody = {
  data?: { verses?: GraphVersePayload[]; _meta?: { block?: { number?: string } } };
  errors?: { message: string }[];
};

async function execute(
  config: Config,
  chainId: number,
  query: string,
  variables: Record<string, unknown>,
): Promise<{ verses: GraphVersePayload[]; headBlock: bigint }> {
  const endpoint = config.subgraphUrls[chainId];
  if (endpoint === undefined) {
    throw new GraphError(`no subgraph endpoint configured for chain ${chainId}`, chainId);
  }
  let response: Response;
  try {
    response = await fetch(endpoint, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ query, variables }),
    });
  } catch (cause) {
    throw new GraphError(
      `subgraph request to chain ${chainId} failed: ${cause instanceof Error ? cause.message : String(cause)}`,
      chainId,
    );
  }
  let body: GraphResponseBody;
  try {
    body = (await response.json()) as GraphResponseBody;
  } catch {
    throw new GraphError(
      `subgraph for chain ${chainId} returned non-JSON (HTTP ${response.status})`,
      chainId,
    );
  }
  if (!response.ok) {
    throw new GraphError(`subgraph for chain ${chainId} answered HTTP ${response.status}`, chainId);
  }
  if (body.errors !== undefined && body.errors.length > 0) {
    throw new GraphError(
      `subgraph query errors on chain ${chainId}: ${body.errors.map((e) => e.message).join('; ')}`,
      chainId,
    );
  }
  return {
    verses: body.data?.verses ?? [],
    headBlock: BigInt(body.data?._meta?.block?.number ?? '0'),
  };
}

function decodeVerse(payload: GraphVersePayload): VerseRow {
  return {
    id: payload.id,
    chainId: payload.chainId,
    verseId: BigInt(payload.verseId),
    uAsset: payload.uAsset,
    stage: payload.stage,
    flashGenesis: payload.flashGenesis,
    genesisRaised: BigInt(payload.totalGenesisFunds),
    leverageInterest: BigInt(payload.totalLeveragedInterest),
    preorderRaised: BigInt(payload.totalPreorderFunds),
    participantCount: payload.participantCount,
    endTime: BigInt(payload.endTime),
    unlockTime: BigInt(payload.unlockTime),
    registeredAtTimestamp: BigInt(payload.registeredAtTimestamp),
    omnichainIds: payload.omnichainIds.map((chainId) => BigInt(chainId)),
    lastActivityAt: BigInt(payload.lastActivityAt),
  };
}

function* chunkBy<T>(items: readonly T[], size: number): Generator<T[]> {
  for (let offset = 0; offset < items.length; offset += size) {
    yield items.slice(offset, offset + size);
  }
}

export function createGraphReader(config: Config): GraphReader {
  return {
    async *fetchChangedVerses(chainId, since, afterId, limit = GRAPH_PAGE_MAX) {
      const first = Math.min(limit, GRAPH_PAGE_MAX);
      let cursorTs = since;
      let cursorId = afterId;
      while (true) {
        const { verses, headBlock } = await execute(config, chainId, CHANGED_VERSES_QUERY, {
          since: cursorTs.toString(),
          afterId: cursorId,
          first,
        });
        if (verses.length === 0) return;
        const last = verses[verses.length - 1]!;
        const lastTs = BigInt(last.lastActivityAt);
        // The endpoint promises (lastActivityAt asc, id asc) with unique ids,
        // so every page's last row must move the cursor strictly forward; a
        // port that repeats a full page would otherwise loop forever.
        if (lastTs < cursorTs || (lastTs === cursorTs && last.id <= cursorId)) {
          throw new GraphError(
            `subgraph for chain ${chainId} returned a page that does not advance the keyset cursor`,
            chainId,
          );
        }
        yield { verses: verses.map(decodeVerse), headBlock };
        if (verses.length < first) return;
        cursorTs = lastTs;
        cursorId = last.id;
      }
    },

    async fetchVersesByIds(chainId, verseIds) {
      const merged: VerseRow[] = [];
      let headBlock = 0n;
      for (const chunk of chunkBy(verseIds, GRAPH_PAGE_MAX)) {
        const result = await execute(config, chainId, VERSES_BY_IDS_QUERY, {
          ids: chunk.map((id) => id.toString()),
          first: chunk.length,
        });
        merged.push(...result.verses.map(decodeVerse));
        headBlock = result.headBlock;
      }
      return { verses: merged, headBlock };
    },
  };
}
