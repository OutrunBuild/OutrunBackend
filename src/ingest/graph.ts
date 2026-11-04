// Graph reader: hand-written GraphQL documents over fetch (no client library).
// Paging is keyset style — The Graph caps responses at 1000 rows and deep
// `skip` is unusable, so pages advance the (lastActivityAt, id) cursor instead.
// `id_gt` alone is NOT a safe tie-break across page boundaries: ids are compared
// lexicographically and globally, so a row with a later `lastActivityAt` but a
// smaller id would be excluded forever. The walk therefore drains one timestamp
// group at a time (`lastActivityAt_gte = lte = ts AND id_gt lastId`) and only
// then advances with `lastActivityAt_gt ts`, which carries no id filter.
// Every document also reads `_meta { block { number } }` so callers get the
// chain's index head alongside the data. BigInt-typed fields arrive as JSON
// strings and convert to bigint exactly once here; they never touch Number.
import type { Config } from '../config.ts';
import { errorMessageOf, isAbortError } from '../redact.ts';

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
  /** Registration request chain ids (schema `omnichainIds: [BigInt!]!`) — the
   * requested set, not landing evidence: a chain whose delivery failed never
   * creates the verse there. */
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
   * page by page until exhausted. Yields one VersePage per request. Each
   * timestamp group is drained with an id cursor before the walk advances to
   * `lastActivityAt_gt ts`, so a later timestamp whose id sorts before the
   * previous cursor is still visited. `limit` is the page size (capped at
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

const CHANGED_VERSES_START_QUERY = `query ChangedVersesStart($since: BigInt!, $first: Int!) {
  verses(
    where: { lastActivityAt_gte: $since }
    first: $first
    orderBy: lastActivityAt
    orderDirection: asc
  ) {${VERSE_FIELDS}}
  _meta { block { number } }
}`;

// Drain the rest of one timestamp group. `id_gt` only ever compares ids WITHIN
// this group, so a global lexicographic ordering cannot hide a row.
const CHANGED_VERSES_TIE_QUERY = `query ChangedVersesTie($ts: BigInt!, $afterId: ID!, $first: Int!) {
  verses(
    where: { lastActivityAt_gte: $ts, lastActivityAt_lte: $ts, id_gt: $afterId }
    first: $first
    orderBy: lastActivityAt
    orderDirection: asc
  ) {${VERSE_FIELDS}}
  _meta { block { number } }
}`;

// Advance to strictly later activity. No id filter: the whole next group is
// in scope regardless of its ids.
const CHANGED_VERSES_AFTER_QUERY = `query ChangedVersesAfter($afterTs: BigInt!, $first: Int!) {
  verses(
    where: { lastActivityAt_gt: $afterTs }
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
      signal: AbortSignal.timeout(config.graphRequestTimeoutMs),
    });
  } catch (cause) {
    throw new GraphError(
      `subgraph request to chain ${chainId} failed: ${errorMessageOf(cause)}`,
      chainId,
    );
  }
  let body: GraphResponseBody;
  try {
    body = (await response.json()) as GraphResponseBody;
  } catch (cause) {
    if (isAbortError(cause)) {
      throw new GraphError(
        `subgraph for chain ${chainId} timed out after ${config.graphRequestTimeoutMs}ms (HTTP ${response.status})`,
        chainId,
      );
    }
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
      // Three cursor modes: `start` (first page, no id filter), `tie` (one
      // timestamp group, id_gt inside it) and `after` (strictly later activity,
      // no id filter). A full page always hands over to `tie` at its last
      // (ts, id), so a page boundary inside a group is drained by id next.
      let mode: 'start' | 'tie' | 'after' = afterId === '' ? 'start' : 'tie';
      let tieTs = since;
      let tieId = afterId;
      let afterTs = since;
      while (true) {
        let query: string;
        let variables: Record<string, unknown>;
        if (mode === 'start') {
          query = CHANGED_VERSES_START_QUERY;
          variables = { since: since.toString(), first };
        } else if (mode === 'tie') {
          query = CHANGED_VERSES_TIE_QUERY;
          variables = { ts: tieTs.toString(), afterId: tieId, first };
        } else {
          query = CHANGED_VERSES_AFTER_QUERY;
          variables = { afterTs: afterTs.toString(), first };
        }
        const { verses, headBlock } = await execute(config, chainId, query, variables);

        if (verses.length === 0) {
          // An exhausted tie group is not the end of the walk: rows with a
          // later timestamp still follow.
          if (mode === 'tie') {
            afterTs = tieTs;
            mode = 'after';
            continue;
          }
          return;
        }

        const last = verses[verses.length - 1]!;
        const lastTs = BigInt(last.lastActivityAt);
        if (mode === 'tie' && (lastTs !== tieTs || last.id <= tieId)) {
          throw new GraphError(
            `subgraph for chain ${chainId} returned a tie page that does not advance the id cursor`,
            chainId,
          );
        }
        if (mode === 'after' && lastTs <= afterTs) {
          throw new GraphError(
            `subgraph for chain ${chainId} returned an activity page that does not advance the timestamp cursor`,
            chainId,
          );
        }

        yield { verses: verses.map(decodeVerse), headBlock };

        if (verses.length < first) {
          if (mode === 'tie') {
            // The group is fully drained; later timestamps may still exist.
            afterTs = tieTs;
            mode = 'after';
            continue;
          }
          return;
        }
        // Full page: continue inside the last row's timestamp group by id.
        tieTs = lastTs;
        tieId = last.id;
        mode = 'tie';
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
