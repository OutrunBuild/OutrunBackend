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
import { chunked as chunkBy } from '../chunk.ts';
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
  /** Leveraged principal the launcher borrowed into genesis (schema
   *  `totalLeveragedDebt` = POLend `getTotalLeveragedDebt`). The genesis market cap is
   *  funded from normal + this; `leverageInterest` is only the interest the user paid. */
  leveragedDebt: bigint;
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

/**
 * One exclusive cursor per root: `seq_gt` of the last consumed event
 * (subgraph `seq = blockNumber × 1e6 + logIndex`). A single monotonic field
 * removes the (timestamp, id) tie-break and the same-second-head race: a block
 * indexed after a page always has a larger block number, hence a larger seq.
 */
export type TreasuryEventCursors = {
  deployments: bigint;
  activities: bigint;
  claims: bigint;
};

/** All three feeds starting at `seq` (0 = from the beginning, for tests). */
export function emptyTreasuryEventCursors(seq = 0n): TreasuryEventCursors {
  return { deployments: seq, activities: seq, claims: seq };
}

/** Graph head + deployment identity for the treasury event feed. */
export type TreasuryFeedHead = {
  /** Latest block the subgraph has indexed. */
  block: bigint;
  /** Subgraph deployment id: changes on every full reindex/graft. */
  deployment: string;
};

/** A page of treasury-invalidation events, deduped to the verses they touch. */
export type TreasuryEventPage = {
  /** Distinct verses with a balance-changing event after the cursor. */
  verseIds: bigint[];
  /** Per-feed cursors after this page (last consumed seq). */
  cursors: TreasuryEventCursors;
  /** Events read this page, before verse dedupe. */
  events: number;
};

/** The governance-event feed the treasury lane consumes to invalidate rows. */
export type TreasuryEventReader = {
  /** Current subgraph head block and deployment id (one request per chain). */
  fetchTreasuryHead(chainId: number, signal?: AbortSignal): Promise<TreasuryFeedHead>;
  fetchTreasuryEvents(
    chainId: number,
    cursors: TreasuryEventCursors,
    limit?: number,
    signal?: AbortSignal,
  ): Promise<TreasuryEventPage>;
};

export type GraphReader = {
  /**
   * Walk verses with lastActivityAt >= since (ties broken by id ascending)
   * page by page until exhausted. Yields one VersePage per request. Each
   * timestamp group is drained with an id cursor before the walk advances to
   * `lastActivityAt_gt ts`, so a later timestamp whose id sorts before the
   * previous cursor is still visited. `limit` is the page size (capped at
   * GRAPH_PAGE_MAX) and defaults to it. `signal` is the caller's shutdown:
   * once it aborts, the request in flight is cancelled and the read rejects
   * with the abort itself (the same holds for `fetchVersesByIds`).
   */
  fetchChangedVerses(
    chainId: number,
    since: bigint,
    afterId: string,
    limit?: number,
    signal?: AbortSignal,
  ): AsyncGenerator<VersePage, void, unknown>;
  /** Batch read by verse id (`verseId_in`), chunked at the Graph row cap. */
  fetchVersesByIds(
    chainId: number,
    verseIds: readonly bigint[],
    signal?: AbortSignal,
  ): Promise<VersePage>;
  /**
   * Optional so test doubles built before the treasury event feed still
   * type-check. Production readers always implement them. Declared through
   * TreasuryEventReader so the two views of the feed cannot drift apart.
   */
  fetchTreasuryHead?: TreasuryEventReader['fetchTreasuryHead'];
  fetchTreasuryEvents?: TreasuryEventReader['fetchTreasuryEvents'];
};

const VERSE_FIELDS = `
    id
    verseId
    uAsset
    stage
    flashGenesis
    totalGenesisFunds
    totalLeveragedInterest
    totalLeveragedDebt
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

// Balance-changing governance events, one independent keyset per root.
// GovernorDeployment is the settlement first-read trigger (spec §16 "该 verse
// 结算、governor 部署"). `kind_in` keeps only the three balance movements the
// Incentivizer records (income | spend | sync). RewardClaimed is a payout out
// of the Governor (it emits no TreasuryActivity), so it is a separate root.
// Activity/claim `verseId` is the subgraph's incentivizer -> verse reverse map;
// a null row is skipped.
type TreasuryFeed = 'deployments' | 'activities' | 'claims';

const TREASURY_FEED_ROOT: Record<TreasuryFeed, string> = {
  deployments: 'governorDeployments',
  activities: 'treasuryActivities',
  claims: 'governanceRewardClaims',
};

const TREASURY_FEED_NAME: Record<TreasuryFeed, string> = {
  deployments: 'Deployments',
  activities: 'Activities',
  claims: 'Claims',
};

const TREASURY_FEED_KIND =
  'kind_in: ["income", "spend", "sync"]';

/**
 * One page of one root, keyed on the subgraph's monotonic `seq`. `seq_gt` is
 * exclusive and the cursor is the last consumed seq, so a full page and a short
 * page take the same next position; no tie state is needed.
 */
function treasuryFeedQuery(feed: TreasuryFeed): string {
  const root = TREASURY_FEED_ROOT[feed];
  const kind = feed === 'activities' ? `, ${TREASURY_FEED_KIND}` : '';
  return `query TreasuryPage${TREASURY_FEED_NAME[feed]}($seq: BigInt!, $first: Int!) {
  ${root}(
    where: { seq_gt: $seq${kind} }
    first: $first
    orderBy: seq
    orderDirection: asc
  ) { verseId seq }
}`;
}

// `deployment` identifies the subgraph deployment (changes on reindex/graft);
// `block` initializes a fresh cursor at the current head, not at genesis.
const TREASURY_HEAD_QUERY = `query TreasuryHead {
  _meta { block { number } deployment }
}`;

type TreasuryEventPayload = {
  verseId: string | null;
  seq: string;
};

type GraphVersePayload = {
  id: string;
  verseId: string;
  uAsset: string;
  stage: string;
  flashGenesis: boolean;
  totalGenesisFunds: string;
  totalLeveragedInterest: string;
  totalLeveragedDebt: string;
  totalPreorderFunds: string;
  participantCount: number;
  endTime: string;
  unlockTime: string;
  registeredAtTimestamp: string;
  omnichainIds: string[];
  lastActivityAt: string;
};

type GraphResponseBody = {
  data?: Record<string, unknown>;
  errors?: { message: string }[];
};

/** Every failure mode of one subgraph POST, before it is turned into an Error. */
export type SubgraphFailure =
  | { kind: 'unconfigured'; chainId: number }
  | { kind: 'transport'; chainId: number; cause: unknown }
  | { kind: 'timeout'; chainId: number; status: number; timeoutMs: number }
  | { kind: 'non-json'; chainId: number; status: number }
  | { kind: 'http'; chainId: number; status: number }
  | { kind: 'graphql'; chainId: number; errors: readonly { message: string }[] };

/** Callers with a different error contract (runtime's governor reader) supply this. */
export type SubgraphErrorFactory = (failure: SubgraphFailure) => Error;

function graphErrorOf(failure: SubgraphFailure): Error {
  switch (failure.kind) {
    case 'unconfigured':
      return new GraphError(`no subgraph endpoint configured for chain ${failure.chainId}`, failure.chainId);
    case 'transport':
      return new GraphError(
        `subgraph request to chain ${failure.chainId} failed: ${errorMessageOf(failure.cause)}`,
        failure.chainId,
      );
    case 'timeout':
      return new GraphError(
        `subgraph for chain ${failure.chainId} timed out after ${failure.timeoutMs}ms (HTTP ${failure.status})`,
        failure.chainId,
      );
    case 'non-json':
      return new GraphError(
        `subgraph for chain ${failure.chainId} returned non-JSON (HTTP ${failure.status})`,
        failure.chainId,
      );
    case 'http':
      return new GraphError(
        `subgraph for chain ${failure.chainId} answered HTTP ${failure.status}`,
        failure.chainId,
      );
    case 'graphql':
      return new GraphError(
        `subgraph query errors on chain ${failure.chainId}: ${failure.errors.map((e) => e.message).join('; ')}`,
        failure.chainId,
      );
  }
}

/**
 * The request deadline, cut short by the caller's shutdown signal when it has
 * one: whatever aborts first ends the request.
 */
export function requestSignal(timeoutMs: number, signal: AbortSignal | undefined): AbortSignal {
  const deadline = AbortSignal.timeout(timeoutMs);
  return signal === undefined ? deadline : AbortSignal.any([signal, deadline]);
}

/**
 * `signal`, when given, is the caller's shutdown: the request in flight is
 * cancelled at once and the call rejects with the abort itself, never wrapped
 * — a wrapped abort would read as a lane failure back in the lane.
 */
export async function executeRaw(
  config: Pick<Config, 'subgraphUrls' | 'graphRequestTimeoutMs'>,
  chainId: number,
  query: string,
  variables: Record<string, unknown>,
  makeError: SubgraphErrorFactory = graphErrorOf,
  signal?: AbortSignal,
): Promise<Record<string, unknown> | undefined> {
  const endpoint = config.subgraphUrls[chainId];
  if (endpoint === undefined) {
    throw makeError({ kind: 'unconfigured', chainId });
  }
  let response: Response;
  try {
    response = await fetch(endpoint, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ query, variables }),
      signal: requestSignal(config.graphRequestTimeoutMs, signal),
    });
  } catch (cause) {
    if (signal?.aborted) throw cause;
    throw makeError({ kind: 'transport', chainId, cause });
  }
  let body: GraphResponseBody;
  try {
    body = (await response.json()) as GraphResponseBody;
  } catch (cause) {
    if (signal?.aborted) throw cause;
    if (isAbortError(cause)) {
      throw makeError({
        kind: 'timeout',
        chainId,
        status: response.status,
        timeoutMs: config.graphRequestTimeoutMs,
      });
    }
    throw makeError({ kind: 'non-json', chainId, status: response.status });
  }
  if (!response.ok) {
    throw makeError({ kind: 'http', chainId, status: response.status });
  }
  if (body.errors !== undefined && body.errors.length > 0) {
    throw makeError({ kind: 'graphql', chainId, errors: body.errors });
  }
  return body.data;
}

async function execute(
  config: Config,
  chainId: number,
  query: string,
  variables: Record<string, unknown>,
  signal?: AbortSignal,
): Promise<{ verses: GraphVersePayload[]; headBlock: bigint }> {
  const data = await executeRaw(config, chainId, query, variables, graphErrorOf, signal);
  const meta = data?._meta as { block?: { number?: string } } | undefined;
  return {
    verses: (data?.verses ?? []) as GraphVersePayload[],
    headBlock: BigInt(meta?.block?.number ?? '0'),
  };
}

/**
 * The chain id is the reader's own argument, not a wire field: every document is
 * scoped to one subgraph, so the request already says which chain the rows belong
 * to, and a response never has to carry it (the payload type has no `chainId`).
 */
function decodeVerse(payload: GraphVersePayload, chainId: number): VerseRow {
  return {
    id: payload.id,
    chainId,
    verseId: BigInt(payload.verseId),
    uAsset: payload.uAsset,
    stage: payload.stage,
    flashGenesis: payload.flashGenesis,
    genesisRaised: BigInt(payload.totalGenesisFunds),
    leverageInterest: BigInt(payload.totalLeveragedInterest),
    leveragedDebt: BigInt(payload.totalLeveragedDebt),
    preorderRaised: BigInt(payload.totalPreorderFunds),
    participantCount: payload.participantCount,
    endTime: BigInt(payload.endTime),
    unlockTime: BigInt(payload.unlockTime),
    registeredAtTimestamp: BigInt(payload.registeredAtTimestamp),
    omnichainIds: payload.omnichainIds.map((chainId) => BigInt(chainId)),
    lastActivityAt: BigInt(payload.lastActivityAt),
  };
}

/**
 * One page of one treasury feed. `seq_gt` is exclusive, so a full or a short
 * page takes the same next cursor (the last consumed seq); the next request
 * starts strictly after it. A block indexed after this page has a larger
 * blockNumber, hence a larger seq, so it can never be skipped by a page
 * boundary — no timestamp tie-break or head-second pin is needed.
 */
async function fetchTreasuryFeedPage(
  config: Config,
  chainId: number,
  feed: TreasuryFeed,
  seq: bigint,
  first: number,
  signal?: AbortSignal,
): Promise<{ rows: TreasuryEventPayload[]; next: bigint }> {
  const data = await executeRaw(
    config,
    chainId,
    treasuryFeedQuery(feed),
    {
      seq: seq.toString(),
      first,
    },
    graphErrorOf,
    signal,
  );
  const rows = (data?.[TREASURY_FEED_ROOT[feed]] ?? []) as TreasuryEventPayload[];
  if (rows.length === 0) return { rows, next: seq };
  return { rows, next: BigInt(rows[rows.length - 1]!.seq) };
}

async function fetchTreasuryHeadPage(
  config: Config,
  chainId: number,
  signal?: AbortSignal,
): Promise<TreasuryFeedHead> {
  const data = await executeRaw(config, chainId, TREASURY_HEAD_QUERY, {}, graphErrorOf, signal);
  const meta = data?._meta as
    | { block?: { number?: string }; deployment?: string }
    | undefined;
  const block = meta?.block?.number;
  const deployment = meta?.deployment;
  if (typeof block !== 'string' || typeof deployment !== 'string') {
    // The head seeds a fresh cursor and the deployment id detects a reindex;
    // without them the feed must fail visibly, never run with the guard off.
    throw new GraphError(
      `subgraph for chain ${chainId} answered without _meta.block.number/deployment`,
      chainId,
    );
  }
  return { block: BigInt(block), deployment };
}

export function createGraphReader(config: Config): GraphReader & TreasuryEventReader {
  return {
    async *fetchChangedVerses(chainId, since, afterId, limit = GRAPH_PAGE_MAX, signal) {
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
        const { verses, headBlock } = await execute(config, chainId, query, variables, signal);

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

        yield { verses: verses.map((payload) => decodeVerse(payload, chainId)), headBlock };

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

    async fetchVersesByIds(chainId, verseIds, signal) {
      const merged: VerseRow[] = [];
      let headBlock = 0n;
      for (const chunk of chunkBy(verseIds, GRAPH_PAGE_MAX)) {
        const result = await execute(
          config,
          chainId,
          VERSES_BY_IDS_QUERY,
          {
            ids: chunk.map((id) => id.toString()),
            first: chunk.length,
          },
          signal,
        );
        merged.push(...result.verses.map((payload) => decodeVerse(payload, chainId)));
        headBlock = result.headBlock;
      }
      return { verses: merged, headBlock };
    },

    async fetchTreasuryHead(chainId, signal) {
      return fetchTreasuryHeadPage(config, chainId, signal);
    },

    async fetchTreasuryEvents(chainId, cursors, limit = GRAPH_PAGE_MAX, signal) {
      const first = Math.min(limit, GRAPH_PAGE_MAX);
      const [deployments, activities, claims] = await Promise.all([
        fetchTreasuryFeedPage(config, chainId, 'deployments', cursors.deployments, first, signal),
        fetchTreasuryFeedPage(config, chainId, 'activities', cursors.activities, first, signal),
        fetchTreasuryFeedPage(config, chainId, 'claims', cursors.claims, first, signal),
      ]);
      const rows = [...deployments.rows, ...activities.rows, ...claims.rows];
      const verseIds: bigint[] = [];
      const seen = new Set<string>();
      for (const row of rows) {
        // A row written before the reverse map landed has no verse id; it
        // cannot enqueue anything and reconcile remains its backstop.
        if (row.verseId === null) continue;
        const verseId = BigInt(row.verseId);
        const key = verseId.toString();
        if (seen.has(key)) continue;
        seen.add(key);
        verseIds.push(verseId);
      }
      return {
        verseIds,
        cursors: {
          deployments: deployments.next,
          activities: activities.next,
          claims: claims.next,
        },
        events: rows.length,
      };
    },
  };
}
