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
  /** Leveraged interest leg (totalLeveragedInterest): real-uAsset interest plus
   *  GenesisCredit-funded interest. */
  leverageInterest: bigint;
  /** GenesisCredit-funded slice included in leverageInterest (totalCreditInterest);
   *  excluded from the genesis launch threshold. */
  creditInterest: bigint;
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

/** Minimal identity and keyset cursor row for missing-row scans. */
export type VerseIdRow = {
  /** Graph entity id "{chainId}-{verseId}" — the keyset cursor component. */
  id: string;
  chainId: number;
  verseId: bigint;
  lastActivityAt: bigint;
};

/** One GraphQL response: a page of slim verse ids plus that request's `_meta` head block. */
export type VerseIdPage = {
  verses: VerseIdRow[];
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
type TreasuryEventPage = {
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
  /**
   * Steady-state form: one request returns the head deployment/block and all
   * three feed pages for the supplied cursors. Callers must still check the
   * deployment id before trusting the pages.
   */
  fetchTreasuryFeed?(
    chainId: number,
    cursors: TreasuryEventCursors,
    limit?: number,
    signal?: AbortSignal,
  ): Promise<{ head: TreasuryFeedHead; page: TreasuryEventPage }>;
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
  /**
   * Optional slim keyset walk returning only `{ id, verseId, lastActivityAt }`.
   * Shares the `(lastActivityAt, id)` pagination state machine with
   * `fetchChangedVerses`. Callers fall back to `fetchChangedVerses` when absent.
   */
  fetchVerseIds?(
    chainId: number,
    since: bigint,
    afterId: string,
    limit?: number,
    signal?: AbortSignal,
  ): AsyncGenerator<VerseIdPage, void, unknown>;
  /** Batch read by verse id (`verseId_in`), chunked at the Graph row cap. */
  fetchVersesByIds(
    chainId: number,
    verseIds: readonly bigint[],
    signal?: AbortSignal,
  ): Promise<VersePage>;
  /**
   * Optional so test doubles that omit the feed still type-check. Production
   * readers always implement them. Declared through TreasuryEventReader so
   * the two views of the feed cannot drift apart.
   */
  fetchTreasuryHead?: TreasuryEventReader['fetchTreasuryHead'];
  fetchTreasuryEvents?: TreasuryEventReader['fetchTreasuryEvents'];
  fetchTreasuryFeed?: TreasuryEventReader['fetchTreasuryFeed'];
};

const VERSE_FIELDS = `
    id
    verseId
    uAsset
    stage
    flashGenesis
    totalGenesisFunds
    totalLeveragedInterest
    totalCreditInterest
    totalLeveragedDebt
    totalPreorderFunds
    participantCount
    endTime
    unlockTime
    registeredAtTimestamp
    omnichainIds
    lastActivityAt`;

const VERSE_ID_FIELDS = `
    id
    verseId
    lastActivityAt`;

type ChangedVersesQueries = {
  start: string;
  tie: string;
  tieOpen: string;
  after: string;
};

function changedVersesQueries(namePrefix: string, fields: string): ChangedVersesQueries {
  return {
    start: `query ${namePrefix}Start($since: BigInt!, $first: Int!) {
  verses(
    where: { lastActivityAt_gte: $since }
    first: $first
    orderBy: lastActivityAt
    orderDirection: asc
  ) {${fields}}
  _meta { block { number } }
}`,
    // Drain one timestamp group in id order. graph-node does not promise an order
    // between rows that share the ordered field, so this query must order by `id`
    // explicitly: `id_gt` is a safe cursor only when the page is id-ordered. An
    // empty `afterId` starts at the group's beginning, which the walk uses after
    // holding back the last group of an activity-ordered page.
    tie: `query ${namePrefix}Tie($ts: BigInt!, $afterId: ID!, $first: Int!) {
  verses(
    where: { lastActivityAt_gte: $ts, lastActivityAt_lte: $ts, id_gt: $afterId }
    first: $first
    orderBy: id
    orderDirection: asc
  ) {${fields}}
  _meta { block { number } }
}`,
    // The first page of a held-back group has no id cursor yet. A dedicated
    // document avoids relying on how the endpoint treats an empty `ID` filter.
    tieOpen: `query ${namePrefix}TieOpen($ts: BigInt!, $first: Int!) {
  verses(
    where: { lastActivityAt_gte: $ts, lastActivityAt_lte: $ts }
    first: $first
    orderBy: id
    orderDirection: asc
  ) {${fields}}
  _meta { block { number } }
}`,
    // Advance to strictly later activity. No id filter: the whole next group is
    // in scope regardless of its ids.
    after: `query ${namePrefix}After($afterTs: BigInt!, $first: Int!) {
  verses(
    where: { lastActivityAt_gt: $afterTs }
    first: $first
    orderBy: lastActivityAt
    orderDirection: asc
  ) {${fields}}
  _meta { block { number } }
}`,
  };
}

const CHANGED_VERSES_QUERIES = changedVersesQueries('ChangedVerses', VERSE_FIELDS);
const CHANGED_VERSE_IDS_QUERIES = changedVersesQueries('ChangedVerseIds', VERSE_ID_FIELDS);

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
// GovernorDeployment is the settlement first-read trigger. `kind_in` keeps only
// the three balance movements the Incentivizer records (income | spend | sync).
// RewardClaimed is a payout out of the Governor (it emits no TreasuryActivity),
// so it is a separate root. Activity/claim `verseId` is the subgraph's
// incentivizer -> verse reverse map; a null row is skipped.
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

const TREASURY_FEED_KIND = 'kind_in: ["income", "spend", "sync"]';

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

// Steady-state feed poll: one request returns the head plus all three feed
// pages, each with its own exclusive seq cursor. The caller must compare the
// returned deployment id with its stored one before trusting the pages.
const TREASURY_FEED_QUERY = `query TreasuryFeed($depSeq: BigInt!, $actSeq: BigInt!, $claimSeq: BigInt!, $first: Int!) {
  governorDeployments(
    where: { seq_gt: $depSeq }
    first: $first
    orderBy: seq
    orderDirection: asc
  ) { verseId seq }
  treasuryActivities(
    where: { seq_gt: $actSeq, kind_in: ["income", "spend", "sync"] }
    first: $first
    orderBy: seq
    orderDirection: asc
  ) { verseId seq }
  governanceRewardClaims(
    where: { seq_gt: $claimSeq }
    first: $first
    orderBy: seq
    orderDirection: asc
  ) { verseId seq }
  _meta { block { number } deployment }
}`;

type TreasuryEventPayload = {
  verseId: string | null;
  seq: string;
};

type GraphVerseIdPayload = {
  id: string;
  verseId: string;
  lastActivityAt: string;
};

type GraphVersePayload = GraphVerseIdPayload & {
  uAsset: string;
  stage: string;
  flashGenesis: boolean;
  totalGenesisFunds: string;
  totalLeveragedInterest: string;
  totalCreditInterest: string;
  totalLeveragedDebt: string;
  totalPreorderFunds: string;
  participantCount: number;
  endTime: string;
  unlockTime: string;
  registeredAtTimestamp: string;
  omnichainIds: string[];
};

type GraphResponseBody = {
  data?: Record<string, unknown>;
  errors?: { message: string }[];
};

/** Every failure mode of one subgraph POST, before it is turned into an Error. */
export type SubgraphFailure =
  | { kind: 'unconfigured'; chainId: number }
  | { kind: 'transport'; chainId: number; cause: unknown }
  | { kind: 'timeout'; chainId: number; status: number | null; timeoutMs: number }
  | { kind: 'non-json'; chainId: number; status: number }
  | { kind: 'http'; chainId: number; status: number }
  | { kind: 'rate-limited'; chainId: number; retryInMs: number }
  | { kind: 'graphql'; chainId: number; errors: readonly { message: string }[] };

/** Callers with a different error contract (runtime's governor reader) supply this. */
type SubgraphErrorFactory = (failure: SubgraphFailure) => Error;

function graphErrorOf(failure: SubgraphFailure): Error {
  switch (failure.kind) {
    case 'unconfigured':
      return new GraphError(
        `no subgraph endpoint configured for chain ${failure.chainId}`,
        failure.chainId,
      );
    case 'transport':
      return new GraphError(
        `subgraph request to chain ${failure.chainId} failed: ${errorMessageOf(failure.cause)}`,
        failure.chainId,
      );
    case 'timeout': {
      const status = failure.status === null ? '' : ` (HTTP ${failure.status})`;
      return new GraphError(
        `subgraph for chain ${failure.chainId} timed out after ${failure.timeoutMs}ms${status}`,
        failure.chainId,
      );
    }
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
    case 'rate-limited':
      return new GraphError(
        `subgraph for chain ${failure.chainId} is rate limited; retry in ${Math.ceil(failure.retryInMs / 1000)}s`,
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

const RATE_LIMIT_DEFAULT_MS = 60_000;
const RATE_LIMIT_MAX_MS = 24 * 60 * 60_000;

/** endpoint -> epoch ms until which that subgraph endpoint is not called. */
const rateLimitedUntil = new Map<string, number>();

function retryAfterHeaderMs(headers: Headers, nowMs: number): number | null {
  const raw = headers.get('retry-after')?.trim();
  if (raw === undefined || raw === '') return null;
  if (/^\d+$/.test(raw)) return Number(raw) * 1000;
  const parsed = Date.parse(raw);
  return Number.isFinite(parsed) ? parsed - nowMs : null;
}

function resetHeaderMs(headers: Headers, nowMs: number): number | null {
  const raw = headers.get('x-ratelimit-reset')?.trim();
  if (raw === undefined || raw === '') return null;
  const value = Number(raw);
  if (!Number.isFinite(value) || value <= 0) return null;
  const epochMs = value > 1e12 ? value : value * 1000;
  return epochMs - nowMs;
}

/** Remaining cooldown in ms for an endpoint after a 429, or 0 when it can be called. */
export function graphRateLimitRemainingMs(endpoint: string, nowMs = Date.now()): number {
  const until = rateLimitedUntil.get(endpoint);
  if (until === undefined) return 0;
  const remaining = until - nowMs;
  if (remaining <= 0) {
    rateLimitedUntil.delete(endpoint);
    return 0;
  }
  return remaining;
}

/**
 * Record a 429 for one endpoint: honor Retry-After and x-ratelimit-reset
 * (whichever is later), falling back to one minute when neither is usable.
 * Returns the cooldown applied, in ms.
 */
export function recordGraphRateLimit(
  endpoint: string,
  headers: Headers,
  nowMs = Date.now(),
): number {
  const candidates = [retryAfterHeaderMs(headers, nowMs), resetHeaderMs(headers, nowMs)].filter(
    (value): value is number => value !== null && Number.isFinite(value) && value > 0,
  );
  const chosen = candidates.length > 0 ? Math.max(...candidates) : RATE_LIMIT_DEFAULT_MS;
  const cooldown = Math.min(Math.max(chosen, 1000), RATE_LIMIT_MAX_MS);
  const until = Math.max(rateLimitedUntil.get(endpoint) ?? 0, nowMs + cooldown);
  rateLimitedUntil.set(endpoint, until);
  return until - nowMs;
}

/** Test seam: clear endpoint cooldown state. */
export function resetGraphRateLimitState(endpoint?: string): void {
  if (endpoint === undefined) rateLimitedUntil.clear();
  else rateLimitedUntil.delete(endpoint);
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
  signal?.throwIfAborted();
  const limitedFor = graphRateLimitRemainingMs(endpoint);
  if (limitedFor > 0) {
    throw makeError({ kind: 'rate-limited', chainId, retryInMs: limitedFor });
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
    if (isAbortError(cause)) {
      throw makeError({
        kind: 'timeout',
        chainId,
        status: null,
        timeoutMs: config.graphRequestTimeoutMs,
      });
    }
    throw makeError({ kind: 'transport', chainId, cause });
  }
  if (response.status === 429) {
    const retryInMs = recordGraphRateLimit(endpoint, response.headers);
    response.body?.cancel().catch(() => {});
    throw makeError({ kind: 'rate-limited', chainId, retryInMs });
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

/**
 * `_meta.block.number` is an `Int` on the wire (JSON number) but some gateways
 * serialize scalars as strings; accept both and reject anything that is not a
 * non-negative integer. A block number never exceeds 2^53.
 */
function metaBlockNumber(value: string | number | undefined): bigint | null {
  if (typeof value === 'number') {
    return Number.isSafeInteger(value) && value >= 0 ? BigInt(value) : null;
  }
  if (typeof value === 'string' && /^\d+$/.test(value)) return BigInt(value);
  return null;
}

async function execute<TPayload extends GraphVerseIdPayload = GraphVersePayload>(
  config: Config,
  chainId: number,
  query: string,
  variables: Record<string, unknown>,
  signal?: AbortSignal,
): Promise<{ verses: TPayload[]; headBlock: bigint }> {
  const data = await executeRaw(config, chainId, query, variables, graphErrorOf, signal);
  const meta = data?._meta as { block?: { number?: string | number } } | undefined;
  const head = metaBlockNumber(meta?.block?.number);
  if (head === null) {
    // Every reader document selects `_meta { block { number } }`; a response
    // without it cannot prove how far it scanned, so it must not become a
    // silent `0` that the monotonic scanned watermark then discards.
    throw new GraphError(
      `subgraph for chain ${chainId} answered without _meta.block.number`,
      chainId,
    );
  }
  return {
    verses: (data?.verses ?? []) as TPayload[],
    headBlock: head,
  };
}

/**
 * The chain id is the reader's own argument, not a wire field: every document is
 * scoped to one subgraph, so the request already says which chain the rows belong
 * to, and a response never has to carry it (the payload type has no `chainId`).
 */
function decodeVerseId(payload: GraphVerseIdPayload, chainId: number): VerseIdRow {
  return {
    id: payload.id,
    chainId,
    verseId: BigInt(payload.verseId),
    lastActivityAt: BigInt(payload.lastActivityAt),
  };
}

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
    creditInterest: BigInt(payload.totalCreditInterest),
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

async function fetchTreasuryFeedRootPage(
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

function parseTreasuryHeadMeta(
  chainId: number,
  data: Record<string, unknown> | undefined,
): TreasuryFeedHead {
  const meta = data?._meta as
    | { block?: { number?: string | number }; deployment?: string }
    | undefined;
  const block = metaBlockNumber(meta?.block?.number);
  const deployment = meta?.deployment;
  if (block === null || typeof deployment !== 'string') {
    // The head seeds a fresh cursor and the deployment id detects a reindex;
    // without them the feed must fail visibly, never run with the guard off.
    throw new GraphError(
      `subgraph for chain ${chainId} answered without _meta.block.number/deployment`,
      chainId,
    );
  }
  return { block, deployment };
}

async function fetchTreasuryHeadPage(
  config: Config,
  chainId: number,
  signal?: AbortSignal,
): Promise<TreasuryFeedHead> {
  const data = await executeRaw(config, chainId, TREASURY_HEAD_QUERY, {}, graphErrorOf, signal);
  return parseTreasuryHeadMeta(chainId, data);
}

function buildTreasuryEventPage(
  rows: readonly TreasuryEventPayload[],
  cursors: TreasuryEventCursors,
): TreasuryEventPage {
  const verseIds: bigint[] = [];
  const seen = new Set<string>();
  for (const row of rows) {
    // A row with no verse id cannot enqueue anything; reconcile remains its backstop.
    if (row.verseId === null) continue;
    const verseId = BigInt(row.verseId);
    const key = verseId.toString();
    if (seen.has(key)) continue;
    seen.add(key);
    verseIds.push(verseId);
  }
  return { verseIds, cursors, events: rows.length };
}

function treasuryRowsOf(
  data: Record<string, unknown> | undefined,
  feed: TreasuryFeed,
): TreasuryEventPayload[] {
  const rows = data?.[TREASURY_FEED_ROOT[feed]];
  return Array.isArray(rows) ? (rows as TreasuryEventPayload[]) : [];
}

function advancedTreasuryCursor(rows: readonly TreasuryEventPayload[], seq: bigint): bigint {
  if (rows.length === 0) return seq;
  return BigInt(rows[rows.length - 1]!.seq);
}

async function fetchTreasuryCombinedFeed(
  config: Config,
  chainId: number,
  cursors: TreasuryEventCursors,
  first: number,
  signal?: AbortSignal,
): Promise<{ head: TreasuryFeedHead; page: TreasuryEventPage }> {
  const data = await executeRaw(
    config,
    chainId,
    TREASURY_FEED_QUERY,
    {
      depSeq: cursors.deployments.toString(),
      actSeq: cursors.activities.toString(),
      claimSeq: cursors.claims.toString(),
      first,
    },
    graphErrorOf,
    signal,
  );
  const head = parseTreasuryHeadMeta(chainId, data);
  const deployments = treasuryRowsOf(data, 'deployments');
  const activities = treasuryRowsOf(data, 'activities');
  const claims = treasuryRowsOf(data, 'claims');
  return {
    head,
    page: buildTreasuryEventPage([...deployments, ...activities, ...claims], {
      deployments: advancedTreasuryCursor(deployments, cursors.deployments),
      activities: advancedTreasuryCursor(activities, cursors.activities),
      claims: advancedTreasuryCursor(claims, cursors.claims),
    }),
  };
}

async function* walkChangedVerses<TPayload extends GraphVerseIdPayload, TRow>(
  config: Config,
  chainId: number,
  since: bigint,
  afterId: string,
  limit: number,
  queries: ChangedVersesQueries,
  decode: (payload: TPayload, chainId: number) => TRow,
  signal?: AbortSignal,
): AsyncGenerator<{ verses: TRow[]; headBlock: bigint }, void, unknown> {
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
      query = queries.start;
      variables = { since: since.toString(), first };
    } else if (mode === 'tie') {
      if (tieId === '') {
        query = queries.tieOpen;
        variables = { ts: tieTs.toString(), first };
      } else {
        query = queries.tie;
        variables = { ts: tieTs.toString(), afterId: tieId, first };
      }
    } else {
      query = queries.after;
      variables = { afterTs: afterTs.toString(), first };
    }
    const { verses, headBlock } = await execute<TPayload>(
      config,
      chainId,
      query,
      variables,
      signal,
    );

    if (verses.length === 0) {
      // An exhausted tie group is not the end of the walk: rows with a
      // later timestamp still follow. An empty open-tie page is different:
      // the activity page held that group back, so losing it would drop
      // rows; fail loudly instead.
      if (mode === 'tie') {
        if (tieId === '') {
          throw new GraphError(
            `subgraph for chain ${chainId} returned an empty tie-open page for a held timestamp group`,
            chainId,
          );
        }
        afterTs = tieTs;
        mode = 'after';
        continue;
      }
      return;
    }

    const last = verses[verses.length - 1]!;
    const lastTs = BigInt(last.lastActivityAt);
    if (mode === 'after' && lastTs <= afterTs) {
      throw new GraphError(
        `subgraph for chain ${chainId} returned an activity page that does not advance the timestamp cursor`,
        chainId,
      );
    }

    // The tie query is id-ordered, so its cursor is safe. A tie page is
    // yielded as-is: a short page drains the group, a full one advances by
    // the last id.
    if (mode === 'tie') {
      // `id_gt` is only a safe cursor when the whole page is id-ordered.
      // Validate every row, not just the last one: an endpoint that ignored
      // orderBy would otherwise let the next cursor skip a smaller id.
      let previousId = tieId;
      for (const payload of verses) {
        if (BigInt(payload.lastActivityAt) !== tieTs) {
          throw new GraphError(
            `subgraph for chain ${chainId} returned a tie page outside the cursor's timestamp group`,
            chainId,
          );
        }
        if (payload.id <= previousId) {
          throw new GraphError(
            `subgraph for chain ${chainId} returned a tie page that is not id-ordered`,
            chainId,
          );
        }
        previousId = payload.id;
      }
      yield { verses: verses.map((payload) => decode(payload, chainId)), headBlock };
      if (verses.length < first) {
        afterTs = tieTs;
        mode = 'after';
        continue;
      }
      tieId = last.id;
      continue;
    }

    if (verses.length < first) {
      yield { verses: verses.map((payload) => decode(payload, chainId)), headBlock };
      return;
    }

    // A full activity-ordered page can end inside a timestamp group, and
    // graph-node does not guarantee an order between equal timestamps.
    // Hold the last group back and re-read it from the beginning in id
    // order, so no row can be hidden behind an id cursor that the page's
    // arbitrary tie order did not reach.
    const before = verses.filter((payload) => BigInt(payload.lastActivityAt) < lastTs);
    if (before.length > 0) {
      yield { verses: before.map((payload) => decode(payload, chainId)), headBlock };
    }
    tieTs = lastTs;
    tieId = '';
    mode = 'tie';
  }
}

export function createGraphReader(config: Config): GraphReader & TreasuryEventReader {
  return {
    fetchChangedVerses(chainId, since, afterId, limit = GRAPH_PAGE_MAX, signal) {
      return walkChangedVerses(
        config,
        chainId,
        since,
        afterId,
        limit,
        CHANGED_VERSES_QUERIES,
        decodeVerse,
        signal,
      );
    },

    fetchVerseIds(chainId, since, afterId, limit = GRAPH_PAGE_MAX, signal) {
      return walkChangedVerses(
        config,
        chainId,
        since,
        afterId,
        limit,
        CHANGED_VERSE_IDS_QUERIES,
        decodeVerseId,
        signal,
      );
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
        fetchTreasuryFeedRootPage(
          config,
          chainId,
          'deployments',
          cursors.deployments,
          first,
          signal,
        ),
        fetchTreasuryFeedRootPage(config, chainId, 'activities', cursors.activities, first, signal),
        fetchTreasuryFeedRootPage(config, chainId, 'claims', cursors.claims, first, signal),
      ]);
      return buildTreasuryEventPage([...deployments.rows, ...activities.rows, ...claims.rows], {
        deployments: deployments.next,
        activities: activities.next,
        claims: claims.next,
      });
    },

    async fetchTreasuryFeed(chainId, cursors, limit = GRAPH_PAGE_MAX, signal) {
      return fetchTreasuryCombinedFeed(
        config,
        chainId,
        cursors,
        Math.min(limit, GRAPH_PAGE_MAX),
        signal,
      );
    },
  };
}
