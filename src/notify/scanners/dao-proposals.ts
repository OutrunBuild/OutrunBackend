import type { Pool } from 'pg';
import type { Logger } from 'pino';
import { type Address, parseAbi, type PublicClient } from 'viem';

import type { Config } from '../../config.ts';
import { executeRaw, GRAPH_PAGE_MAX } from '../../ingest/graph.ts';
import { errorMessageOf } from '../../redact.ts';
import { normalizeEvmAddress, type NormalizedAddress } from '../auth.ts';
import { sanitizeProposalTitle, sanitizeVerseSymbol } from '../sanitize.ts';
import {
  countRecentDaoProposalNotifications,
  enqueueDeliveries,
  hasDaoProposalNotification,
  intersectSubscribedAddresses,
  readCursor,
  writeCursor,
} from '../store.ts';

export { sanitizeProposalTitle } from '../sanitize.ts';

const BPS_DENOMINATOR = 10_000n;
const DAY_MS = 24 * 3_600_000;
const INITIAL_LOOKBACK_SECONDS = 3600;

const VAULT_SUPPLY_ABI = parseAbi(['function totalSupply() view returns (uint256)']);

const NEW_PROPOSALS_QUERY = `
  query NewProposals($chainId: Int!, $sinceTs: BigInt!, $first: Int!) {
    governanceProposals(
      where: { chainId: $chainId, status: "created", blockTimestamp_gte: $sinceTs }
      orderBy: blockTimestamp
      orderDirection: asc
      first: $first
    ) {
      id
      governor
      proposalId
      description
      voteEnd
      blockTimestamp
    }
  }
`;

const GOVERNOR_META_QUERY = `
  query GovernorMeta($chainId: Int!, $governor: Bytes!) {
    governorDeployments(where: { chainId: $chainId, governor: $governor }, first: 1) {
      verseId
    }
    verses(where: { chainId: $chainId, governor: $governor }, first: 1) {
      verseId
      symbol
      yieldVault
    }
  }
`;

const VAULT_HOLDERS_QUERY = `
  query VaultHolders($chainId: Int!, $vault: Bytes!, $afterId: ID!, $first: Int!) {
    vaultDelegations(
      where: { chainId: $chainId, vault: $vault, shares_gt: "0", id_gt: $afterId }
      orderBy: id
      orderDirection: asc
      first: $first
    ) {
      id
      delegator
      shares
    }
  }
`;

const VAULT_DELEGATES_QUERY = `
  query VaultDelegates($chainId: Int!, $vault: Bytes!, $afterId: ID!, $first: Int!) {
    vaultDelegateWeights(
      where: { chainId: $chainId, vault: $vault, shares_gt: "0", id_gt: $afterId }
      orderBy: id
      orderDirection: asc
      first: $first
    ) {
      id
      delegatee
      shares
    }
  }
`;

export interface ProposalCandidate {
  id: string;
  chainId: number;
  governor: NormalizedAddress;
  proposalId: bigint;
  description: string;
  voteEnd: number;
  blockTimestamp: number;
}

export interface DaoGovernanceContext {
  verseId: bigint;
  symbol: string;
  yieldVault: NormalizedAddress;
}

export interface DaoMemberWeight {
  address: NormalizedAddress;
  shares: bigint;
}

export interface DaoProposalsPorts {
  fetchNewProposals(
    chainId: number,
    sinceTs: number,
    signal?: AbortSignal,
  ): Promise<ProposalCandidate[]>;
  fetchDaoContext(
    chainId: number,
    governor: NormalizedAddress,
    signal?: AbortSignal,
  ): Promise<DaoGovernanceContext | null>;
  fetchVaultMembers(
    chainId: number,
    vault: NormalizedAddress,
    signal?: AbortSignal,
  ): Promise<DaoMemberWeight[]>;
  readVaultTotalSupply(
    chainId: number,
    vault: NormalizedAddress,
    signal?: AbortSignal,
  ): Promise<bigint>;
}

export interface DaoProposalsScanResult {
  proposalsChecked: number;
  enqueued: number;
}

/**
 * Strip URLs, markdown syntax, HTML-like tags, and control characters from on-chain
 * user-submitted proposal descriptions so phishing links can never ride bot alerts.
 */
// Re-exported above for existing callers/tests; implementation lives in ../sanitize.ts.

export function filterByDustFloor(
  members: readonly DaoMemberWeight[],
  totalSupply: bigint,
  dustBps: number,
): NormalizedAddress[] {
  if (members.length === 0) return [];
  if (dustBps <= 0 || totalSupply <= 0n) {
    const out = new Set<NormalizedAddress>();
    for (const member of members) {
      if (member.shares > 0n) out.add(member.address);
    }
    return [...out];
  }
  // Minimum share floor: ceil(totalSupply * dustBps / 10000), at least 1 wei.
  const bps = BigInt(dustBps);
  const numerator = totalSupply * bps;
  const minShares = (numerator + BPS_DENOMINATOR - 1n) / BPS_DENOMINATOR;
  const threshold = minShares > 0n ? minShares : 1n;
  const out = new Set<NormalizedAddress>();
  for (const member of members) {
    if (member.shares >= threshold) out.add(member.address);
  }
  return [...out];
}

function formatProposalMessage(params: {
  symbol: string;
  chainName: string;
  chainId: number;
  verseId: bigint;
  proposalId: bigint;
  title: string;
  voteEndSeconds: number;
  webOrigin: string;
  cappedSummary: boolean;
}): string {
  const url = `${params.webOrigin}/memeverse/${params.verseId.toString()}?tab=dao&chain=${params.chainId}`;
  const safeSymbol = sanitizeVerseSymbol(params.symbol, params.verseId);
  if (params.cappedSummary) {
    return [
      `[DAO] Additional new proposals opened in ${safeSymbol} DAO`,
      `Chain: ${params.chainName} (${params.chainId})`,
      'Daily notification cap reached for this DAO; review all active proposals on the official site.',
      '',
      `Open DAO tab: ${url}`,
    ].join('\n');
  }
  const endIso = new Date(params.voteEndSeconds * 1000)
    .toISOString()
    .slice(0, 16)
    .replace('T', ' ');
  return [
    `[DAO] New proposal in ${safeSymbol} DAO`,
    `Chain: ${params.chainName} (${params.chainId})`,
    `Summary (user-submitted on-chain text): ${params.title}`,
    `Voting ends: ${endIso} UTC (no timelock — passed proposals can execute immediately)`,
    '',
    `Review & verify on official site: ${url}`,
  ].join('\n');
}

export function createDaoProposalsPorts(options: {
  graphConfig: Pick<Config, 'subgraphUrls' | 'graphRequestTimeoutMs'>;
  clientsByChain: Readonly<Record<number, PublicClient>>;
}): DaoProposalsPorts {
  return {
    async fetchNewProposals(chainId, sinceTs, signal) {
      const data = await executeRaw(
        options.graphConfig,
        chainId,
        NEW_PROPOSALS_QUERY,
        { chainId, sinceTs: String(Math.max(0, sinceTs)), first: GRAPH_PAGE_MAX },
        undefined,
        signal,
      );
      const rows = (data?.governanceProposals ?? []) as Array<{
        id?: string;
        governor?: string;
        proposalId?: string;
        description?: string;
        voteEnd?: string;
        blockTimestamp?: string;
      }>;
      const out: ProposalCandidate[] = [];
      for (const row of rows) {
        const governor = normalizeEvmAddress(row.governor);
        if (
          governor === null ||
          typeof row.id !== 'string' ||
          typeof row.proposalId !== 'string' ||
          !/^[0-9]+$/.test(row.proposalId)
        ) {
          continue;
        }
        const voteEnd = Number(row.voteEnd ?? '0');
        const blockTimestamp = Number(row.blockTimestamp ?? '0');
        if (!Number.isSafeInteger(voteEnd) || !Number.isSafeInteger(blockTimestamp)) continue;
        out.push({
          id: row.id,
          chainId,
          governor,
          proposalId: BigInt(row.proposalId),
          description: typeof row.description === 'string' ? row.description : '',
          voteEnd,
          blockTimestamp,
        });
      }
      return out;
    },

    async fetchDaoContext(chainId, governor, signal) {
      const data = await executeRaw(
        options.graphConfig,
        chainId,
        GOVERNOR_META_QUERY,
        { chainId, governor },
        undefined,
        signal,
      );
      const verses = (data?.verses ?? []) as Array<{
        verseId?: string;
        symbol?: string;
        yieldVault?: string;
      }>;
      const verse = verses[0];
      const yieldVault = normalizeEvmAddress(verse?.yieldVault);
      const deployments = (data?.governorDeployments ?? []) as Array<{ verseId?: string }>;
      const rawVerseId = verse?.verseId ?? deployments[0]?.verseId;
      if (yieldVault === null || typeof rawVerseId !== 'string' || !/^[0-9]+$/.test(rawVerseId)) {
        return null;
      }
      const verseId = BigInt(rawVerseId);
      const symbol = verse?.symbol?.trim() || `Verse #${verseId.toString()}`;
      return { verseId, symbol, yieldVault };
    },

    async fetchVaultMembers(chainId, vault, signal) {
      const maxByAddress = new Map<NormalizedAddress, bigint>();
      const record = (rawAddr: string | undefined, rawShares: string | undefined) => {
        const addr = normalizeEvmAddress(rawAddr);
        if (addr === null || typeof rawShares !== 'string' || !/^[0-9]+$/.test(rawShares)) return;
        const shares = BigInt(rawShares);
        const prev = maxByAddress.get(addr) ?? 0n;
        if (shares > prev) maxByAddress.set(addr, shares);
      };

      let afterId = '';
      for (;;) {
        const data = await executeRaw(
          options.graphConfig,
          chainId,
          VAULT_HOLDERS_QUERY,
          { chainId, vault, afterId, first: GRAPH_PAGE_MAX },
          undefined,
          signal,
        );
        const rows = (data?.vaultDelegations ?? []) as Array<{
          id?: string;
          delegator?: string;
          shares?: string;
        }>;
        for (const row of rows) record(row.delegator, row.shares);
        if (rows.length < GRAPH_PAGE_MAX) break;
        const lastId = rows[rows.length - 1]?.id;
        if (typeof lastId !== 'string' || lastId.length === 0) break;
        afterId = lastId;
      }

      afterId = '';
      for (;;) {
        const data = await executeRaw(
          options.graphConfig,
          chainId,
          VAULT_DELEGATES_QUERY,
          { chainId, vault, afterId, first: GRAPH_PAGE_MAX },
          undefined,
          signal,
        );
        const rows = (data?.vaultDelegateWeights ?? []) as Array<{
          id?: string;
          delegatee?: string;
          shares?: string;
        }>;
        for (const row of rows) record(row.delegatee, row.shares);
        if (rows.length < GRAPH_PAGE_MAX) break;
        const lastId = rows[rows.length - 1]?.id;
        if (typeof lastId !== 'string' || lastId.length === 0) break;
        afterId = lastId;
      }

      return [...maxByAddress.entries()].map(([address, shares]) => ({ address, shares }));
    },

    async readVaultTotalSupply(chainId, vault) {
      const client = options.clientsByChain[chainId];
      if (client === undefined) return 0n;
      const result = await client.readContract({
        address: vault as Address,
        abi: VAULT_SUPPLY_ABI,
        functionName: 'totalSupply',
      });
      return result as bigint;
    },
  };
}

type ProposalCursor =
  | { kind: 'first'; ts: number }
  | { kind: 'seen'; ts: number; seenIds: ReadonlySet<string> };

function parseProposalCursor(raw: string | null, nowSeconds: number): ProposalCursor {
  if (raw !== null) {
    try {
      const parsed = JSON.parse(raw) as {
        ts?: unknown;
        seenIds?: unknown;
      } | null;
      if (
        parsed !== null &&
        typeof parsed === 'object' &&
        typeof parsed.ts === 'number' &&
        Number.isSafeInteger(parsed.ts) &&
        parsed.ts >= 0 &&
        Array.isArray(parsed.seenIds)
      ) {
        const ids = new Set<string>();
        for (const v of parsed.seenIds) if (typeof v === 'string' && v.length > 0) ids.add(v);
        return { kind: 'seen', ts: parsed.ts, seenIds: ids };
      }
    } catch {
      // Malformed cursor falls back to the initial lookback window.
    }
  }
  // First boot starts from now - 1h so historical test proposals are not re-blasted.
  return { kind: 'first', ts: Math.max(0, nowSeconds - INITIAL_LOOKBACK_SECONDS) };
}

function isProposalAfterCursor(proposal: ProposalCandidate, cursor: ProposalCursor): boolean {
  if (cursor.kind === 'first') return proposal.blockTimestamp >= cursor.ts;
  return (
    proposal.blockTimestamp > cursor.ts ||
    (proposal.blockTimestamp === cursor.ts && !cursor.seenIds.has(proposal.id))
  );
}

function compareProposals(a: ProposalCandidate, b: ProposalCandidate): number {
  if (a.blockTimestamp !== b.blockTimestamp) return a.blockTimestamp - b.blockTimestamp;
  if (a.id === b.id) return 0;
  return a.id < b.id ? -1 : 1;
}

/**
 * P2 Scanner: New DAO Proposals (per-DAO, never global broadcast).
 * Pulls vault holders & delegates for the specific DAO, filters dust via live RPC
 * `vault.totalSupply()`, enforces per-DAO 24h cap, intersects with tg_subscriptions,
 * and sanitizes the user-submitted description against phishing links.
 * Cursor is a `(blockTimestamp, id)` keyset advanced only after a proposal is
 * fully handled, so transient failures retry and boundary proposals never repeat.
 */
export async function scanDaoProposals(deps: {
  pool: Pool;
  chains: readonly number[];
  chainNames: Readonly<Record<number, string>>;
  ports: DaoProposalsPorts;
  publicWebOrigin: string;
  dustBps: number;
  dailyCapPerDao: number;
  nowMs?: (() => number) | undefined;
  logger?: Logger | undefined;
  signal?: AbortSignal | undefined;
}): Promise<DaoProposalsScanResult> {
  const nowMs = (deps.nowMs ?? (() => Date.now()))();
  const nowSeconds = Math.floor(nowMs / 1000);
  let proposalsChecked = 0;
  let enqueued = 0;

  for (const chainId of deps.chains) {
    if (deps.signal?.aborted) break;
    const cursorKey = `scan:proposals:${chainId}`;
    const rawCursor = await readCursor(deps.pool, cursorKey);
    const cursor = parseProposalCursor(rawCursor, nowSeconds);

    let proposals: ProposalCandidate[];
    try {
      proposals = await deps.ports.fetchNewProposals(chainId, cursor.ts, deps.signal);
    } catch (error) {
      if (deps.signal?.aborted) throw error;
      deps.logger?.warn(
        { chainId, error: errorMessageOf(error) },
        'dao-proposals scan failed to fetch proposals',
      );
      continue;
    }

    const processProposal = async (proposal: ProposalCandidate): Promise<number> => {
      if (
        await hasDaoProposalNotification(deps.pool, chainId, proposal.governor, proposal.proposalId)
      ) {
        return 0;
      }
      const ctx = await deps.ports.fetchDaoContext(chainId, proposal.governor, deps.signal);
      if (ctx === null) return 0;

      const members = await deps.ports.fetchVaultMembers(chainId, ctx.yieldVault, deps.signal);
      if (members.length === 0) return 0;

      const totalSupply = await deps.ports.readVaultTotalSupply(
        chainId,
        ctx.yieldVault,
        deps.signal,
      );
      const qualified = filterByDustFloor(members, totalSupply, deps.dustBps);
      if (qualified.length === 0) return 0;

      const subscribed = await intersectSubscribedAddresses(deps.pool, qualified);
      if (subscribed.length === 0) return 0;

      const recentCount = await countRecentDaoProposalNotifications(
        deps.pool,
        chainId,
        proposal.governor,
        nowMs - DAY_MS,
      );
      const cappedSummary = recentCount >= deps.dailyCapPerDao;
      const dayBucket = Math.floor(nowMs / DAY_MS);
      const title = sanitizeProposalTitle(proposal.description);
      const chainName = deps.chainNames[chainId] ?? `Chain ${chainId}`;
      const addressesByChat = new Map<string, NormalizedAddress[]>();
      for (const sub of subscribed) {
        const existing = addressesByChat.get(sub.chatId);
        if (existing === undefined) addressesByChat.set(sub.chatId, [sub.address]);
        else existing.push(sub.address);
      }

      const items = [...addressesByChat.entries()].map(([chatId, addresses]) => ({
        dedupeKey: cappedSummary
          ? `proposal-cap:${chainId}:${proposal.governor}:${dayBucket}:${chatId}`
          : `proposal:${chainId}:${proposal.governor}:${proposal.proposalId.toString()}:${chatId}`,
        priority: 2 as const,
        chatId,
        addresses,
        messageText: formatProposalMessage({
          symbol: ctx.symbol,
          chainName,
          chainId,
          verseId: ctx.verseId,
          proposalId: proposal.proposalId,
          title,
          voteEndSeconds: proposal.voteEnd,
          webOrigin: deps.publicWebOrigin,
          cappedSummary,
        }),
      }));

      return enqueueDeliveries(deps.pool, items, nowMs);
    };

    const ordered = [...proposals].sort(compareProposals);
    const completed: ProposalCandidate[] = [];

    for (const proposal of ordered) {
      if (deps.signal?.aborted) break;
      if (!isProposalAfterCursor(proposal, cursor)) continue;
      proposalsChecked += 1;
      // Skip proposals whose voting already ended.
      if (proposal.voteEnd > 0 && proposal.voteEnd <= nowSeconds) {
        completed.push(proposal);
        continue;
      }

      try {
        enqueued += await processProposal(proposal);
        completed.push(proposal);
      } catch (error) {
        if (deps.signal?.aborted) throw error;
        deps.logger?.warn(
          {
            chainId,
            governor: proposal.governor,
            proposalId: proposal.proposalId.toString(),
            error: errorMessageOf(error),
          },
          'dao-proposals scan failed for proposal; stopping here for retry',
        );
        break;
      }
    }

    const last = completed[completed.length - 1];
    if (last !== undefined) {
      // Same-second proposals indexed later stay eligible: track every id handled at the
      // cursor timestamp instead of a single boundary id.
      const seen = new Set<string>(
        cursor.kind === 'seen' && cursor.ts === last.blockTimestamp ? cursor.seenIds : [],
      );
      for (const p of completed) if (p.blockTimestamp === last.blockTimestamp) seen.add(p.id);
      await writeCursor(
        deps.pool,
        cursorKey,
        JSON.stringify({ ts: last.blockTimestamp, seenIds: [...seen] }),
        nowMs,
      );
    }
  }

  return { proposalsChecked, enqueued };
}
