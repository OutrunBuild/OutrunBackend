import type { Pool } from 'pg';
import type { Logger } from 'pino';
import { type Address, parseAbi, type PublicClient } from 'viem';

import { chunked } from '../../chunk.ts';
import type { Config } from '../../config.ts';
import { executeRaw, GRAPH_PAGE_MAX } from '../../ingest/graph.ts';
import { errorMessageOf } from '../../redact.ts';
import { normalizeEvmAddress, type NormalizedAddress } from '../auth.ts';
import { sanitizeVerseSymbol } from '../sanitize.ts';
import { enqueueDeliveries, intersectSubscribedAddresses } from '../store.ts';

export const REWARD_EXPIRY_7D_SECONDS = 7 * 86_400;
export const REWARD_EXPIRY_24H_SECONDS = 24 * 3600;
const CYCLE_BOUNDARY_BUFFER_SECONDS = 86_400;

const INCENTIVIZER_ABI = parseAbi([
  'function getClaimableReward(address user) view returns (address[] tokens, uint256[] rewards)',
]);

const ACTIVE_CYCLES_QUERY = `
  query ActiveClaimCycles($chainId: Int!, $maxEndTime: BigInt!, $afterId: ID!, $first: Int!) {
    governanceCycles(
      where: {
        chainId: $chainId
        status: "started"
        cycleId_gt: "1"
        endTime_lte: $maxEndTime
        id_gt: $afterId
      }
      orderBy: id
      orderDirection: asc
      first: $first
    ) {
      id
      incentivizer
      cycleId
      startTime
      endTime
    }
  }
`;

const CYCLE_CONTEXT_QUERY = `
  query CycleContext($chainId: Int!, $incentivizer: Bytes!, $prevCycleId: BigInt!) {
    governorDeployments(
      where: { chainId: $chainId, incentivizer: $incentivizer }
      first: 1
    ) {
      verseId
      governor
    }
    governanceCycles(
      where: { chainId: $chainId, incentivizer: $incentivizer, cycleId: $prevCycleId }
      first: 1
    ) {
      startTime
      endTime
    }
  }
`;

const VERSE_SYMBOL_QUERY = `
  query VerseSymbol($chainId: Int!, $verseId: BigInt!) {
    verses(where: { chainId: $chainId, verseId: $verseId }, first: 1) {
      symbol
    }
  }
`;

const CANDIDATE_VOTERS_QUERY = `
  query CandidateVoters(
    $chainId: Int!
    $governor: Bytes!
    $fromTs: BigInt!
    $toTs: BigInt!
    $afterId: ID!
    $first: Int!
  ) {
    governanceVotes(
      where: {
        chainId: $chainId
        governor: $governor
        blockTimestamp_gte: $fromTs
        blockTimestamp_lte: $toTs
        id_gt: $afterId
      }
      orderBy: id
      orderDirection: asc
      first: $first
    ) {
      id
      voter
    }
  }
`;

export interface ActiveRewardCycle {
  chainId: number;
  incentivizer: NormalizedAddress;
  cycleId: bigint;
  startTime: number;
  endTime: number;
}

export interface RewardCycleContext {
  verseId: bigint;
  governor: NormalizedAddress;
  symbol: string;
  prevStartTime: number;
  prevEndTime: number;
}

export interface DaoRewardsPorts {
  fetchExpiringCycles(
    chainId: number,
    maxEndTimeSeconds: number,
    signal?: AbortSignal,
  ): Promise<ActiveRewardCycle[]>;
  fetchCycleContext(
    chainId: number,
    incentivizer: NormalizedAddress,
    prevCycleId: bigint,
    signal?: AbortSignal,
  ): Promise<RewardCycleContext | null>;
  fetchCandidateVoters(
    chainId: number,
    governor: NormalizedAddress,
    fromTs: number,
    toTs: number,
    signal?: AbortSignal,
  ): Promise<NormalizedAddress[]>;
  verifyClaimableRewards(
    chainId: number,
    incentivizer: NormalizedAddress,
    addresses: readonly NormalizedAddress[],
    signal?: AbortSignal,
  ): Promise<NormalizedAddress[]>;
}

export interface DaoRewardsScanResult {
  cyclesChecked: number;
  enqueued: number;
}

function formatRewardExpiryMessage(params: {
  tier: '7d' | '24h';
  symbol: string;
  chainName: string;
  chainId: number;
  verseId: bigint;
  prevCycleId: bigint;
  endTimeSeconds: number;
  webOrigin: string;
}): string {
  const url = `${params.webOrigin}/memeverse/${params.verseId.toString()}?tab=dao&chain=${params.chainId}`;
  const safeSymbol = sanitizeVerseSymbol(params.symbol, params.verseId);
  const headline =
    params.tier === '24h'
      ? `[URGENT] ${safeSymbol} DAO cycle #${params.prevCycleId.toString()} reward claim closes in <24h`
      : `[REMINDER] ${safeSymbol} DAO cycle #${params.prevCycleId.toString()} reward claim closes within 7 days`;
  const endIso = new Date(params.endTimeSeconds * 1000)
    .toISOString()
    .slice(0, 16)
    .replace('T', ' ');
  return [
    headline,
    `Chain: ${params.chainName} (${params.chainId})`,
    `Current cycle end: ${endIso} UTC`,
    'Unclaimed rewards roll into the DAO treasury once the next cycle is finalized and cannot be reissued.',
    '',
    `Claim on DAO tab: ${url}`,
  ].join('\n');
}

export function createDaoRewardsPorts(options: {
  graphConfig: Pick<Config, 'subgraphUrls' | 'graphRequestTimeoutMs'>;
  clientsByChain: Readonly<Record<number, PublicClient>>;
}): DaoRewardsPorts {
  return {
    async fetchExpiringCycles(chainId, maxEndTimeSeconds, signal) {
      const out: ActiveRewardCycle[] = [];
      let afterId = '';
      for (;;) {
        const data = await executeRaw(
          options.graphConfig,
          chainId,
          ACTIVE_CYCLES_QUERY,
          {
            chainId,
            maxEndTime: String(maxEndTimeSeconds),
            afterId,
            first: GRAPH_PAGE_MAX,
          },
          undefined,
          signal,
        );
        const rows = (data?.governanceCycles ?? []) as Array<{
          id?: string;
          incentivizer?: string;
          cycleId?: string;
          startTime?: string;
          endTime?: string;
        }>;
        for (const row of rows) {
          const incentivizer = normalizeEvmAddress(row.incentivizer);
          if (
            incentivizer === null ||
            typeof row.cycleId !== 'string' ||
            !/^[0-9]+$/.test(row.cycleId) ||
            typeof row.startTime !== 'string' ||
            typeof row.endTime !== 'string'
          ) {
            continue;
          }
          const startTime = Number(row.startTime);
          const endTime = Number(row.endTime);
          if (!Number.isSafeInteger(startTime) || !Number.isSafeInteger(endTime)) continue;
          out.push({
            chainId,
            incentivizer,
            cycleId: BigInt(row.cycleId),
            startTime,
            endTime,
          });
        }
        if (rows.length < GRAPH_PAGE_MAX) break;
        const lastId = rows[rows.length - 1]?.id;
        if (typeof lastId !== 'string' || lastId.length === 0) break;
        afterId = lastId;
      }
      return out;
    },

    async fetchCycleContext(chainId, incentivizer, prevCycleId, signal) {
      const data = await executeRaw(
        options.graphConfig,
        chainId,
        CYCLE_CONTEXT_QUERY,
        { chainId, incentivizer, prevCycleId: prevCycleId.toString() },
        undefined,
        signal,
      );
      const deployments = (data?.governorDeployments ?? []) as Array<{
        verseId?: string;
        governor?: string;
      }>;
      const deployment = deployments[0];
      const governor = normalizeEvmAddress(deployment?.governor);
      if (
        deployment === undefined ||
        governor === null ||
        typeof deployment.verseId !== 'string' ||
        !/^[0-9]+$/.test(deployment.verseId)
      ) {
        return null;
      }
      const verseId = BigInt(deployment.verseId);
      const prevCycles = (data?.governanceCycles ?? []) as Array<{
        startTime?: string;
        endTime?: string;
      }>;
      const prev = prevCycles[0];
      const prevStartTime = Number(prev?.startTime ?? '0');
      const prevEndTime = Number(prev?.endTime ?? '0');
      const verseData = await executeRaw(
        options.graphConfig,
        chainId,
        VERSE_SYMBOL_QUERY,
        { chainId, verseId: verseId.toString() },
        undefined,
        signal,
      );
      const verses = (verseData?.verses ?? []) as Array<{ symbol?: string }>;
      const symbol = verses[0]?.symbol?.trim() || `Verse #${verseId.toString()}`;
      return {
        verseId,
        governor,
        symbol,
        prevStartTime: Number.isSafeInteger(prevStartTime) ? prevStartTime : 0,
        prevEndTime: Number.isSafeInteger(prevEndTime) ? prevEndTime : 0,
      };
    },

    async fetchCandidateVoters(chainId, governor, fromTs, toTs, signal) {
      const unique = new Set<NormalizedAddress>();
      let afterId = '';
      for (;;) {
        const data = await executeRaw(
          options.graphConfig,
          chainId,
          CANDIDATE_VOTERS_QUERY,
          {
            chainId,
            governor,
            fromTs: String(Math.max(0, fromTs)),
            toTs: String(Math.max(0, toTs)),
            afterId,
            first: GRAPH_PAGE_MAX,
          },
          undefined,
          signal,
        );
        const rows = (data?.governanceVotes ?? []) as Array<{ id?: string; voter?: string }>;
        for (const row of rows) {
          const voter = normalizeEvmAddress(row.voter);
          if (voter !== null) unique.add(voter);
        }
        if (rows.length < GRAPH_PAGE_MAX) break;
        const lastId = rows[rows.length - 1]?.id;
        if (typeof lastId !== 'string' || lastId.length === 0) break;
        afterId = lastId;
      }
      return [...unique];
    },

    async verifyClaimableRewards(chainId, incentivizer, addresses) {
      if (addresses.length === 0) return [];
      const client = options.clientsByChain[chainId];
      if (client === undefined) return [];
      const eligible: NormalizedAddress[] = [];
      for (const batch of chunked(addresses, 50)) {
        const results = await client.multicall({
          allowFailure: true,
          contracts: batch.map((account) => ({
            address: incentivizer as Address,
            abi: INCENTIVIZER_ABI,
            functionName: 'getClaimableReward',
            args: [account],
          })),
        });
        for (let i = 0; i < batch.length; i += 1) {
          const res = results[i];
          if (res?.status !== 'success') continue;
          const [, rewards] = res.result as readonly [readonly Address[], readonly bigint[]];
          if (rewards.some((reward) => reward > 0n)) {
            eligible.push(batch[i]!);
          }
        }
      }
      return eligible;
    },
  };
}

/**
 * P1 Scanner: DAO Cycle Reward claim window nearing expiry.
 * Uses GovernanceVote timestamp window only as a candidate superset, intersects with
 * tg_subscriptions, then verifies exact live claimable rewards on-chain via Multicall3
 * `getClaimableReward(user)` so cycle-boundary vote splits never produce false alerts.
 */
export async function scanDaoRewardExpiries(deps: {
  pool: Pool;
  chains: readonly number[];
  chainNames: Readonly<Record<number, string>>;
  ports: DaoRewardsPorts;
  publicWebOrigin: string;
  nowMs?: (() => number) | undefined;
  logger?: Logger | undefined;
  signal?: AbortSignal | undefined;
}): Promise<DaoRewardsScanResult> {
  const nowSeconds = Math.floor((deps.nowMs ?? (() => Date.now()))() / 1000);
  const maxEndTime = nowSeconds + REWARD_EXPIRY_7D_SECONDS;
  let cyclesChecked = 0;
  let enqueued = 0;

  for (const chainId of deps.chains) {
    if (deps.signal?.aborted) break;
    let cycles: ActiveRewardCycle[];
    try {
      cycles = await deps.ports.fetchExpiringCycles(chainId, maxEndTime, deps.signal);
    } catch (error) {
      if (deps.signal?.aborted) throw error;
      deps.logger?.warn(
        { chainId, error: errorMessageOf(error) },
        'dao-rewards scan failed to fetch cycles',
      );
      continue;
    }

    for (const cycle of cycles) {
      if (deps.signal?.aborted) break;
      if (cycle.cycleId <= 1n) continue;
      cyclesChecked += 1;

      const remaining = cycle.endTime - nowSeconds;
      // Skip cycles whose endTime already passed while finalization is pending.
      if (remaining <= 0) continue;
      const tiers: Array<'7d' | '24h'> = [];
      if (remaining <= REWARD_EXPIRY_7D_SECONDS) tiers.push('7d');
      if (remaining <= REWARD_EXPIRY_24H_SECONDS) tiers.push('24h');
      if (tiers.length === 0) continue;

      try {
        const prevCycleId = cycle.cycleId - 1n;
        const ctx = await deps.ports.fetchCycleContext(
          chainId,
          cycle.incentivizer,
          prevCycleId,
          deps.signal,
        );
        if (ctx === null) continue;

        const fromTs = Math.max(0, ctx.prevStartTime - CYCLE_BOUNDARY_BUFFER_SECONDS);
        const toTs = Math.max(ctx.prevEndTime, cycle.startTime) + CYCLE_BOUNDARY_BUFFER_SECONDS;
        const candidates = await deps.ports.fetchCandidateVoters(
          chainId,
          ctx.governor,
          fromTs,
          toTs,
          deps.signal,
        );
        if (candidates.length === 0) continue;

        const subscribed = await intersectSubscribedAddresses(deps.pool, candidates);
        if (subscribed.length === 0) continue;

        const chatByAddr = new Map(subscribed.map((row) => [row.address, row.chatId]));
        const claimable = await deps.ports.verifyClaimableRewards(
          chainId,
          cycle.incentivizer,
          subscribed.map((row) => row.address),
          deps.signal,
        );
        if (claimable.length === 0) continue;

        const chainName = deps.chainNames[chainId] ?? `Chain ${chainId}`;
        const addressesByChat = new Map<string, NormalizedAddress[]>();
        for (const addr of claimable) {
          const chatId = chatByAddr.get(addr);
          if (chatId === undefined) continue;
          const existing = addressesByChat.get(chatId);
          if (existing === undefined) addressesByChat.set(chatId, [addr]);
          else existing.push(addr);
        }
        const items: Array<{
          dedupeKey: string;
          priority: 1;
          chatId: string;
          addresses: NormalizedAddress[];
          messageText: string;
        }> = [];
        for (const [chatId, addresses] of addressesByChat) {
          for (const tier of tiers) {
            items.push({
              dedupeKey: `cycle:${chainId}:${cycle.incentivizer}:${prevCycleId.toString()}:${chatId}:${tier}`,
              priority: 1,
              chatId,
              addresses,
              messageText: formatRewardExpiryMessage({
                tier,
                symbol: ctx.symbol,
                chainName,
                chainId,
                verseId: ctx.verseId,
                prevCycleId,
                endTimeSeconds: cycle.endTime,
                webOrigin: deps.publicWebOrigin,
              }),
            });
          }
        }
        if (items.length > 0) {
          enqueued += await enqueueDeliveries(deps.pool, items);
        }
      } catch (error) {
        if (deps.signal?.aborted) throw error;
        deps.logger?.warn(
          {
            chainId,
            incentivizer: cycle.incentivizer,
            cycleId: cycle.cycleId.toString(),
            error: errorMessageOf(error),
          },
          'dao-rewards scan failed for cycle',
        );
      }
    }
  }

  return { cyclesChecked, enqueued };
}
