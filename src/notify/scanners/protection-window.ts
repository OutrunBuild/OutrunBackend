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

export const PROTECTION_WINDOW_SECONDS = 24 * 3600;
export const PROTECTION_REMINDER_T18H_SECONDS = 18 * 3600;
const RECENT_UNLOCK_BUFFER_SECONDS = 3600;

const LAUNCHER_ABI = parseAbi([
  'function userGenesisData(uint256 verseId, address account) view returns (uint256 genesisFund, bool isRefunded, bool isRedeemed)',
]);

const RECENT_UNLOCKED_VERSES_QUERY = `
  query RecentUnlockedVerses($chainId: Int!, $sinceTs: BigInt!, $first: Int!) {
    verseStageChanges(
      where: { chainId: $chainId, stage: "unlocked", blockTimestamp_gte: $sinceTs }
      orderBy: blockTimestamp
      orderDirection: desc
      first: $first
    ) {
      verseId
      blockTimestamp
    }
  }
`;

const STAGE_UNLOCK_QUERY = `
  query UnlockedStageChange($chainId: Int!, $verseId: BigInt!) {
    verseStageChanges(
      where: { chainId: $chainId, verseId: $verseId, stage: "unlocked" }
      orderBy: blockTimestamp
      orderDirection: desc
      first: 1
    ) {
      blockTimestamp
    }
    verses(where: { chainId: $chainId, verseId: $verseId }, first: 1) {
      symbol
      name
    }
  }
`;

const GENESIS_PARTICIPANTS_QUERY = `
  query GenesisParticipants($chainId: Int!, $verseId: BigInt!, $afterId: ID!, $first: Int!) {
    genesisParticipations(
      where: { chainId: $chainId, verseId: $verseId, id_gt: $afterId }
      orderBy: id
      orderDirection: asc
      first: $first
    ) {
      id
      depositer
    }
  }
`;

export interface UnlockedVerseCandidate {
  chainId: number;
  verseId: bigint;
}

export interface ProtectionGenesisStatus {
  address: NormalizedAddress;
  hasUnredeemedNormalPrincipal: boolean;
}

export interface ProtectionWindowPorts {
  listUnlockedVerses(
    chainId: number,
    sinceSeconds: number,
    signal?: AbortSignal,
  ): Promise<UnlockedVerseCandidate[]>;
  fetchUnlockedMeta(
    chainId: number,
    verseId: bigint,
    signal?: AbortSignal,
  ): Promise<{ unlockedAtSeconds: number; symbol: string } | null>;
  fetchStandardGenesisDepositors(
    chainId: number,
    verseId: bigint,
    signal?: AbortSignal,
  ): Promise<NormalizedAddress[]>;
  verifyUnredeemedPrincipals(
    chainId: number,
    verseId: bigint,
    addresses: readonly NormalizedAddress[],
    signal?: AbortSignal,
  ): Promise<ProtectionGenesisStatus[]>;
}

export interface ProtectionScanResult {
  versesChecked: number;
  enqueued: number;
}

function formatProtectionMessage(params: {
  tier: 't0' | 't18h';
  symbol: string;
  chainName: string;
  verseId: bigint;
  chainId: number;
  hoursLeft: number;
  webOrigin: string;
}): string {
  const url = `${params.webOrigin}/memeverse/${params.verseId.toString()}?tab=claim&chain=${params.chainId}`;
  const safeSymbol = sanitizeVerseSymbol(params.symbol, params.verseId);
  const headline =
    params.tier === 't0'
      ? `[URGENT] ${safeSymbol} 24h Liquidity Protection Window is now open`
      : `[FINAL REMINDER] ${safeSymbol} Liquidity Protection Window closes in ~${params.hoursLeft}h`;
  return [
    headline,
    `Chain: ${params.chainName} (${params.chainId})`,
    'Completing a full exit before the window closes restores your standard Genesis uAsset principal pro rata. After the window ends, public trading resumes and remaining holdings carry market risk.',
    '',
    `Open Claim Center: ${url}`,
  ].join('\n');
}

export function createProtectionWindowPorts(options: {
  graphConfig: Pick<Config, 'subgraphUrls' | 'graphRequestTimeoutMs'>;
  clientsByChain: Readonly<Record<number, PublicClient>>;
  launchersByChain: Readonly<Record<number, Address>>;
}): ProtectionWindowPorts {
  return {
    async listUnlockedVerses(chainId, sinceSeconds, signal) {
      const out = new Map<string, UnlockedVerseCandidate>();
      const sinceTs = Math.max(0, sinceSeconds - RECENT_UNLOCK_BUFFER_SECONDS);
      const data = await executeRaw(
        options.graphConfig,
        chainId,
        RECENT_UNLOCKED_VERSES_QUERY,
        { chainId, sinceTs: String(sinceTs), first: GRAPH_PAGE_MAX },
        undefined,
        signal,
      );
      const rows = (data?.verseStageChanges ?? []) as Array<{ verseId?: string }>;
      for (const row of rows) {
        if (typeof row.verseId !== 'string' || !/^[0-9]+$/.test(row.verseId)) continue;
        const verseId = BigInt(row.verseId);
        out.set(`${chainId}:${verseId.toString()}`, { chainId, verseId });
      }
      return [...out.values()];
    },

    async fetchUnlockedMeta(chainId, verseId, signal) {
      const data = await executeRaw(
        options.graphConfig,
        chainId,
        STAGE_UNLOCK_QUERY,
        { chainId, verseId: verseId.toString() },
        undefined,
        signal,
      );
      const changes = (data?.verseStageChanges ?? []) as Array<{ blockTimestamp?: string }>;
      const tsRaw = changes[0]?.blockTimestamp;
      if (typeof tsRaw !== 'string' || !/^[0-9]+$/.test(tsRaw)) return null;
      const unlockedAtSeconds = Number(tsRaw);
      if (!Number.isSafeInteger(unlockedAtSeconds) || unlockedAtSeconds <= 0) return null;
      const verses = (data?.verses ?? []) as Array<{ symbol?: string }>;
      const symbol = verses[0]?.symbol?.trim() || `Verse #${verseId.toString()}`;
      return { unlockedAtSeconds, symbol };
    },

    async fetchStandardGenesisDepositors(chainId, verseId, signal) {
      const unique = new Set<NormalizedAddress>();
      let afterId = '';
      for (;;) {
        const data = await executeRaw(
          options.graphConfig,
          chainId,
          GENESIS_PARTICIPANTS_QUERY,
          {
            chainId,
            verseId: verseId.toString(),
            afterId,
            first: GRAPH_PAGE_MAX,
          },
          undefined,
          signal,
        );
        const rows = (data?.genesisParticipations ?? []) as Array<{
          id?: string;
          depositer?: string;
        }>;
        for (const row of rows) {
          const addr = normalizeEvmAddress(row.depositer);
          if (addr !== null) unique.add(addr);
        }
        if (rows.length < GRAPH_PAGE_MAX) break;
        const lastId = rows[rows.length - 1]?.id;
        if (typeof lastId !== 'string' || lastId.length === 0) break;
        afterId = lastId;
      }
      return [...unique];
    },

    async verifyUnredeemedPrincipals(chainId, verseId, addresses) {
      if (addresses.length === 0) return [];
      const client = options.clientsByChain[chainId];
      const launcher = options.launchersByChain[chainId];
      if (client === undefined || launcher === undefined) return [];
      const out: ProtectionGenesisStatus[] = [];
      for (const batch of chunked(addresses, 50)) {
        const results = await client.multicall({
          allowFailure: true,
          contracts: batch.map((account) => ({
            address: launcher,
            abi: LAUNCHER_ABI,
            functionName: 'userGenesisData',
            args: [verseId, account],
          })),
        });
        for (let i = 0; i < batch.length; i += 1) {
          const res = results[i];
          const account = batch[i]!;
          if (res?.status !== 'success') continue;
          const [genesisFund, , isRedeemed] = res.result as readonly [bigint, boolean, boolean];
          out.push({
            address: account,
            hasUnredeemedNormalPrincipal: genesisFund > 0n && !isRedeemed,
          });
        }
      }
      return out;
    },
  };
}

/**
 * P0 Scanner: 24h Liquidity Protection Window.
 * Uses reverse intersection: Verse Genesis participants -> intersect tg_subscriptions ->
 * verify live on-chain `userGenesisData(verseId, account)` -> enqueue t0 and t18h alerts.
 */
export async function scanProtectionWindows(deps: {
  pool: Pool;
  chains: readonly number[];
  ports: ProtectionWindowPorts;
  chainNames: Readonly<Record<number, string>>;
  publicWebOrigin: string;
  nowMs?: (() => number) | undefined;
  logger?: Logger | undefined;
  signal?: AbortSignal | undefined;
}): Promise<ProtectionScanResult> {
  const nowSeconds = Math.floor((deps.nowMs ?? (() => Date.now()))() / 1000);
  const candidates: UnlockedVerseCandidate[] = [];
  for (const chainId of deps.chains) {
    if (deps.signal?.aborted) break;
    try {
      candidates.push(
        ...(await deps.ports.listUnlockedVerses(
          chainId,
          nowSeconds - PROTECTION_WINDOW_SECONDS,
          deps.signal,
        )),
      );
    } catch (error) {
      if (deps.signal?.aborted) throw error;
      deps.logger?.warn(
        { chainId, error: errorMessageOf(error) },
        'protection-window scan failed to list unlocked verses',
      );
    }
  }
  let enqueued = 0;

  for (const candidate of candidates) {
    if (deps.signal?.aborted) break;
    try {
      const meta = await deps.ports.fetchUnlockedMeta(
        candidate.chainId,
        candidate.verseId,
        deps.signal,
      );
      if (meta === null) continue;
      const windowEnd = meta.unlockedAtSeconds + PROTECTION_WINDOW_SECONDS;
      if (nowSeconds >= windowEnd) continue;

      const elapsed = nowSeconds - meta.unlockedAtSeconds;
      const tiers: Array<'t0' | 't18h'> = ['t0'];
      if (elapsed >= PROTECTION_REMINDER_T18H_SECONDS) {
        tiers.push('t18h');
      }

      const depositors = await deps.ports.fetchStandardGenesisDepositors(
        candidate.chainId,
        candidate.verseId,
        deps.signal,
      );
      if (depositors.length === 0) continue;

      const subscribed = await intersectSubscribedAddresses(deps.pool, depositors);
      if (subscribed.length === 0) continue;

      const chatByAddr = new Map(subscribed.map((row) => [row.address, row.chatId]));
      const verified = await deps.ports.verifyUnredeemedPrincipals(
        candidate.chainId,
        candidate.verseId,
        subscribed.map((row) => row.address),
        deps.signal,
      );

      const hoursLeft = Math.max(1, Math.ceil((windowEnd - nowSeconds) / 3600));
      const chainName = deps.chainNames[candidate.chainId] ?? `Chain ${candidate.chainId}`;
      const addressesByChat = new Map<string, NormalizedAddress[]>();
      for (const status of verified) {
        if (!status.hasUnredeemedNormalPrincipal) continue;
        const chatId = chatByAddr.get(status.address);
        if (chatId === undefined) continue;
        const existing = addressesByChat.get(chatId);
        if (existing === undefined) addressesByChat.set(chatId, [status.address]);
        else existing.push(status.address);
      }
      const toEnqueue: Array<{
        dedupeKey: string;
        priority: 0;
        chatId: string;
        addresses: NormalizedAddress[];
        messageText: string;
      }> = [];

      for (const [chatId, addresses] of addressesByChat) {
        for (const tier of tiers) {
          toEnqueue.push({
            dedupeKey: `unlock:${candidate.chainId}:${candidate.verseId.toString()}:${chatId}:${tier}`,
            priority: 0,
            chatId,
            addresses,
            messageText: formatProtectionMessage({
              tier,
              symbol: meta.symbol,
              chainName,
              verseId: candidate.verseId,
              chainId: candidate.chainId,
              hoursLeft,
              webOrigin: deps.publicWebOrigin,
            }),
          });
        }
      }

      if (toEnqueue.length > 0) {
        enqueued += await enqueueDeliveries(deps.pool, toEnqueue);
      }
    } catch (error) {
      if (deps.signal?.aborted) throw error;
      deps.logger?.warn(
        {
          chainId: candidate.chainId,
          verseId: candidate.verseId.toString(),
          error: errorMessageOf(error),
        },
        'protection-window scan failed for verse',
      );
    }
  }

  return { versesChecked: candidates.length, enqueued };
}
