// Ranking USD price reader for the Metrics API.
// Semantics match Dapp's getAssetUsdPrice / native-price: UUSD is par (1),
// UETH is read from the 11155111 native/USD Chainlink feed, and UBNB is
// structurally unpriced. The 8-decimal BigInt is formatted as a decimal string
// for both the SQL sort expression and the response display price, so no
// money value ever passes through Number.
//
// Requests are served stale-while-revalidate once a valid price exists; a
// transient RPC failure keeps the last valid round for a bounded retention
// window (default 5 min, capped by the feed freshness bound), and a failure
// with no valid price is negatively cached (default 10 s) so an outage cannot
// turn every page request into an RPC attempt.
import type { Logger } from 'pino';
import {
  createPublicClient,
  defineChain,
  fallback,
  http,
  parseAbi,
  type Address,
  type PublicClient,
} from 'viem';

import { logger as defaultLogger } from '../../logger.ts';
import { USD_SCALE } from '../../metrics/treasury-assets.ts';
import {
  isFreshFeedRound,
  MAX_PRICE_AGE_SEC,
  normalizeFeedAnswer,
} from '../../prices/usd-snapshot.ts';
import { errorMessageOf } from '../../redact.ts';
import { formatPrice8 } from './contract.ts';

const aggregatorAbi = parseAbi([
  'function latestRoundData() view returns (uint80 roundId, int256 answer, uint256 startedAt, uint256 updatedAt, uint80 answeredInRound)',
  'function decimals() view returns (uint8)',
]);

const MAX_FEED_DECIMALS = 18;

export type RankingPrices = {
  UUSD: string;
  UETH: string | null;
  UBNB: null;
};

export function emptyRankingPrices(): RankingPrices {
  return { UUSD: formatPrice8(USD_SCALE), UETH: null, UBNB: null };
}

export type FeedReadResult = {
  price8: bigint | null;
  updatedAt: bigint;
};

export type RankingPriceReader = {
  read(): Promise<RankingPrices>;
  /** Last snapshot without starting refresh I/O (tests/health). */
  current(): RankingPrices;
};

export type RankingPriceReaderDeps = {
  rpcUrls: readonly string[];
  nativeUsdFeed: Address | null;
  ttlMs: number;
  retentionMs: number;
  failureTtlMs: number;
  now?: () => number;
  readFeed?: () => Promise<FeedReadResult>;
  logger?: Logger;
};

type HeldPrice = {
  price8: bigint;
  fetchedAt: number;
  roundUpdatedAt: bigint;
};

export function createRankingPriceReader(deps: RankingPriceReaderDeps): RankingPriceReader {
  const log = deps.logger ?? defaultLogger;
  const now = deps.now ?? Date.now;
  let client: PublicClient | null = null;
  let feedDecimals: number | null = null;
  let held: HeldPrice | null = null;
  let lastFailureAt: number | null = null;
  let inflight: Promise<void> | null = null;

  function getClient(): PublicClient | null {
    if (client !== null) return client;
    if (deps.rpcUrls.length === 0) return null;
    const chain = defineChain({
      id: 11_155_111,
      name: 'ethereum-sepolia',
      nativeCurrency: { name: 'Ether', symbol: 'ETH', decimals: 18 },
      rpcUrls: { default: { http: [...deps.rpcUrls] } },
    });
    client = createPublicClient({
      chain,
      // One bounded attempt per endpoint and no fallback-level retries: the
      // ordered endpoints must cover the request budget without viem's default
      // retry loop, while still allowing normal public-RPC latency.
      transport: fallback(
        deps.rpcUrls.map((url) => http(url, { timeout: 2_500, retryCount: 0 })),
        { rank: false, retryCount: 0 },
      ),
    });
    return client;
  }

  async function readFeedFromRpc(): Promise<FeedReadResult> {
    const feed = deps.nativeUsdFeed;
    if (feed === null) return { price8: null, updatedAt: 0n };
    const rpc = getClient();
    if (rpc === null) return { price8: null, updatedAt: 0n };
    const decimalsPromise =
      feedDecimals !== null
        ? Promise.resolve(feedDecimals)
        : rpc
            .readContract({
              address: feed,
              abi: aggregatorAbi,
              functionName: 'decimals',
            })
            .then((value) => Number(value));
    const [round, decimals] = await Promise.all([
      rpc.readContract({
        address: feed,
        abi: aggregatorAbi,
        functionName: 'latestRoundData',
      }),
      decimalsPromise,
    ]);
    if (
      feedDecimals === null &&
      Number.isInteger(decimals) &&
      decimals >= 0 &&
      decimals <= MAX_FEED_DECIMALS
    ) {
      feedDecimals = decimals;
    }
    if (!Number.isInteger(decimals) || decimals < 0 || decimals > MAX_FEED_DECIMALS) {
      return { price8: null, updatedAt: round[3] };
    }
    const updatedAt = round[3];
    if (!isFreshFeedRound(updatedAt, Math.floor(now() / 1000), MAX_PRICE_AGE_SEC)) {
      return { price8: null, updatedAt };
    }
    const price8 = normalizeFeedAnswer(round[1], decimals);
    return { price8, updatedAt };
  }

  const readFeed = deps.readFeed ?? readFeedFromRpc;

  function feedFresh(price: HeldPrice, at: number): boolean {
    return isFreshFeedRound(price.roundUpdatedAt, Math.floor(at / 1_000), MAX_PRICE_AGE_SEC);
  }

  function ttlFresh(price: HeldPrice, at: number): boolean {
    return at >= price.fetchedAt && at - price.fetchedAt < deps.ttlMs;
  }

  function retained(price: HeldPrice, at: number): boolean {
    return (
      at >= price.fetchedAt && at - price.fetchedAt <= deps.retentionMs && feedFresh(price, at)
    );
  }

  function snapshotOf(price: HeldPrice | null, at: number): RankingPrices {
    if (price === null || !retained(price, at) || !feedFresh(price, at)) {
      return emptyRankingPrices();
    }
    return {
      UUSD: formatPrice8(USD_SCALE),
      UETH: formatPrice8(price.price8),
      UBNB: null,
    };
  }

  function failureBackoffActive(at: number): boolean {
    return lastFailureAt !== null && at >= lastFailureAt && at - lastFailureAt < deps.failureTtlMs;
  }

  function refresh(): void {
    if (inflight !== null) return;
    const startedAt = now();
    const task = (async (): Promise<void> => {
      try {
        const result = await readFeed();
        if (result.price8 !== null && result.price8 > 0n) {
          held = {
            price8: result.price8,
            fetchedAt: now(),
            roundUpdatedAt: result.updatedAt,
          };
          lastFailureAt = null;
          return;
        }
        lastFailureAt = startedAt;
      } catch (error) {
        lastFailureAt = startedAt;
        log.warn(
          { error: errorMessageOf(error) },
          'metrics ranking price feed read failed; keeping the last valid price while retained',
        );
      } finally {
        inflight = null;
      }
    })();
    inflight = task;
  }

  return {
    current: () => {
      const at = now();
      if (held === null) return emptyRankingPrices();
      if (ttlFresh(held, at) && feedFresh(held, at)) {
        return {
          UUSD: formatPrice8(USD_SCALE),
          UETH: formatPrice8(held.price8),
          UBNB: null,
        };
      }
      return snapshotOf(held, at);
    },
    async read() {
      const at = now();
      if (held !== null && ttlFresh(held, at) && feedFresh(held, at)) {
        return {
          UUSD: formatPrice8(USD_SCALE),
          UETH: formatPrice8(held.price8),
          UBNB: null,
        };
      }
      if (held !== null && retained(held, at)) {
        // Stale-while-revalidate: serve the retained price now and refresh in background.
        if (!failureBackoffActive(at)) refresh();
        return snapshotOf(held, at);
      }
      if (failureBackoffActive(at)) return emptyRankingPrices();
      if (inflight !== null) {
        await inflight;
        return snapshotOf(held, now());
      }
      refresh();
      if (inflight !== null) await inflight;
      return snapshotOf(held, now());
    },
  };
}
