// USD price snapshot for treasury valuation. The 口径 is the site's, not an
// invention: OutrunDapp lib/data/onchain-source.ts getAssetUsdPrice fixes UUSD
// at par (PSM face value), prices UETH off the Ethereum Sepolia native/USD
// Chainlink feed (NATIVE_USD_FEED_CHAIN = { UETH: 11155111 }), and leaves
// UBNB unpriced because this chain set has no BNB feed. Stablecoins are par
// by the same priceFamily ruling.
//
// Prices are 8-decimal fixed-point BigInt so they plug straight into
// treasury-assets' `balance × price8 ÷ (10^decimals × 100)` path; no monetary
// value ever passes through Number. The reader caches one snapshot in memory
// for a TTL (default 10 minutes, the price-lane cadence): the treasury lane's
// 20-minute pass therefore only ever reads this cache, never RPC. A failed feed
// read keeps the previous snapshot for as long as its round is inside the
// heartbeat bound; an invalid or stale round — read or retained — turns the
// native family null (unpriced), never zero.
import type { Logger } from 'pino';
import { parseAbi, type Address, type PublicClient } from 'viem';

import { DEFAULT_PRICE_SNAPSHOT_TTL_MS } from '../constants.ts';
import { logger as defaultLogger } from '../logger.ts';
import { errorMessageOf } from '../redact.ts';
import {
  USD_SCALE,
  type TreasuryFeedPrices,
  type TreasuryPriceSnapshot,
} from '../metrics/treasury-assets.ts';

/**
 * The site prices UETH from the Ethereum Sepolia feed regardless of which
 * chain holds the asset (lib/data/onchain-source.ts `NATIVE_USD_FEED_CHAIN`).
 * This is the only feed chain the native family consumes on the current
 * deployment set.
 */
export const NATIVE_FAMILY_CHAIN_ID = 11_155_111;

/**
 * Testnet heartbeats vary; the site treats anything older than a day as "no
 * price" (OutrunDapp lib/web3/native-price.ts:14). Matching that bound keeps
 * the backend's stale-row behavior identical to the site's.
 */
export const MAX_PRICE_AGE_SEC = 24 * 60 * 60;

/** Default cache lifetime: aligned with the 10-minute price lane. */
export const USD_SNAPSHOT_TTL_MS = DEFAULT_PRICE_SNAPSHOT_TTL_MS;

/** Chainlink USD aggregators quote 8 decimals; other scales are normalized. */
const FEED_PRICE_DECIMALS = 8;
/** uint8 decimals beyond this are not a Chainlink USD feed (site caps at 18). */
const MAX_FEED_DECIMALS = 18;

const aggregatorAbi = parseAbi([
  'function latestRoundData() view returns (uint80 roundId, int256 answer, uint256 startedAt, uint256 updatedAt, uint80 answeredInRound)',
  'function decimals() view returns (uint8)',
]);

/** The fixed-point price of one family, keyed by family (not by symbol). */
export type UsdPriceTable = {
  /** UUSD: PSM face-value par (contract fact), 1 at 8 decimals. */
  uusd: bigint;
  /** ETH-family USD price (UETH/WETH), 8 decimals; null = unpriced. */
  native: bigint | null;
  /** Stablecoins (USDC/USDT) at par. */
  stable: bigint;
  /** No BNB feed exists on this chain set, so this family is always null. */
  bnb: null;
};

export type UsdSnapshot = {
  readonly priceFamily: Readonly<UsdPriceTable>;
};

/** The snapshot before any feed read: par families priced, native unpriced. */
export const EMPTY_USD_SNAPSHOT: UsdSnapshot = {
  priceFamily: { uusd: USD_SCALE, native: null, stable: USD_SCALE, bnb: null },
};

export type UsdSnapshotDeps = {
  /** Client on the native-family feed chain; null when no feed is configured. */
  client: PublicClient | null;
  /** ETH-family USD aggregator; null when the chain set has no such feed. */
  nativeUsdFeed: Address | null;
  /** Cache lifetime; defaults to USD_SNAPSHOT_TTL_MS. */
  ttlMs?: number;
  /** Heartbeat bound; defaults to MAX_PRICE_AGE_SEC. */
  maxAgeSec?: number;
  /** Epoch milliseconds; overridable for deterministic tests. */
  now?: () => number;
  logger?: Logger;
};

export type UsdSnapshotReader = {
  /** Refresh when the cached snapshot is older than the TTL, then return it. */
  read(): Promise<UsdSnapshot>;
  /** The last snapshot without any I/O (empty until the first read). A retained
   *  native price past the heartbeat bound reads as null here too. */
  current(): UsdSnapshot;
  /** Age of the last successful read in seconds; null before the first one. */
  ageSeconds(): number | null;
};

/** Why an otherwise-decoded answer is not a usable price. */
type FeedAnswerRejection = 'non-positive' | 'invalid-decimals' | 'below-precision';

type FeedAnswerEvaluation =
  | { price: bigint; rejection: null }
  | { price: null; rejection: FeedAnswerRejection };

function evaluateFeedAnswer(answer: bigint, decimals: number): FeedAnswerEvaluation {
  if (answer <= 0n) return { price: null, rejection: 'non-positive' };
  if (!Number.isInteger(decimals) || decimals < 0 || decimals > MAX_FEED_DECIMALS) {
    return { price: null, rejection: 'invalid-decimals' };
  }
  const scaled =
    decimals === FEED_PRICE_DECIMALS
      ? answer
      : decimals < FEED_PRICE_DECIMALS
        ? answer * 10n ** BigInt(FEED_PRICE_DECIMALS - decimals)
        : answer / 10n ** BigInt(decimals - FEED_PRICE_DECIMALS);
  // A price below the 8-decimal unit would truncate to a fake zero.
  return scaled > 0n ? { price: scaled, rejection: null } : { price: null, rejection: 'below-precision' };
}

/**
 * Normalize a Chainlink answer to the 8-decimal price unit. `answer <= 0` is
 * the aggregator's "invalid/uninitialized" convention (and a stale round can
 * report it too), so it reads as null — never as a zero price.
 */
export function normalizeFeedAnswer(answer: bigint, decimals: number): bigint | null {
  return evaluateFeedAnswer(answer, decimals).price;
}

/**
 * A round older than the heartbeat bound is not a current price. `updatedAt`
 * zero means the round was never written; a timestamp beyond safe-integer
 * range cannot be a real one.
 */
export function isFreshFeedRound(updatedAt: bigint, nowSec: number, maxAgeSec: number): boolean {
  if (updatedAt <= 0n || updatedAt > BigInt(Number.MAX_SAFE_INTEGER)) return false;
  return nowSec - Number(updatedAt) <= maxAgeSec;
}

/**
 * Build the TTL-cached reader. `read()` never throws: a failed RPC/contract
 * call is logged and the previous snapshot is kept (a transient outage must
 * not erase a known price), but only for as long as the kept round is inside
 * the heartbeat bound; an invalid or stale round resolves the native family
 * to null so USD rows hide instead of showing a fabricated number.
 */
export function createUsdSnapshotReader(deps: UsdSnapshotDeps): UsdSnapshotReader {
  const log = deps.logger ?? defaultLogger;
  const ttlMs = deps.ttlMs ?? USD_SNAPSHOT_TTL_MS;
  const maxAgeSec = deps.maxAgeSec ?? MAX_PRICE_AGE_SEC;
  const now = deps.now ?? Date.now;

  let snapshot: UsdSnapshot = EMPTY_USD_SNAPSHOT;
  let fetchedAtMs: number | null = null;
  // The feed round the held native price came from. A failed refresh keeps that
  // price only while the round is still inside the heartbeat bound — the same
  // rule a successful read applies — so an unreachable feed ages out exactly
  // like a readable stale one.
  let nativeRoundUpdatedAt: bigint | null = null;
  // Aggregator decimals are immutable; one successful read is cached for the
  // process lifetime (the "read once and cache" rule).
  let feedDecimals: number | null = null;

  /** Age of the last successful read, seconds; null before the first one. */
  function ageSecondsAt(at: number): number | null {
    return fetchedAtMs === null ? null : Math.floor((at - fetchedAtMs) / 1_000);
  }

  /** The held snapshot under the heartbeat bound: a retained native price whose
   *  round has gone stale turns null instead of being served indefinitely. */
  function serve(at: number): UsdSnapshot {
    if (snapshot.priceFamily.native === null || nativeRoundUpdatedAt === null) return snapshot;
    if (isFreshFeedRound(nativeRoundUpdatedAt, Math.floor(at / 1_000), maxAgeSec)) return snapshot;
    log.warn(
      { feed: deps.nativeUsdFeed, roundUpdatedAt: nativeRoundUpdatedAt.toString() },
      'retained native usd price is older than the heartbeat bound; the native family stays unpriced',
    );
    snapshot = { priceFamily: { ...snapshot.priceFamily, native: null } };
    nativeRoundUpdatedAt = null;
    return snapshot;
  }

  async function readNative(
    nowSec: number,
  ): Promise<{ price: bigint | null; updatedAt: bigint } | null> {
    const feed = deps.nativeUsdFeed;
    const client = deps.client;
    if (feed === null || client === null) return null;
    if (feedDecimals === null) {
      feedDecimals = await client.readContract({
        address: feed,
        abi: aggregatorAbi,
        functionName: 'decimals',
      });
    }
    const round = await client.readContract({
      address: feed,
      abi: aggregatorAbi,
      functionName: 'latestRoundData',
    });
    const answer = round[1];
    const updatedAt = round[3];
    if (!isFreshFeedRound(updatedAt, nowSec, maxAgeSec)) {
      log.warn(
        { feed, answer: answer.toString(), updatedAt: updatedAt.toString() },
        'native usd feed round is stale; the native family stays unpriced',
      );
      return { price: null, updatedAt };
    }
    const evaluation = evaluateFeedAnswer(answer, feedDecimals);
    if (evaluation.price === null) {
      const message =
        evaluation.rejection === 'invalid-decimals'
          ? 'native usd feed decimals are outside the Chainlink scale; the native family stays unpriced'
          : evaluation.rejection === 'below-precision'
            ? 'native usd feed answer is below the 8-decimal price unit; the native family stays unpriced'
            : 'native usd feed answer is non-positive; the native family stays unpriced';
      log.warn(
        { feed, answer: answer.toString(), decimals: feedDecimals, reason: evaluation.rejection },
        message,
      );
    }
    return { price: evaluation.price, updatedAt };
  }

  return {
    current: () => serve(now()),
    ageSeconds: () => ageSecondsAt(now()),
    async read() {
      const at = now();
      // A clock that stepped back past the last read is not a cache hit: the
      // old deadline would otherwise keep this cache alive for the size of the
      // step on top of the TTL.
      if (fetchedAtMs !== null && at >= fetchedAtMs && at - fetchedAtMs < ttlMs) return serve(at);
      try {
        const round = await readNative(Math.floor(at / 1_000));
        const native = round?.price ?? null;
        snapshot = { priceFamily: { uusd: USD_SCALE, native, stable: USD_SCALE, bnb: null } };
        nativeRoundUpdatedAt = round !== null && native !== null ? round.updatedAt : null;
        fetchedAtMs = at;
      } catch (error) {
        log.warn(
          {
            feed: deps.nativeUsdFeed,
            error: errorMessageOf(error),
            snapshotAgeSeconds: ageSecondsAt(at),
          },
          'native usd feed read failed; keeping the previous snapshot',
        );
      }
      return serve(at);
    },
  };
}

/**
 * Adapt the family-keyed snapshot to the treasury resolver's per-chain feed
 * shape. The native family price applies to every chain: UETH is valued off
 * the Ethereum Sepolia feed no matter where the verse's chain set lands, and
 * BNB stays null everywhere (no BNB feed on this chain set).
 */
export function toTreasuryPriceSnapshot(
  snapshot: UsdSnapshot,
  chainIds: readonly number[],
): TreasuryPriceSnapshot {
  const out: Record<number, TreasuryFeedPrices> = {};
  for (const chainId of chainIds) {
    out[chainId] = { ETH: snapshot.priceFamily.native, BNB: snapshot.priceFamily.bnb };
  }
  return out;
}
