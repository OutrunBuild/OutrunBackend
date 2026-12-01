// USD snapshot contract (Task 11b). The price table is the site's 口径
// (OutrunDapp lib/data/onchain-source.ts:1869-1888): UUSD par, UETH off the
// Ethereum Sepolia native/USD Chainlink feed, UBNB unpriced on this chain set.
// Prices are 8-decimal BigInt so they feed treasury-assets directly.
//
// The feed is a fake viem transport: decimals()/latestRoundData() are ABI
// encoded responses, and call counts prove the TTL cache never re-reads RPC
// inside its window. No outbound network and no database are touched.
import { describe, expect, it } from 'vitest';
import { pino } from 'pino';
import {
  createPublicClient,
  custom,
  defineChain,
  encodeAbiParameters,
  toFunctionSelector,
  type Address,
  type Hex,
  type PublicClient,
} from 'viem';

import { ConfigError, loadConfig, parseChainsConfig } from '../src/config.ts';
import {
  buildWhitelist,
  createTreasuryPriceResolver,
  formatUsdMicros,
  treasuryUsdMicros,
  USD_SCALE,
  type TreasuryAssetEntry,
} from '../src/metrics/treasury-assets.ts';
import {
  createUsdSnapshotReader,
  isFreshFeedRound,
  MAX_PRICE_AGE_SEC,
  NATIVE_FAMILY_CHAIN_ID,
  normalizeFeedAnswer,
  toTreasuryPriceSnapshot,
  USD_SNAPSHOT_TTL_MS,
} from '../src/prices/usd-snapshot.ts';
import { readChainEntries } from '../src/runtime.ts';

const FEED_CHAIN_ID = 11_155_111;
const FEED: Address = '0x694AA1769357215DE4FAC081bf1f309aDC325306';
const BASE_SEPOLIA = 84_532;

const DECIMALS_SELECTOR = toFunctionSelector('function decimals() view returns (uint8)');
const ROUND_SELECTOR = toFunctionSelector(
  'function latestRoundData() view returns (uint80, int256, uint256, uint256, uint80)',
);

// A fixed "now" keeps the staleness bound deterministic; heartbeat freshness is
// expressed relative to it.
const NOW_MS = 1_700_000_000_000;

type FeedWorld = {
  answer: bigint;
  updatedAt: bigint;
  decimals: number;
  fail: boolean;
  nowMs: number;
  decimalsCalls: number;
  roundCalls: number;
  totalCalls: number;
  client: PublicClient;
  reader: ReturnType<typeof createUsdSnapshotReader>;
};

function createFeedWorld(overrides: Partial<Pick<FeedWorld, 'answer' | 'updatedAt' | 'decimals' | 'fail' | 'nowMs'>> = {}): FeedWorld {
  const world: FeedWorld = {
    answer: 2_500n * USD_SCALE,
    updatedAt: BigInt(Math.floor(NOW_MS / 1_000) - 60),
    decimals: 8,
    fail: false,
    nowMs: NOW_MS,
    decimalsCalls: 0,
    roundCalls: 0,
    totalCalls: 0,
    client: undefined as unknown as PublicClient,
    reader: undefined as unknown as ReturnType<typeof createUsdSnapshotReader>,
    ...overrides,
  };
  world.client = createPublicClient({
    chain: defineChain({
      id: FEED_CHAIN_ID,
      name: 'ethereum-sepolia',
      nativeCurrency: { name: 'Ether', symbol: 'ETH', decimals: 18 },
      rpcUrls: { default: { http: ['http://127.0.0.1:1'] } },
    }),
    // No viem retries: the call counter must reflect the reader's own attempts.
    transport: custom(
      {
        async request({ method, params }) {
          if (method !== 'eth_call') throw new Error(`unexpected method ${method}`);
          world.totalCalls += 1;
          const data = (params as [{ data: Hex }])[0].data;
          const selector = data.slice(0, 10);
          if (selector === DECIMALS_SELECTOR) {
            world.decimalsCalls += 1;
            if (world.fail) throw new Error('rpc down');
            return encodeAbiParameters([{ type: 'uint8' }], [world.decimals]);
          }
          if (selector === ROUND_SELECTOR) {
            world.roundCalls += 1;
            if (world.fail) throw new Error('rpc down');
            return encodeAbiParameters(
              [
                { type: 'uint80' },
                { type: 'int256' },
                { type: 'uint256' },
                { type: 'uint256' },
                { type: 'uint80' },
              ],
              [1n, world.answer, 0n, world.updatedAt, 1n],
            );
          }
          throw new Error(`unexpected selector ${selector}`);
        },
      },
      { retryCount: 0 },
    ),
  });
  world.reader = createUsdSnapshotReader({
    client: world.client,
    nativeUsdFeed: FEED,
    ttlMs: USD_SNAPSHOT_TTL_MS,
    now: () => world.nowMs,
    logger: pino({ enabled: false }),
  });
  return world;
}

describe('usd snapshot reader', () => {
  it('reads an 8-decimal feed answer into the native price family', async () => {
    const world = createFeedWorld({ answer: 250_012_345_678n });

    const snapshot = await world.reader.read();

    expect(snapshot.priceFamily).toEqual({
      uusd: USD_SCALE,
      native: 250_012_345_678n,
      stable: USD_SCALE,
      bnb: null,
    });
    expect(world.decimalsCalls).toBe(1);
    expect(world.roundCalls).toBe(1);
  });

  it('maps a non-positive answer to null (unpriced), never to zero', async () => {
    const world = createFeedWorld();

    world.answer = 0n;
    const zero = await world.reader.read();
    expect(zero.priceFamily.native).toBeNull();
    expect(zero.priceFamily.native).not.toBe(0n);

    // TTL expired: the next round is read again.
    world.answer = -1n;
    world.nowMs += USD_SNAPSHOT_TTL_MS;
    const negative = await world.reader.read();
    expect(negative.priceFamily.native).toBeNull();
    expect(negative.priceFamily.native).not.toBe(0n);

    // Par families and bnb stay fixed through every refresh.
    expect(negative.priceFamily.uusd).toBe(USD_SCALE);
    expect(negative.priceFamily.stable).toBe(USD_SCALE);
    expect(negative.priceFamily.bnb).toBeNull();
  });

  it('treats a round older than the heartbeat bound as stale (null)', async () => {
    const nowSec = Math.floor(NOW_MS / 1_000);
    const world = createFeedWorld({ updatedAt: BigInt(nowSec - MAX_PRICE_AGE_SEC - 1) });

    expect((await world.reader.read()).priceFamily.native).toBeNull();

    world.nowMs += USD_SNAPSHOT_TTL_MS;
    world.updatedAt = BigInt(Math.floor(world.nowMs / 1_000) - MAX_PRICE_AGE_SEC);
    expect((await world.reader.read()).priceFamily.native).toBe(2_500n * USD_SCALE);
  });

  it('keeps the previous snapshot when the feed read fails', async () => {
    const world = createFeedWorld({ answer: 2_000n * USD_SCALE });
    const first = await world.reader.read();
    expect(first.priceFamily.native).toBe(2_000n * USD_SCALE);

    world.fail = true;
    world.nowMs += USD_SNAPSHOT_TTL_MS;
    const second = await world.reader.read();
    // A failed refresh must not zero or clear the last known price.
    expect(second.priceFamily.native).toBe(2_000n * USD_SCALE);
    expect(second.priceFamily.uusd).toBe(USD_SCALE);
    expect(second.priceFamily.stable).toBe(USD_SCALE);
    expect(second.priceFamily.bnb).toBeNull();
    expect(world.roundCalls).toBe(2);
  });

  it('drops the retained native price once the held feed round is stale, even when every refresh fails', async () => {
    const world = createFeedWorld({ answer: 2_000n * USD_SCALE });
    expect((await world.reader.read()).priceFamily.native).toBe(2_000n * USD_SCALE);

    // The feed chain stays unreachable: the success-path staleness check never
    // runs again, so the retained price must age out on the failure path too.
    world.fail = true;
    // The held round was written 60 s before the first read: still inside the bound.
    world.nowMs += MAX_PRICE_AGE_SEC * 1_000 - 60_000;
    const kept = await world.reader.read();
    expect(kept.priceFamily.native).toBe(2_000n * USD_SCALE);

    world.nowMs += 61_000;
    const stale = await world.reader.read();
    expect(stale.priceFamily.native).toBeNull();
    expect(stale.priceFamily.uusd).toBe(USD_SCALE);
    expect(stale.priceFamily.stable).toBe(USD_SCALE);
    expect(stale.priceFamily.bnb).toBeNull();
  });

  it('ages the cached native price out of current() without a new read once the held round is stale', async () => {
    const world = createFeedWorld({ answer: 2_000n * USD_SCALE });
    await world.reader.read();
    expect(world.reader.current().priceFamily.native).toBe(2_000n * USD_SCALE);

    // The treasury pass only reads current(); a feed chain that goes silent for
    // longer than the heartbeat bound must not leave an old price behind it.
    world.nowMs += MAX_PRICE_AGE_SEC * 1_000 + 61_000;
    const snapshot = world.reader.current();
    expect(snapshot.priceFamily.native).toBeNull();
    expect(snapshot.priceFamily.uusd).toBe(USD_SCALE);
    expect(snapshot.priceFamily.stable).toBe(USD_SCALE);
    expect(world.roundCalls).toBe(1);
  });

  it('applies the same bound on a TTL cache hit, not only on a fresh or a failed read', async () => {
    const nowSec = Math.floor(NOW_MS / 1_000);
    // Fresh when read, but it crosses the heartbeat bound inside the TTL window.
    const world = createFeedWorld({ updatedAt: BigInt(nowSec - MAX_PRICE_AGE_SEC + 300) });
    expect((await world.reader.read()).priceFamily.native).toBe(2_500n * USD_SCALE);

    world.nowMs += 301_000; // inside the 10-minute TTL, one second past the bound
    expect((await world.reader.read()).priceFamily.native).toBeNull();
    // A cache hit: the bound was applied to the retained round, without a read.
    expect(world.roundCalls).toBe(1);
  });

  it('treats a clock that stepped backwards as a cache miss, not as a longer wait', async () => {
    const world = createFeedWorld();
    await world.reader.read();
    expect(world.roundCalls).toBe(1);

    // The clock is stepped back past the first read (an NTP correction on a
    // VM): the old deadline now lies in the future, which must not keep the
    // cache alive for the size of the step on top of the TTL.
    world.nowMs -= 5 * 60_000;
    await world.reader.read();
    expect(world.roundCalls).toBe(2);
  });

  it('reports how old the retained snapshot is', async () => {
    const world = createFeedWorld();
    expect(world.reader.ageSeconds()).toBeNull();

    await world.reader.read();
    expect(world.reader.ageSeconds()).toBe(0);

    // A failed refresh keeps the previous snapshot, so its age keeps counting.
    world.fail = true;
    world.nowMs += USD_SNAPSHOT_TTL_MS;
    await world.reader.read();
    expect(world.reader.ageSeconds()).toBe(USD_SNAPSHOT_TTL_MS / 1_000);
  });

  it('returns an unpriced snapshot (not a throw) when the first read fails', async () => {
    const world = createFeedWorld({ fail: true });
    const snapshot = await world.reader.read();
    expect(snapshot.priceFamily.native).toBeNull();
    expect(snapshot.priceFamily.uusd).toBe(USD_SCALE);
  });

  it('does not repeat RPC reads inside the TTL and re-reads once it expires', async () => {
    const world = createFeedWorld();

    await world.reader.read();
    expect(world.decimalsCalls).toBe(1); // decimals() is cached after one read
    expect(world.roundCalls).toBe(1);
    expect(world.totalCalls).toBe(2);

    await world.reader.read();
    expect(world.totalCalls).toBe(2);

    world.nowMs += USD_SNAPSHOT_TTL_MS - 1;
    await world.reader.read();
    expect(world.totalCalls).toBe(2);

    world.nowMs += 1;
    await world.reader.read();
    expect(world.decimalsCalls).toBe(1);
    expect(world.roundCalls).toBe(2);
    expect(world.totalCalls).toBe(3);
  });

  it('keeps uusd/stable at par and bnb unpriced on every read', async () => {
    const world = createFeedWorld();
    for (let i = 0; i < 3; i += 1) {
      const snapshot = await world.reader.read();
      expect(snapshot.priceFamily.uusd).toBe(USD_SCALE);
      expect(snapshot.priceFamily.stable).toBe(USD_SCALE);
      expect(snapshot.priceFamily.bnb).toBeNull();
      world.nowMs += USD_SNAPSHOT_TTL_MS;
    }
  });
});

describe('feed answer normalization', () => {
  it('scales answers to the 8-decimal price unit', () => {
    expect(normalizeFeedAnswer(2_500n * USD_SCALE, 8)).toBe(2_500n * USD_SCALE);
    expect(normalizeFeedAnswer(2_500n * 10n ** 6n, 6)).toBe(2_500n * USD_SCALE);
    expect(normalizeFeedAnswer(2_500n * 10n ** 18n, 18)).toBe(2_500n * USD_SCALE);
    expect(normalizeFeedAnswer(1n, 18)).toBeNull(); // sub-1e-8 rounds to zero
    expect(normalizeFeedAnswer(0n, 8)).toBeNull();
    expect(normalizeFeedAnswer(-5n, 8)).toBeNull();
    expect(normalizeFeedAnswer(1n, 19)).toBeNull();
  });

  it('accepts rounds up to the heartbeat bound and rejects older ones', () => {
    expect(isFreshFeedRound(1_000n, 1_000 + MAX_PRICE_AGE_SEC, MAX_PRICE_AGE_SEC)).toBe(true);
    expect(isFreshFeedRound(1_000n, 1_001 + MAX_PRICE_AGE_SEC, MAX_PRICE_AGE_SEC)).toBe(false);
    expect(isFreshFeedRound(0n, 1_000, MAX_PRICE_AGE_SEC)).toBe(false);
  });
});

describe('treasury valuation with a real snapshot', () => {
  const UETH_ENTRY: TreasuryAssetEntry = {
    symbol: 'UETH',
    address: '0x111644088892a3475920f34197413DF4e5330571',
    decimals: 18,
    priceFamily: 'native',
  };

  it('splits a hand-computed BigInt value into treasury_usd micros', async () => {
    const world = createFeedWorld({ answer: 250_012_345_678n });
    const snapshot = await world.reader.read();
    const prices = toTreasuryPriceSnapshot(snapshot, [BASE_SEPOLIA]);

    const assets = buildWhitelist(BASE_SEPOLIA, [UETH_ENTRY]);
    const valuation = treasuryUsdMicros(
      assets,
      new Map([['UETH', 3n * 10n ** 18n]]),
      createTreasuryPriceResolver([BASE_SEPOLIA], { [BASE_SEPOLIA]: assets }, prices),
    );

    // 3 UETH x 2500.12345678 = 7500.37037034 USD -> 7500370370 micros.
    expect(valuation.unpriced).toEqual([]);
    expect(valuation.usdMicros).toBe(7_500_370_370n);
    expect(formatUsdMicros(valuation.usdMicros)).toBe('7500.370370');
  });

  it('prices UETH on a chain without its own feed off the Ethereum Sepolia feed', async () => {
    const world = createFeedWorld({ answer: 2_000n * USD_SCALE });
    const prices = toTreasuryPriceSnapshot(await world.reader.read(), [BASE_SEPOLIA, FEED_CHAIN_ID]);
    expect(prices[BASE_SEPOLIA]?.ETH).toBe(2_000n * USD_SCALE);
    expect(prices[FEED_CHAIN_ID]?.ETH).toBe(2_000n * USD_SCALE);
    expect(prices[BASE_SEPOLIA]?.BNB).toBeNull();
    expect(prices[FEED_CHAIN_ID]?.BNB).toBeNull();
  });
});

describe('config/chains.json nativeUsdFeed', () => {
  function chainsDocument(nativeUsdFeed: unknown): unknown {
    return {
      chains: {
        '421614': {
          chainId: 421614,
          name: 'Arbitrum Sepolia',
          environment: 'testnet',
          rpc: { public: ['https://rpc.example'] },
          subgraphUrl: '',
          contracts: {},
          nativeUsdFeed,
          treasuryWhitelist: [],
        },
      },
    };
  }

  it('carries the deployment manifest feed per chain', () => {
    const byChain = new Map(readChainEntries().map((entry) => [entry.chainId, entry.nativeUsdFeed]));
    expect(NATIVE_FAMILY_CHAIN_ID).toBe(FEED_CHAIN_ID);
    expect(byChain.get(11155111)).toBe('0x694AA1769357215DE4FAC081bf1f309aDC325306');
    expect(byChain.get(421614)).toBe('0xd30e2101a97dcbAeBCBC04F14C3f624E67A35165');
    expect(byChain.get(84532)).toBeNull();
  });

  it('accepts a null or valid feed address and defaults an absent key to null', () => {
    expect(parseChainsConfig(chainsDocument(null))[0]?.nativeUsdFeed).toBeNull();
    expect(parseChainsConfig(chainsDocument(FEED))[0]?.nativeUsdFeed).toBe(FEED);
    expect(parseChainsConfig(chainsDocument(undefined))[0]?.nativeUsdFeed).toBeNull();
  });

  it('rejects a malformed feed address', () => {
    expect(() => parseChainsConfig(chainsDocument('0x1234'))).toThrow(ConfigError);
  });

  it('pins the price snapshot TTL default and honors the env override', () => {
    const env = {
      DATABASE_URL: 'postgres://outrun:outrun@localhost:5433/outrun',
      RECOMPUTE_TOKEN: 'recompute-token',
      SUBGRAPH_URL_421614: 'https://api.thegraph.com/subgraphs/name/outrun-arb-sepolia',
      SUBGRAPH_URL_84532: 'https://api.thegraph.com/subgraphs/name/outrun-base-sepolia',
      SUBGRAPH_URL_11155111: 'https://api.thegraph.com/subgraphs/name/outrun-eth-sepolia',
    };
    expect(loadConfig(env).priceSnapshotTtlMs).toBe(USD_SNAPSHOT_TTL_MS);
    expect(loadConfig({ ...env, PRICE_SNAPSHOT_TTL_MS: '120000' }).priceSnapshotTtlMs).toBe(120_000);
  });
});
