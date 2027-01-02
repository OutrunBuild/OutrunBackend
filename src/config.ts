// Startup configuration: validate ENV once at boot and pin every tunable to a default.
// Zero-build runtime: Node 24 native type stripping, so this file runs as-is under
// `node --watch src/worker.ts` and under vitest with `.ts` import specifiers.
import { readFileSync } from 'node:fs';

import { z } from 'zod';

import { DEFAULT_PRICE_SNAPSHOT_TTL_MS } from './constants.ts';
import { REQUIRED_FAMILY, WHITELIST } from './metrics/treasury-assets.ts';

export type Env = Record<string, string | undefined>;

/** Raised when ENV or config/chains.json fails validation at startup. */
export class ConfigError extends Error {
  constructor(message: string, issues: readonly string[] = []) {
    super(issues.length > 0 ? `${message}: ${issues.join('; ')}` : message);
    this.name = 'ConfigError';
  }
}

export type CandleFinalityMode = 'tag' | 'confirmations';

export type CandleFinalityConfig = {
  mode: CandleFinalityMode;
  /** Conservative confirmation depth used when mode is confirmations or a tag probe is unreliable. */
  confirmations: number;
  /** Expected block time, used to derive tail caps and backfill time estimates. */
  blockTimeSeconds: number;
  /** Hard cap on unfinalized tail blocks per chain. */
  maxTailBlocks: number;
};

export type CandleChainConfig = {
  chainId: number;
  /** Deployment block of the Memeverse contracts; missing means no RPC candle start. */
  startBlock: number | null;
  finality: CandleFinalityConfig;
  rpcUrls: readonly string[];
  poolManager: string;
  hook: string;
  launcher: string;
};

export type Config = {
  databaseUrl: string;
  chains: number[];
  /** Resolved subgraph endpoint per chain id (env SUBGRAPH_URL_<CHAINID> wins). */
  subgraphUrls: Readonly<Record<number, string>>;
  /** Per-chain treasury subset: only assets that exist on that chain with a verified address. */
  treasuryWhitelist: Readonly<Record<number, readonly TreasuryWhitelistEntry[]>>;
  /** Per-chain candle RPC stream configuration derived from config/chains.json. */
  candleChains: Readonly<Record<number, CandleChainConfig>>;
  priceLaneMs: number;
  writeRate: number;
  /** Per-request deadline for POST /recompute; the site awaits it after a write. */
  recomputeTimeoutMs: number;
  /** Recompute listener bind address; loopback unless a container overrides it. */
  recomputeHost: string;
  /** Per-request deadline for every subgraph fetch; a hung endpoint fails the round instead of pinning a lane. */
  graphRequestTimeoutMs: number;
  recomputeToken: string;
  /** USD price snapshot cache lifetime; the price lane refreshes on this cadence. */
  priceSnapshotTtlMs: number;
  /** Treasury revaluation skips writes within this relative change (basis points). */
  treasuryRevalueThresholdBps: number;
  /** Target period for one full treasury refresh cycle (seconds). */
  treasuryTargetCycleSeconds: number;
  /** Reconcile aims to verify the whole table once per this many rounds (days). */
  reconcileCoverageDays: number;
};

// Zero is never a valid target here: absent assets/feeds are a missing entry or
// null, never a placeholder address. Rejecting it at the parse boundary keeps a
// half-copied deployment manifest from starting lanes that silently read nothing.
const ZERO_ADDRESS = '0x0000000000000000000000000000000000000000';
const hexAddress = z
  .string()
  .regex(/^0x[0-9a-fA-F]{40}$/, 'not a hex address')
  .refine((value) => value.toLowerCase() !== ZERO_ADDRESS, 'zero address is not a valid target');

/**
 * Whitelist entry: the universe is fixed (7 symbols); a chain lists
 * only the entries it actually has. Decimals are part of the config because
 * the USD math divides by them (stablecoins are 6, uAssets 18).
 */
const treasuryAssetSchema = z
  .object({
    symbol: z.enum(WHITELIST),
    address: hexAddress,
    decimals: z.number().int().min(0).max(36),
    priceFamily: z.enum(['uusd', 'native', 'stable', 'bnb']),
  })
  .superRefine((entry, ctx) => {
    // A UBNB entry tagged `native` would borrow the ETH feed; the mapping is
    // part of the whitelist contract, not a free-form choice.
    if (REQUIRED_FAMILY[entry.symbol] !== entry.priceFamily) {
      ctx.addIssue({
        code: 'custom',
        path: ['priceFamily'],
        message: `${entry.symbol} must use priceFamily ${REQUIRED_FAMILY[entry.symbol]}`,
      });
    }
  });

/** One symbol may appear at most once per chain. */
const treasuryWhitelistSchema = z.array(treasuryAssetSchema).superRefine((entries, ctx) => {
  const seen = new Set<string>();
  entries.forEach((entry, index) => {
    if (seen.has(entry.symbol)) {
      ctx.addIssue({
        code: 'custom',
        message: `duplicate treasury symbol ${entry.symbol}`,
        path: [index, 'symbol'],
      });
    }
    seen.add(entry.symbol);
  });
});

type TreasuryWhitelistEntry = z.infer<typeof treasuryAssetSchema>;

const candleFinalitySchema = z.object({
  mode: z.enum(['tag', 'confirmations']).default('confirmations'),
  confirmations: z.number().int().min(0).default(12),
  blockTimeSeconds: z.number().positive().default(12),
  maxTailBlocks: z.number().int().positive().default(500),
});

// chains.json entries: subgraphUrl is an empty-string placeholder by design — the real
// endpoint is supplied at runtime via SUBGRAPH_URL_<CHAINID>.
const chainEntrySchema = z.object({
  chainId: z.number().int().positive(),
  name: z.string().min(1),
  environment: z.enum(['mainnet', 'testnet']),
  rpc: z.object({ public: z.array(z.string().url()).min(1) }),
  subgraphUrl: z.string(),
  /** Chainlink native/USD aggregator copy of deployments/{chainId}.json; null = none. */
  nativeUsdFeed: hexAddress.nullable().default(null),
  contracts: z.record(z.string(), hexAddress),
  treasuryWhitelist: treasuryWhitelistSchema,
  /** Deployment block for the RPC candle stream; required by the candle worker/backfill. */
  candleStartBlock: z.number().int().positive().optional(),
  candleFinality: candleFinalitySchema.optional(),
});

export type ChainConfigEntry = z.infer<typeof chainEntrySchema>;

// An empty manifest starts every lane with no chain to maintain, while readiness
// and health stay green; require at least one chain at the parse boundary.
const chainsFileSchema = z
  .object({ chains: z.record(z.string(), chainEntrySchema) })
  .refine((document) => Object.keys(document.chains).length > 0, {
    message: 'chains must not be empty',
    path: ['chains'],
  });

const envSchema = z.object({
  NODE_ENV: z.string().optional(),
  DATABASE_URL: z.string().min(1),
  RECOMPUTE_TOKEN: z.string().min(1),
  PRICE_LANE_MS: z.coerce.number().int().positive().default(600000),
  WRITE_RATE: z.coerce.number().int().positive().default(2000),
  // A site write awaits the recompute call; cap the request well below the
  // structure lane's 5-minute round so a slow batch can never pin the caller.
  RECOMPUTE_TIMEOUT_MS: z.coerce.number().int().positive().max(120_000).default(10_000),
  // Loopback by default: the site calls the endpoint on the same host. A
  // container override widens the bind without changing the wire contract.
  RECOMPUTE_HOST: z.string().min(1).default('127.0.0.1'),
  // A hung subgraph (connection accepted, no answer) would otherwise pin each
  // lane request for undici's 300 s default; 15 s matches the site's graph port.
  GRAPH_REQUEST_TIMEOUT_MS: z.coerce.number().int().positive().default(15_000),
  // Matches the price lane's 10-minute cadence: one feed read per lane tick.
  PRICE_SNAPSHOT_TTL_MS: z.coerce.number().int().positive().default(DEFAULT_PRICE_SNAPSHOT_TTL_MS),
  // 300 bps = 3%: a revaluation inside this band keeps the stored row version.
  TREASURY_REVALUE_THRESHOLD_BPS: z.coerce.number().int().min(0).default(300),
  // One full treasury cycle: the rolling pass derives its per-second write
  // budget as ceil(rows / this), so the cycle stays constant as the table grows.
  TREASURY_TARGET_CYCLE_SECONDS: z.coerce.number().int().positive().default(3600),
  // The daily sample size is max(100, ceil(rows / RECONCILE_COVERAGE_DAYS)).
  RECONCILE_COVERAGE_DAYS: z.coerce.number().int().positive().default(30),
});

function issueLines(error: z.ZodError): string[] {
  return error.issues.map((issue) => `${issue.path.join('.') || '(root)'}: ${issue.message}`);
}

/**
 * Validate a parsed config/chains.json document. Exported so tests can feed
 * malformed documents without touching the real file; `loadChainsFile` and
 * `readChainEntries` are the production callers.
 */
export function parseChainsConfig(raw: unknown): ChainConfigEntry[] {
  const parsed = chainsFileSchema.safeParse(raw);
  if (!parsed.success) {
    throw new ConfigError('config/chains.json failed validation', issueLines(parsed.error));
  }
  const entries = Object.entries(parsed.data.chains);
  // The key is the manifest's chain id, not a number-like alias: `0421614` or
  // `421614.0` would otherwise pass a numeric comparison and later index as the
  // canonical key, silently collapsing two entries into one.
  const mismatched = entries.filter(([key, entry]) => String(entry.chainId) !== key);
  if (mismatched.length > 0) {
    throw new ConfigError(
      'config/chains.json key/chainId mismatch',
      mismatched.map(([key, entry]) => `key ${key} vs chainId ${entry.chainId}`),
    );
  }
  return entries.map(([, entry]) => entry);
}

/** Index a parsed manifest by chain id (the shape `loadConfig` resolves over). */
function indexEntries(entries: readonly ChainConfigEntry[]): {
  [chainId: string]: ChainConfigEntry;
} {
  const indexed: { [chainId: string]: ChainConfigEntry } = {};
  for (const entry of entries) {
    const key = String(entry.chainId);
    if (indexed[key] !== undefined) {
      throw new ConfigError('config/chains.json has a duplicate chainId', [`chainId ${key}`]);
    }
    indexed[key] = entry;
  }
  return indexed;
}

function loadChainsFile(): { [chainId: string]: ChainConfigEntry } {
  const raw = readFileSync(new URL('../config/chains.json', import.meta.url), 'utf8');
  return indexEntries(parseChainsConfig(JSON.parse(raw)));
}

/**
 * Resolve each chain's subgraph endpoint: the SUBGRAPH_URL_<CHAINID> env key
 * overrides the config/chains.json placeholder (which ships empty by design).
 * A chain with neither is a ConfigError — the ingest layer cannot start
 * against an unspecified endpoint.
 */
function resolveSubgraphUrls(
  env: Env,
  chainsFile: { [chainId: string]: z.infer<typeof chainEntrySchema> },
): { [chainId: number]: string } {
  const issues: string[] = [];
  const resolved: { [chainId: number]: string } = {};
  for (const entry of Object.values(chainsFile)) {
    const envKey = `SUBGRAPH_URL_${entry.chainId}`;
    const candidate = (env[envKey] ?? '').trim() || entry.subgraphUrl.trim();
    const parsedUrl = z.string().url().safeParse(candidate);
    if (!parsedUrl.success) {
      issues.push(
        candidate.length === 0
          ? `${envKey}: no subgraph endpoint configured (set the env key or fill config/chains.json subgraphUrl)`
          : `${envKey}: not a valid URL`,
      );
      continue;
    }
    resolved[entry.chainId] = parsedUrl.data;
  }
  if (issues.length > 0) {
    throw new ConfigError('subgraph endpoint resolution failed', issues);
  }
  return resolved;
}

/**
 * Validate ENV + config/chains.json and return the effective configuration
 * (pure w.r.t. env). `entries` lets a caller that already parsed the manifest
 * (createRuntime's single read) reuse it instead of opening the file again.
 */
/** Build the per-chain candle RPC configuration from parsed chains.json entries. */
export function buildCandleChains(
  entries: readonly ChainConfigEntry[],
): Record<number, CandleChainConfig> {
  const out: Record<number, CandleChainConfig> = {};
  for (const entry of entries) {
    const finality = entry.candleFinality ?? {
      mode: 'confirmations' as const,
      confirmations: 12,
      blockTimeSeconds: 12,
      maxTailBlocks: 500,
    };
    out[entry.chainId] = {
      chainId: entry.chainId,
      startBlock: entry.candleStartBlock ?? null,
      finality,
      rpcUrls: entry.rpc.public,
      poolManager: (entry.contracts.UniswapV4PoolManager ?? '').toLowerCase(),
      hook: (entry.contracts.MemeverseUniswapHook ?? '').toLowerCase(),
      launcher: (entry.contracts.MemeverseLauncher ?? '').toLowerCase(),
    };
  }
  return out;
}

export function loadConfig(env: Env = process.env, entries?: readonly ChainConfigEntry[]): Config {
  const parsedEnv = envSchema.safeParse(env);
  if (!parsedEnv.success) {
    throw new ConfigError(
      'environment configuration failed validation',
      issueLines(parsedEnv.error),
    );
  }
  // The token is the only authentication on the loopback endpoint; a short
  // placeholder is not a secret. Local development stays permissive.
  if (parsedEnv.data.NODE_ENV === 'production' && parsedEnv.data.RECOMPUTE_TOKEN.length < 32) {
    throw new ConfigError('RECOMPUTE_TOKEN is too weak for production', [
      'use at least 32 characters; do not use change-me or a test token',
    ]);
  }
  const chainsFile = entries === undefined ? loadChainsFile() : indexEntries(entries);
  const chains = Object.keys(chainsFile)
    .map(Number)
    .sort((a, b) => a - b);
  const subgraphUrls = resolveSubgraphUrls(env, chainsFile);
  const treasuryWhitelist: Record<number, readonly TreasuryWhitelistEntry[]> = {};
  for (const entry of Object.values(chainsFile)) {
    treasuryWhitelist[entry.chainId] = entry.treasuryWhitelist;
  }
  const candleChains = buildCandleChains(Object.values(chainsFile));

  return {
    databaseUrl: parsedEnv.data.DATABASE_URL,
    recomputeToken: parsedEnv.data.RECOMPUTE_TOKEN,
    chains,
    subgraphUrls,
    treasuryWhitelist,
    candleChains,
    priceLaneMs: parsedEnv.data.PRICE_LANE_MS,
    writeRate: parsedEnv.data.WRITE_RATE,
    recomputeTimeoutMs: parsedEnv.data.RECOMPUTE_TIMEOUT_MS,
    recomputeHost: parsedEnv.data.RECOMPUTE_HOST,
    graphRequestTimeoutMs: parsedEnv.data.GRAPH_REQUEST_TIMEOUT_MS,
    priceSnapshotTtlMs: parsedEnv.data.PRICE_SNAPSHOT_TTL_MS,
    treasuryRevalueThresholdBps: parsedEnv.data.TREASURY_REVALUE_THRESHOLD_BPS,
    treasuryTargetCycleSeconds: parsedEnv.data.TREASURY_TARGET_CYCLE_SECONDS,
    reconcileCoverageDays: parsedEnv.data.RECONCILE_COVERAGE_DAYS,
  };
}
