// Startup configuration: validate ENV once at boot and pin every tunable to a default.
// Zero-build runtime: Node 24 native type stripping, so this file runs as-is under
// `node --watch src/worker.ts` and under vitest with `.ts` import specifiers.
import { readFileSync } from 'node:fs';

import { z } from 'zod';

import { DEFAULT_PRICE_SNAPSHOT_TTL_MS } from './constants.ts';
import { WHITELIST } from './metrics/treasury-assets.ts';

export type Env = Record<string, string | undefined>;

/** Raised when ENV or config/chains.json fails validation at startup. */
export class ConfigError extends Error {
  readonly issues: readonly string[];

  constructor(message: string, issues: readonly string[] = []) {
    super(issues.length > 0 ? `${message}: ${issues.join('; ')}` : message);
    this.name = 'ConfigError';
    this.issues = issues;
  }
}

export type Config = {
  databaseUrl: string;
  chains: number[];
  /** Resolved subgraph endpoint per chain id (env SUBGRAPH_URL_<CHAINID> wins). */
  subgraphUrls: Readonly<Record<number, string>>;
  /** Per-chain treasury subset: only assets that exist on that chain with a verified address. */
  treasuryWhitelist: Readonly<Record<number, readonly TreasuryWhitelistEntry[]>>;
  priceLaneMs: number;
  writeRate: number;
  searchMaxPages: number;
  recomputePort: number;
  /** Per-request deadline for POST /recompute; the site awaits it after a write. */
  recomputeTimeoutMs: number;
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

const hexAddress = z.string().regex(/^0x[0-9a-fA-F]{40}$/, 'not a hex address');

/**
 * Spec §3.2 whitelist entry: the universe is fixed (7 symbols); a chain lists
 * only the entries it actually has. Decimals are part of the config because
 * the USD math divides by them (stablecoins are 6, uAssets 18).
 */
const treasuryAssetSchema = z.object({
  symbol: z.enum(WHITELIST),
  address: hexAddress,
  decimals: z.number().int().min(0).max(36),
  priceFamily: z.enum(['uusd', 'native', 'stable', 'bnb']),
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

export type TreasuryWhitelistEntry = z.infer<typeof treasuryAssetSchema>;

// chains.json entries: subgraphUrl is an empty-string placeholder by design — the real
// endpoint is supplied at runtime via SUBGRAPH_URL_<CHAINID> (see .env.example / README).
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
});

export type ChainConfigEntry = z.infer<typeof chainEntrySchema>;

const chainsFileSchema = z.object({ chains: z.record(z.string(), chainEntrySchema) });

const envSchema = z.object({
  DATABASE_URL: z.string().min(1),
  RECOMPUTE_TOKEN: z.string().min(1),
  PRICE_LANE_MS: z.coerce.number().int().positive().default(600000),
  WRITE_RATE: z.coerce.number().int().positive().default(500),
  SEARCH_MAX_PAGES: z.coerce.number().int().positive().default(20),
  RECOMPUTE_PORT: z.coerce.number().int().positive().default(4176),
  // A site write awaits the recompute call; cap the request well below the
  // structure lane's 5-minute round so a slow batch can never pin the caller.
  RECOMPUTE_TIMEOUT_MS: z.coerce.number().int().positive().max(120_000).default(10_000),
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
 * malformed documents without touching the real file; `loadChainsFile` is the
 * production caller.
 */
export function parseChainsConfig(raw: unknown): ChainConfigEntry[] {
  const parsed = chainsFileSchema.safeParse(raw);
  if (!parsed.success) {
    throw new ConfigError('config/chains.json failed validation', issueLines(parsed.error));
  }
  const entries = Object.entries(parsed.data.chains);
  const mismatched = entries.filter(([key, entry]) => Number(key) !== entry.chainId);
  if (mismatched.length > 0) {
    throw new ConfigError(
      'config/chains.json key/chainId mismatch',
      mismatched.map(([key, entry]) => `key ${key} vs chainId ${entry.chainId}`),
    );
  }
  return entries.map(([, entry]) => entry);
}

function loadChainsFile(): { [chainId: string]: ChainConfigEntry } {
  const raw = readFileSync(new URL('../config/chains.json', import.meta.url), 'utf8');
  const entries = parseChainsConfig(JSON.parse(raw));
  return Object.fromEntries(entries.map((entry) => [String(entry.chainId), entry]));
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

/** Validate ENV + config/chains.json and return the effective configuration (pure w.r.t. env). */
export function loadConfig(env: Env = process.env): Config {
  const parsedEnv = envSchema.safeParse(env);
  if (!parsedEnv.success) {
    throw new ConfigError('environment configuration failed validation', issueLines(parsedEnv.error));
  }
  const chainsFile = loadChainsFile();
  const chains = Object.keys(chainsFile)
    .map(Number)
    .sort((a, b) => a - b);
  const subgraphUrls = resolveSubgraphUrls(env, chainsFile);
  const treasuryWhitelist: Record<number, readonly TreasuryWhitelistEntry[]> = {};
  for (const entry of Object.values(chainsFile)) {
    treasuryWhitelist[entry.chainId] = entry.treasuryWhitelist;
  }

  return {
    databaseUrl: parsedEnv.data.DATABASE_URL,
    recomputeToken: parsedEnv.data.RECOMPUTE_TOKEN,
    chains,
    subgraphUrls,
    treasuryWhitelist,
    priceLaneMs: parsedEnv.data.PRICE_LANE_MS,
    writeRate: parsedEnv.data.WRITE_RATE,
    searchMaxPages: parsedEnv.data.SEARCH_MAX_PAGES,
    recomputePort: parsedEnv.data.RECOMPUTE_PORT,
    recomputeTimeoutMs: parsedEnv.data.RECOMPUTE_TIMEOUT_MS,
    graphRequestTimeoutMs: parsedEnv.data.GRAPH_REQUEST_TIMEOUT_MS,
    priceSnapshotTtlMs: parsedEnv.data.PRICE_SNAPSHOT_TTL_MS,
    treasuryRevalueThresholdBps: parsedEnv.data.TREASURY_REVALUE_THRESHOLD_BPS,
    treasuryTargetCycleSeconds: parsedEnv.data.TREASURY_TARGET_CYCLE_SECONDS,
    reconcileCoverageDays: parsedEnv.data.RECONCILE_COVERAGE_DAYS,
  };
}

