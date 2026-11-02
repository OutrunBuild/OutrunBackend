// Startup configuration: validate ENV once at boot and pin every tunable to a default.
// Zero-build runtime: Node 24 native type stripping, so this file runs as-is under
// `node --watch src/worker.ts` and under vitest with `.ts` import specifiers.
import { readFileSync } from 'node:fs';

import { z } from 'zod';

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
  priceLaneMs: number;
  writeRate: number;
  searchMaxPages: number;
  recomputePort: number;
  recomputeToken: string;
};

const hexAddress = z.string().regex(/^0x[0-9a-fA-F]{40}$/, 'not a hex address');

// chains.json entries: subgraphUrl is an empty-string placeholder by design — the real
// endpoint is supplied at runtime via SUBGRAPH_URL_<CHAINID> (see .env.example / README).
const chainEntrySchema = z.object({
  chainId: z.number().int().positive(),
  name: z.string().min(1),
  environment: z.enum(['mainnet', 'testnet']),
  rpc: z.object({ public: z.array(z.string().url()).min(1) }),
  subgraphUrl: z.string(),
  contracts: z.record(z.string(), hexAddress),
  treasuryWhitelist: z.array(hexAddress),
});

const chainsFileSchema = z.object({ chains: z.record(z.string(), chainEntrySchema) });

const envSchema = z.object({
  DATABASE_URL: z.string().min(1),
  RECOMPUTE_TOKEN: z.string().min(1),
  PRICE_LANE_MS: z.coerce.number().int().positive().default(600000),
  WRITE_RATE: z.coerce.number().int().positive().default(500),
  SEARCH_MAX_PAGES: z.coerce.number().int().positive().default(20),
  RECOMPUTE_PORT: z.coerce.number().int().positive().default(4176),
});

function issueLines(error: z.ZodError): string[] {
  return error.issues.map((issue) => `${issue.path.join('.') || '(root)'}: ${issue.message}`);
}

function loadChainsFile(): { [chainId: string]: z.infer<typeof chainEntrySchema> } {
  const raw = readFileSync(new URL('../config/chains.json', import.meta.url), 'utf8');
  const parsed = chainsFileSchema.safeParse(JSON.parse(raw));
  if (!parsed.success) {
    throw new ConfigError('config/chains.json failed validation', issueLines(parsed.error));
  }
  const mismatched = Object.entries(parsed.data.chains).filter(
    ([key, entry]) => Number(key) !== entry.chainId,
  );
  if (mismatched.length > 0) {
    throw new ConfigError(
      'config/chains.json key/chainId mismatch',
      mismatched.map(([key, entry]) => `key ${key} vs chainId ${entry.chainId}`),
    );
  }
  return parsed.data.chains;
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

  return {
    databaseUrl: parsedEnv.data.DATABASE_URL,
    recomputeToken: parsedEnv.data.RECOMPUTE_TOKEN,
    chains,
    subgraphUrls,
    priceLaneMs: parsedEnv.data.PRICE_LANE_MS,
    writeRate: parsedEnv.data.WRITE_RATE,
    searchMaxPages: parsedEnv.data.SEARCH_MAX_PAGES,
    recomputePort: parsedEnv.data.RECOMPUTE_PORT,
  };
}
