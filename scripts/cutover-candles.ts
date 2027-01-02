import { createDatabasePool } from '../src/db.ts';
import { runCutover } from '../src/candles/cutover.ts';
import { loadCandleChainRpcs, loadCandleWorkerConfig } from '../src/candles/config.ts';
import { createCandleRpc } from '../src/candles/rpc.ts';
import { logger } from '../src/logger.ts';
import { errorMessageOf } from '../src/redact.ts';

function readFlag(args: string[], name: string): string | null {
  const index = args.indexOf(name);
  if (index < 0) return null;
  const value = args[index + 1];
  if (value === undefined || value.startsWith('--')) return null;
  return value;
}

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  const dryRun = args.includes('--dry-run');
  const chainRaw = readFlag(args, '--chain');
  const blockRaw = readFlag(args, '--cutover-block');
  const env = process.env;
  const databaseUrl = env.DATABASE_URL?.trim();
  if (databaseUrl === undefined || databaseUrl.length === 0) {
    throw new Error('DATABASE_URL is required');
  }
  const secrets = Object.entries(env)
    .filter(
      ([key, value]) =>
        typeof value === 'string' &&
        value.length > 0 &&
        (key.endsWith('_TOKEN') || key.startsWith('RPC_URL_') || key.startsWith('WS_RPC_URL_')),
    )
    .map(([, value]) => value as string);
  const workerConfig = loadCandleWorkerConfig(env);
  const chains = loadCandleChainRpcs(env);
  const selectedChains =
    chainRaw === null ? chains : chains.filter((chain) => chain.chainId === Number(chainRaw));
  if (selectedChains.length === 0) throw new Error('no matching chain configured');
  const pool = createDatabasePool(databaseUrl, 4);
  try {
    const results = await runCutover(
      {
        pool,
        chains,
        workerConfig,
        rpcFactory: (chain) => createCandleRpc(chain),
        logger,
        secrets,
      },
      {
        chainIds: selectedChains.map((chain) => chain.chainId),
        ...(blockRaw === null ? {} : { cutoverBlock: BigInt(blockRaw) }),
        dryRun,
      },
    );
    console.log(JSON.stringify({ command: 'cutover-candles', dryRun, results }));
  } finally {
    await pool.end().catch(() => {});
  }
}

main().catch((error: unknown) => {
  console.error(errorMessageOf(error));
  process.exitCode = 1;
});
