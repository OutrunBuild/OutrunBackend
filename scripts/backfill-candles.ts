import { createDatabasePool } from '../src/db.ts';
import { BackfillBudgetError, runBackfill } from '../src/candles/backfill.ts';
import {
  loadCandleChainRpcs,
  loadCandleWorkerConfig,
  type ResolvedChainRpc,
} from '../src/candles/config.ts';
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
  const confirmBudget =
    args.includes('--confirm-budget') || process.env.CANDLE_BACKFILL_CONFIRM_BUDGET?.trim() === '1';
  const chainIdRaw = readFlag(args, '--chain');
  const fromRaw = readFlag(args, '--from');
  const toRaw = readFlag(args, '--to');
  const fromBlock = fromRaw === null ? undefined : BigInt(fromRaw);
  const toBlock = toRaw === null ? undefined : BigInt(toRaw);
  const chainId = chainIdRaw === null ? null : Number(chainIdRaw);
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
  const chains = loadCandleChainRpcs(env).filter(
    (chain: ResolvedChainRpc) => chainId === null || chain.chainId === chainId,
  );
  if (chains.length === 0) throw new Error('no matching chain configured');
  const pool = createDatabasePool(databaseUrl, 4);
  try {
    for (const chain of chains) {
      const rpc = createCandleRpc(chain);
      const result = await runBackfill(
        {
          pool,
          chain,
          workerConfig,
          rpc,
          logger,
          secrets,
        },
        {
          ...(fromBlock === undefined ? {} : { fromBlock }),
          ...(toBlock === undefined ? {} : { toBlock }),
          dryRun,
          confirmBudget,
        },
      );
      console.log(JSON.stringify(result));
    }
  } catch (error) {
    if (error instanceof BackfillBudgetError) {
      console.error(
        JSON.stringify({ error: 'BUDGET_CONFIRMATION_REQUIRED', budget: error.budget }),
      );
      process.exitCode = 2;
      return;
    }
    throw error;
  } finally {
    await pool.end().catch(() => {});
  }
}

main().catch((error: unknown) => {
  console.error(errorMessageOf(error));
  process.exitCode = 1;
});
