import { queryWithRetry as query } from '../../db.ts';

import { THRESHOLD_BATCH_ROWS } from './constants.ts';
import type { RoundContext } from './types.ts';
import { errorMessageOf as errorMessage } from '../../redact.ts';

const PROGRESS_BATCH_IDS_SQL = `
  SELECT m.verse_id
  FROM verse_metrics m
  JOIN verse_totals t ON t.verse_id = m.verse_id
  WHERE m.chain_id = $1 AND t.raise_asset = $2 AND m.verse_id > $3::numeric
  ORDER BY m.verse_id
  LIMIT $4`;

const PROGRESS_BATCH_WRITE_SQL = `
  UPDATE verse_metrics m
  SET progress_sort = CASE
        WHEN $3::numeric <= 0 THEN NULL
        ELSE GREATEST(
          LEAST(
            trunc(
              (((m.genesis_raised + m.leverage_interest - m.credit_interest) * 100000000
                - ((m.genesis_raised + m.leverage_interest - m.credit_interest) * 100000000) % $3::numeric)
               / $3::numeric) / 1000000, 6),
            999999999999.999999),
          -999999999999.999999)
      END,
      updated_at = now()
  WHERE m.chain_id = $1 AND m.verse_id = ANY($2::numeric[])`;

/** threshold_state sync: read the 9 combos, batch-refresh progress on change. */
export async function syncThresholds(ctx: RoundContext): Promise<void> {
  const pool = ctx.deps.pool;
  const storedRows = await query<{
    chain_id: number;
    u_asset: string;
    min_total_fund: string | null;
  }>(pool, 'SELECT chain_id, u_asset, min_total_fund FROM threshold_state', []);
  const stored = new Map(
    storedRows.rows.map((row) => [`${row.chain_id}:${row.u_asset}`, row.min_total_fund]),
  );

  for (const chainId of ctx.chains) {
    // Thresholds come from the launcher over RPC, but the batch update they
    // drive writes this chain's rows: leave the chain alone while its indexer
    // is unready, like every other per-chain step.
    if (ctx.notReady.has(chainId)) continue;
    ctx.deps.signal?.throwIfAborted();
    let observedByAddress: Map<string, bigint | null>;
    try {
      observedByAddress = await ctx.deps.ports.readThresholds(chainId);
    } catch (error) {
      if (ctx.deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      ctx.log.warn(
        { chainId, error: errorMessage(error) },
        'threshold multicall failed; threshold_state untouched, verse progress keeps stored values',
      );
      // The marker is the last applied value for this chain. Reusing it keeps
      // this round's scan/drain consistent with the rows already on disk; the
      // next successful read applies any real change.
      const applied = new Map<string, bigint>();
      const prefix = `${chainId}:`;
      for (const [key, storedValue] of stored) {
        if (!key.startsWith(prefix) || storedValue === null) continue;
        applied.set(key.slice(prefix.length), BigInt(storedValue));
      }
      ctx.thresholds.set(chainId, applied);
      continue;
    }
    // The RPC port keys by uAsset address (what the contract call takes); the
    // stored column and the progress batch both live in the symbol domain.
    const observed = new Map<string, bigint | null>();
    for (const [address, value] of observedByAddress) {
      const symbol = ctx.raiseAssetOf(chainId, address);
      if (symbol === null) continue;
      observed.set(symbol, value);
    }
    ctx.thresholds.set(chainId, observed);
    for (const [asset, value] of observed) {
      if (value === null) continue; // combo read failed — no change conclusion
      if (stored.get(`${chainId}:${asset}`) === value.toString()) continue;
      try {
        // Pending: the marker is absent while the rows are rewritten, so a
        // failure or crash — or an owner reverting the threshold — always makes
        // the next round retry instead of trusting a stale "synced" value.
        await query(pool, 'DELETE FROM threshold_state WHERE chain_id = $1 AND u_asset = $2', [
          chainId,
          asset,
        ]);
        let cursor = '-1';
        for (;;) {
          ctx.deps.signal?.throwIfAborted();
          const page = await query<{ verse_id: string }>(pool, PROGRESS_BATCH_IDS_SQL, [
            chainId,
            asset,
            cursor,
            THRESHOLD_BATCH_ROWS,
          ]);
          if (page.rows.length === 0) break;
          const ids = page.rows.map((row) => row.verse_id);
          // Pace before the write: charging a whole page after it would let the
          // statement burst past the shared write budget.
          await ctx.pacer.pace(ids.length, ctx.deps.signal);
          await query(pool, PROGRESS_BATCH_WRITE_SQL, [chainId, ids, value.toString()]);
          cursor = ids[ids.length - 1]!;
        }
        await query(
          pool,
          `INSERT INTO threshold_state (chain_id, u_asset, min_total_fund, observed_at)
           VALUES ($1, $2, $3::numeric, now())
           ON CONFLICT (chain_id, u_asset)
           DO UPDATE SET min_total_fund = EXCLUDED.min_total_fund, observed_at = now()`,
          [chainId, asset, value.toString()],
        );
      } catch (error) {
        if (ctx.deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
        // Leave this combo unsynced for the next round. One combo's DB failure
        // must not skip the other combos, the dirty drain, or the scan.
        ctx.log.error(
          { chainId, asset, error: errorMessage(error) },
          'threshold change batch failed; threshold_state left unsynced for retry',
        );
      }
    }
  }
}
