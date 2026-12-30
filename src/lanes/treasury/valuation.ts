import { createHash } from 'node:crypto';

import type { Pool } from 'pg';

import { chunked } from '../../chunk.ts';
import { canRetryPerRow, queryWithRetry as query } from '../../db.ts';
import type { TreasuryPriceSnapshot } from '../../metrics/treasury-assets.ts';

export const TREASURY_WRITE_BATCH_ROWS = 100;

import { MIN_BUDGET_PER_SECOND } from './constants.ts';

/**
 * One statement, one row: the verse's treasury values are written to its single
 * verse_totals row. The row itself is created by the structure/backfill identity
 * upsert (raise_asset is NOT NULL and only they know it), so a missing row
 * degrades to a no-op and is reported as not-written for a retry.
 *
 * `readAt` is the DB clock captured before the balance read it produced. The
 * stored `treasury_as_of` is the write-side version guard: a snapshot may only
 * overwrite one whose read was older, so a slow backfill can never clobber a
 * fresher live read. A skipped write is reported
 * as `superseded` — the stored state is at least as fresh as this read, so the
 * caller's settle still counts as done. The guard and the existence probe share
 * one statement snapshot, so `written`/`superseded`/`no-row` are attributed
 * atomically even when the identity row lands mid-flight.
 */
export async function writeTreasury(
  pool: Pool,
  verseId: bigint,
  assets: Record<string, string>,
  usd: string | null,
  readAt: string,
): Promise<{ written: boolean; superseded: boolean }> {
  const result = await query<{ present: boolean; written: boolean }>(
    pool,
    `WITH settle AS (
       UPDATE verse_totals
       SET treasury_assets = $2::jsonb,
           treasury_usd = $3::numeric,
           treasury_as_of = $4::timestamptz,
           updated_at = now()
       WHERE verse_id = $1::numeric
         AND (treasury_as_of IS NULL OR treasury_as_of < $4::timestamptz)
       RETURNING 1 AS settled
     )
     SELECT EXISTS (SELECT 1 FROM settle) AS written,
            EXISTS (SELECT 1 FROM verse_totals WHERE verse_id = $1::numeric) AS present`,
    [verseId.toString(), JSON.stringify(assets), usd, readAt],
  );
  const written = result.rows[0]?.written === true;
  const present = result.rows[0]?.present === true;
  if (written) return { written: true, superseded: false };
  // Nothing settled: the identity row either does not exist yet (retry once the
  // structure lane creates it) or holds a newer snapshot than this read. The
  // probe reads the same statement snapshot, so the two outcomes are exact —
  // no window for a concurrent identity insert to be misread as superseded.
  return present ? { written: true, superseded: true } : { written: false, superseded: false };
}

export type TreasuryWriteItem = {
  verseId: bigint;
  assets: Record<string, string>;
  usd: string | null;
  readAt: string;
};

type TreasuryWriteOutcome = { written: boolean; superseded: boolean };

type TreasuryWriteOutcomeMap = Map<string, TreasuryWriteOutcome>;

export async function writeTreasuryBatch(
  pool: Pool,
  items: readonly TreasuryWriteItem[],
): Promise<TreasuryWriteOutcomeMap> {
  const outcomes: TreasuryWriteOutcomeMap = new Map();
  if (items.length === 0) return outcomes;

  for (const rawChunk of chunked(items, TREASURY_WRITE_BATCH_ROWS)) {
    const chunk = [...rawChunk].sort((a, b) =>
      a.verseId < b.verseId ? -1 : a.verseId > b.verseId ? 1 : 0,
    );
    if (chunk.length === 1) {
      const item = chunk[0]!;
      outcomes.set(
        item.verseId.toString(),
        await writeTreasury(pool, item.verseId, item.assets, item.usd, item.readAt),
      );
      continue;
    }
    try {
      const result = await query<{ verse_id: string; written: boolean; present: boolean }>(
        pool,
        `WITH input AS (
           SELECT verse_id, assets, usd, read_at
           FROM unnest($1::numeric[], $2::jsonb[], $3::numeric[], $4::timestamptz[])
             AS v(verse_id, assets, usd, read_at)
         ),
         locked AS (
           SELECT t.verse_id
           FROM verse_totals t
           WHERE t.verse_id = ANY($1::numeric[])
           ORDER BY t.verse_id ASC
           FOR NO KEY UPDATE
         ),
         settled AS (
           UPDATE verse_totals t
           SET treasury_assets = i.assets,
               treasury_usd = i.usd,
               treasury_as_of = i.read_at,
               updated_at = now()
           FROM input i
           JOIN locked l ON l.verse_id = i.verse_id
           WHERE t.verse_id = i.verse_id
             AND (t.treasury_as_of IS NULL OR t.treasury_as_of < i.read_at)
           RETURNING t.verse_id::text AS verse_id
         )
         SELECT i.verse_id::text AS verse_id,
                EXISTS (SELECT 1 FROM settled s WHERE s.verse_id = i.verse_id::text) AS written,
                EXISTS (SELECT 1 FROM verse_totals t WHERE t.verse_id = i.verse_id) AS present
         FROM input i`,
        [
          chunk.map((item) => item.verseId.toString()),
          chunk.map((item) => JSON.stringify(item.assets)),
          chunk.map((item) => item.usd),
          chunk.map((item) => item.readAt),
        ],
      );
      for (const row of result.rows) {
        if (row.written) {
          outcomes.set(row.verse_id, { written: true, superseded: false });
        } else {
          outcomes.set(
            row.verse_id,
            row.present
              ? { written: true, superseded: true }
              : { written: false, superseded: false },
          );
        }
      }
    } catch (error) {
      if (!canRetryPerRow(error)) throw error;
      for (const item of chunk) {
        try {
          outcomes.set(
            item.verseId.toString(),
            await writeTreasury(pool, item.verseId, item.assets, item.usd, item.readAt),
          );
        } catch (error) {
          if (!canRetryPerRow(error)) throw error;
          outcomes.set(item.verseId.toString(), { written: false, superseded: false });
        }
      }
    }
  }
  return outcomes;
}

/**
 * Stable identity of the price snapshot: every chain's two feed values in a
 * fixed order. Hashing the raw snapshot (not each verse's resolved price) keeps
 * the check independent of which verses were landed when the pass ran.
 */
export function treasuryPriceHash(prices: TreasuryPriceSnapshot): string {
  const chains = Object.keys(prices)
    .map(Number)
    .sort((a, b) => a - b);
  const canonical = chains
    .map((chainId) => {
      const feeds = prices[chainId];
      return `${chainId}:${feeds?.ETH?.toString() ?? '-'}:${feeds?.BNB?.toString() ?? '-'}`;
    })
    .join('|');
  return createHash('sha256').update(canonical).digest('hex');
}

/**
 * Verses refreshed per second so one full table pass takes the target cycle.
 * The floor keeps small tables cheap; the result is exact for large tables
 * (ceil, so the cycle is never longer than the target).
 */
export function treasuryBudgetPerSecond(rows: number, targetCycleSeconds: number): number {
  const cycle = Math.max(1, Math.floor(targetCycleSeconds));
  if (!Number.isFinite(rows) || rows <= 0) return MIN_BUDGET_PER_SECOND;
  return Math.max(MIN_BUDGET_PER_SECOND, Math.ceil(rows / cycle));
}

/**
 * The valuation over one rolling window, as SQL. `page` is the cursor window
 * plus one probe row so "window exhausted" is distinguishable from "exactly
 * full"; only `window_page` (at most the budget) is valued. Every money value
 * is numeric: balances are base-unit integers, prices are the ×1e8 feed value,
 * and `div()` truncates each asset's contribution to whole micros before the
 * SUM — exactly the BigInt `(balance * price) / (10^decimals * 100)` per-asset
 * truncation in treasuryUsdMicros. Never float.
 *
 * A held (balance > 0) whitelisted asset whose family has no positive price
 * makes the whole verse NULL; it is never silently dropped from the sum.
 */
const VALUATION_WINDOW_CTES = `
  WITH page AS (
    SELECT verse_id, treasury_assets, treasury_as_of, landed_chain_ids
    FROM verse_totals
    WHERE verse_id >= $3::numeric
    ORDER BY verse_id
    LIMIT ($4::bigint + 1)
  ),
  window_page AS (
    SELECT verse_id, treasury_assets, treasury_as_of, landed_chain_ids
    FROM page ORDER BY verse_id LIMIT $4::bigint
  ),
  candidate_verses AS (
    SELECT w.verse_id, w.treasury_assets, w.treasury_as_of, w.landed_chain_ids
    FROM window_page w
    WHERE w.treasury_assets <> '{}'::jsonb
      AND EXISTS (SELECT 1 FROM verse_metrics m WHERE m.verse_id = w.verse_id)
  ),
  verse_rows AS (
    SELECT DISTINCT ON (m.verse_id) m.verse_id, m.chain_id, c.landed_chain_ids
    FROM verse_metrics m
    JOIN candidate_verses c ON c.verse_id = m.verse_id
    ORDER BY m.verse_id, m.chain_id
  ),
  whitelist AS (
    SELECT (chain.key)::int AS chain_id,
           (entry.value ->> 'symbol') AS symbol,
           (entry.value ->> 'decimals')::int AS decimals,
           (entry.value ->> 'family') AS family
    FROM jsonb_each($2::jsonb) AS chain(key, value)
    CROSS JOIN LATERAL jsonb_array_elements(chain.value) AS entry(value)
  ),
  prices AS (
    SELECT (chain.key)::int AS chain_id,
           (chain.value ->> 'ETH')::numeric AS eth,
           (chain.value ->> 'BNB')::numeric AS bnb
    FROM jsonb_each($1::jsonb) AS chain(key, value)
  ),
  verse_chains AS (
    SELECT DISTINCT vr.verse_id, landed.chain_id
    FROM verse_rows vr
    CROSS JOIN LATERAL unnest(ARRAY[vr.chain_id] || vr.landed_chain_ids) AS landed(chain_id)
  ),
  verse_assets AS (
    SELECT DISTINCT vc.verse_id, w.symbol, w.decimals, w.family
    FROM verse_chains vc
    JOIN whitelist w ON w.chain_id = vc.chain_id
  ),
  resolved_prices AS (
    SELECT vc.verse_id,
           w.symbol,
           (ARRAY_AGG(p.eth ORDER BY vc.chain_id) FILTER (WHERE p.eth > 0))[1] AS eth_price8,
           (ARRAY_AGG(p.bnb ORDER BY vc.chain_id) FILTER (WHERE p.bnb > 0))[1] AS bnb_price8
    FROM verse_chains vc
    JOIN whitelist w ON w.chain_id = vc.chain_id
    JOIN prices p ON p.chain_id = vc.chain_id
    GROUP BY vc.verse_id, w.symbol
  ),
  symbol_prices AS (
    SELECT va.verse_id, va.symbol, va.decimals,
           CASE
             WHEN va.family IN ('uusd', 'stable') THEN 100000000::numeric
             WHEN va.decimals IS NULL THEN NULL
             WHEN va.family = 'native' THEN rp.eth_price8
             ELSE rp.bnb_price8
           END AS price8
    FROM verse_assets va
    LEFT JOIN resolved_prices rp
      ON rp.verse_id = va.verse_id AND rp.symbol = va.symbol
  ),
  -- A stored symbol absent from every landed chain's whitelist is not counted;
  -- it remains in treasury_assets for audit. Only a whitelisted asset without
  -- a positive price makes the verse value NULL.
  holdings AS (
    SELECT c.verse_id, e.key AS symbol, (e.value #>> '{}') AS raw,
           (jsonb_typeof(e.value) = 'string' AND (e.value #>> '{}') ~ '^[0-9]+$') AS valid
    FROM candidate_verses c
    CROSS JOIN LATERAL jsonb_each(
      CASE WHEN jsonb_typeof(c.treasury_assets) = 'object'
           THEN c.treasury_assets ELSE '{}'::jsonb END
    ) AS e
  ),
  corrupt AS (
    SELECT DISTINCT verse_id FROM holdings WHERE NOT valid
    UNION
    SELECT verse_id FROM candidate_verses WHERE jsonb_typeof(treasury_assets) <> 'object'
  ),
  valued AS (
    SELECT h.verse_id,
           SUM(div((h.raw)::numeric * sp.price8,
                   power(10::numeric, sp.decimals) * 100)) AS usd_micros,
           count(*) FILTER (
             WHERE sp.price8 IS NULL OR sp.decimals IS NULL
           ) AS unpriced
    FROM holdings h
    JOIN symbol_prices sp ON sp.verse_id = h.verse_id AND sp.symbol = h.symbol
    WHERE h.valid AND (h.raw)::numeric > 0
    GROUP BY h.verse_id
  )`;

/**
 * The whole pass over one window: value, threshold, write, and the stats the
 * caller needs, from one CTE set in one statement. A separate stats statement
 * would re-plan, re-execute the whole valuation prefix (page scan, candidate
 * probing, price expansion, holdings unpacking) and pay its own JIT
 * compilation just to read five aggregates back.
 *
 * A verse that already holds the exact value (including NULL) is not rewritten;
 * a NULL transition (unpriced asset appeared/disappeared) always is.
 * `candidates` counts verses with a stored snapshot in the window, and
 * `has_more` tells the caller whether the cursor advances or wraps. `written`
 * is the write's RETURNING count: the top level is a SELECT, so the driver's
 * rowCount does not carry it.
 */
export const TREASURY_PASS_SQL = `${VALUATION_WINDOW_CTES},
  valuation AS (
    SELECT c.verse_id,
           c.treasury_as_of AS assets_as_of,
           CASE
             WHEN corrupt_verses.verse_id IS NOT NULL THEN NULL
             WHEN COALESCE(v.unpriced, 0) > 0 THEN NULL
             ELSE COALESCE(v.usd_micros, 0) / 1000000
           END AS usd,
           (corrupt_verses.verse_id IS NOT NULL) AS corrupt
    FROM candidate_verses c
    LEFT JOIN valued v ON v.verse_id = c.verse_id
    LEFT JOIN corrupt corrupt_verses ON corrupt_verses.verse_id = c.verse_id
  ),
  upd AS (
    UPDATE verse_totals t
    SET treasury_usd = v.usd,
        updated_at = now()
    FROM valuation v
    WHERE t.verse_id = v.verse_id
      AND NOT v.corrupt
      -- The valuation used the assets snapshot this statement reads. Re-check
      -- the row's snapshot version at write time: a balance read that committed
      -- after the snapshot (even one that started before it) must win, so the
      -- new assets are never paired with this pass's older valuation. The
      -- $6 stamp additionally leaves a snapshot read after this pass started
      -- to the next pass.
      AND t.treasury_as_of IS NOT DISTINCT FROM v.assets_as_of
      AND (t.treasury_as_of IS NULL OR t.treasury_as_of < $6::timestamptz)
      AND (
        (v.usd IS NULL AND t.treasury_usd IS NOT NULL)
        OR (
          v.usd IS NOT NULL
          AND (
            t.treasury_usd IS NULL
            OR abs(v.usd - t.treasury_usd) * 10000 > t.treasury_usd * $5::numeric
          )
        )
      )
    RETURNING 1
  )
  SELECT
    (SELECT count(*)::text FROM window_page) AS window_rows,
    (SELECT max(verse_id)::text FROM window_page) AS last_verse_id,
    ((SELECT count(*) FROM page) > $4::bigint) AS has_more,
    (SELECT count(*)::text FROM candidate_verses) AS candidates,
    COALESCE((
      SELECT jsonb_object_agg(held.symbol, held.n)
      FROM (
        SELECT h.symbol, count(*) AS n
        FROM holdings h
        JOIN symbol_prices sp ON sp.verse_id = h.verse_id AND sp.symbol = h.symbol
        WHERE h.valid AND (h.raw)::numeric > 0
          AND (sp.price8 IS NULL OR sp.decimals IS NULL)
        GROUP BY h.symbol
      ) AS held
    ), '{}'::jsonb) AS unpriced,
    (SELECT count(*)::text FROM upd) AS written`;
