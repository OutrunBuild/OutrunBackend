const CANDIDATE_COLUMNS = `
  m.verse_id::text AS verse_id,
  m.chain_id,
  m.stage,
  t.raise_asset,
  t.landed_chain_ids,
  m.genesis_raised::text AS genesis_raised,
  m.leverage_interest::text AS leverage_interest,
  m.credit_interest::text AS credit_interest,
  m.leverage_debt::text AS leverage_debt,
  m.preorder_raised::text AS preorder_raised,
  m.local_holders,
  m.local_supply::text AS local_supply,
  m.progress_sort::text AS progress_sort,
  EXTRACT(EPOCH FROM m.ends_at)::bigint::text AS ends_at_epoch,
  EXTRACT(EPOCH FROM m.unlocks_at)::bigint::text AS unlocks_at_epoch,
  t.treasury_assets,
  t.treasury_usd::text AS treasury_usd`;

// Rotation window: the next `LIMIT` verse_ids after the persisted cursor.
// One extra row is read to distinguish "end of chain" from "exactly filled".
// ORDER BY is qualified: the output alias `verse_id` is cast to text, and an
// unqualified ORDER BY would sort the text form (lexicographic, not numeric).
// Treasury is verse-level (verse_totals); a verse with no totals row reads as
// NULL and is queued as missing.
// Exported so the plan-regression test can EXPLAIN the exact production SQL.
export const ROTATION_SQL = `
  SELECT ${CANDIDATE_COLUMNS},
         (m.updated_at < now() - ($4::bigint * interval '1 millisecond')) AS dormant
  FROM verse_metrics m
  LEFT JOIN verse_totals t ON t.verse_id = m.verse_id
  WHERE m.chain_id = $1 AND m.verse_id >= $2::numeric
  ORDER BY m.verse_id
  LIMIT $3`;

// Omni backfill channel: rows whose verse-level sum was never written while
// every landed sibling row exists. The sibling NOT EXISTS keeps legitimately
// incomplete verses (a landed chain has no row yet) out of the queue. The
// omni_supply arm compares against the same readable-chain sum the structure
// lane writes (SUM ignores a chain without a supply, exactly like the lane):
// it covers never-written sums and sums left stale after the daily re-read or
// a structure repair moved a chain's supply.
export const OMNI_PENDING_SQL = `
  SELECT m.verse_id::text AS verse_id
  FROM verse_metrics m
  LEFT JOIN verse_totals t ON t.verse_id = m.verse_id
  WHERE m.chain_id = $1
    AND m.verse_id >= $2::numeric
    AND (
      COALESCE(t.omni_complete, false) = false
      OR t.omni_raised IS NULL
      OR t.omni_supply IS DISTINCT FROM (
        SELECT SUM(sibling.local_supply) FROM verse_metrics sibling
        WHERE sibling.verse_id = m.verse_id
          AND sibling.chain_id = ANY(t.landed_chain_ids)
      )
    )
    AND NOT EXISTS (
      SELECT 1
      FROM unnest(t.landed_chain_ids) AS landed(chain_id)
      WHERE NOT EXISTS (
        SELECT 1 FROM verse_metrics sibling
        WHERE sibling.verse_id = m.verse_id AND sibling.chain_id = landed.chain_id
      )
    )
  ORDER BY m.verse_id
  LIMIT $3`;

// Landed-set integrity probe: the stored landed set must equal, in both
// directions, the chain ids that actually hold rows. A request-only id that
// never landed permanently nulls omni and market cap; a chain the set lost
// under-counts both forever. The omni queue above cannot see either shape, so
// detection lives here. Read-only by design: a non-zero count is an operator
// alarm, never a lane write.
export const LANDED_DIVERGENT_SQL = `
  SELECT count(*)::int AS divergent
  FROM verse_totals t
  LEFT JOIN (
    SELECT m.verse_id, array_agg(m.chain_id ORDER BY m.chain_id) AS chain_ids
    FROM verse_metrics m
    GROUP BY m.verse_id
  ) agg ON agg.verse_id = t.verse_id
  WHERE t.landed_chain_ids IS DISTINCT FROM COALESCE(agg.chain_ids, '{}'::int[])`;

// Exported for the plan-regression test: the cursor always exists (-1 starts
// before every non-negative verse id), so the PK range is usable on page one.
// ORDER BY is qualified for the same reason as ROTATION_SQL. Scope: sealed rows
// only — their share moves with OFT transfers. A row without any supply is
// caught by the comparison rotation (`diffStructure`) and repaired by the
// structure lane, whatever its stage.
export const SUPPLY_PAGE_SQL = `
  SELECT verse_id::text AS verse_id, local_supply::text AS local_supply
  FROM verse_metrics
  WHERE chain_id = $1
    AND stage IN ('locked', 'unlocked')
    AND verse_id > $2::numeric
  ORDER BY verse_metrics.verse_id
  LIMIT $3`;

// The state read doubles as the self-gate: `recent` is computed by Postgres so
// the app clock cannot disagree with the stored beat. It measures from the
// round-start row, not the report's completion, so a round that finishes after
// the tick boundary cannot push the next daily run to 48h.
export const PREVIOUS_STATE_SQL = `
  SELECT report.note,
         COALESCE(
           $3::bigint > 0 AND start.beat_at > now() - ($3::bigint * interval '1 millisecond'),
           false
         ) AS recent
  FROM (SELECT beat_at FROM service_heartbeat WHERE id = $2) AS start
  FULL OUTER JOIN (SELECT note FROM service_heartbeat WHERE id = $1) AS report ON TRUE`;

// Missing-row insert: the structure lane's first-sight structural columns for
// the chain row, plus the verse-level identity row in verse_totals. A
// concurrent structure write wins; this lane never overwrites a row that
// appeared between the existence check and here.
export const INSERT_MISSING_SQL = `
  INSERT INTO verse_metrics (
    verse_id, chain_id, stage, created_at,
    genesis_raised, leverage_interest, credit_interest, leverage_debt, preorder_raised, local_holders, local_supply,
    progress_sort, ends_at, unlocks_at, updated_at)
  VALUES (
    $1::numeric, $2, $3, to_timestamp($4::double precision),
    $5::numeric, $6::numeric, $13::numeric, $12::numeric, $7::numeric, $8, NULL,
    $9::numeric, to_timestamp($10::double precision),
    to_timestamp($11::double precision), now())
  ON CONFLICT (verse_id, chain_id) DO NOTHING`;

// landed_chain_ids is derived from stored rows (the chain row above was just
// inserted), never from the Graph's omnichainIds: the request set is not
// landing evidence, and a requested chain that never landed must not enter
// the set.
export const INSERT_MISSING_TOTALS_SQL = `
  INSERT INTO verse_totals (
    verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset, updated_at)
  VALUES (
    $1::numeric, $2, $3,
    (SELECT COALESCE(ARRAY(SELECT chain_id FROM verse_metrics
                           WHERE verse_id = $1::numeric ORDER BY chain_id), '{}'::int[])),
    (SELECT COALESCE(SUM(genesis_raised + leverage_interest), 0)
     FROM verse_metrics WHERE verse_id = $1::numeric), now())
  ON CONFLICT (verse_id) DO NOTHING`;
