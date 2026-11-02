-- Up migration
-- Verse-level scalars (identity + aggregated totals) moved off verse_metrics:
-- the same value was copied to every landed-chain row, so a verse-level write
-- cost N row versions and could not be ordered across chains. verse_totals
-- holds exactly one row per verse; verse_metrics keeps only values that are
-- genuinely per chain.
--
-- size_uasset is the exception worth calling out: the old column was the
-- current chain's genesis+leverage (a per-chain value). Its verse-level
-- replacement here is the sum over every stored chain row, which is what the
-- site's cross-chain "size" ranking needs.
CREATE TABLE verse_totals (
  verse_id           numeric(78,0) PRIMARY KEY,
  raise_asset        text          NOT NULL,
  flash_genesis      boolean       NOT NULL DEFAULT false,
  landed_chain_ids   integer[]     NOT NULL DEFAULT '{}',
  market_cap_uasset  numeric(78,0),
  size_uasset        numeric(78,0) NOT NULL DEFAULT 0,
  omni_raised        numeric(78,0),
  omni_holders       integer,
  omni_supply        numeric(78,0),
  volume_uasset_24h  numeric(78,0),
  staking_apr        numeric(20,6),
  treasury_assets    jsonb         NOT NULL DEFAULT '{}'::jsonb,
  treasury_usd       numeric(38,6),
  omni_complete      boolean       NOT NULL DEFAULT false,
  omni_as_of         timestamptz,
  updated_at         timestamptz   NOT NULL DEFAULT now()
);

-- Site ranking indexes: the raise_asset prefix is the per-asset tab, and the
-- trailing verse_id keeps keyset pagination stable. Nullable keys are partial
-- so verses without a verified value never occupy the index.
CREATE INDEX verse_totals_market_cap ON verse_totals (raise_asset, market_cap_uasset DESC, verse_id DESC)
  WHERE market_cap_uasset IS NOT NULL;
CREATE INDEX verse_totals_size ON verse_totals (raise_asset, size_uasset DESC, verse_id DESC);
CREATE INDEX verse_totals_volume ON verse_totals (raise_asset, volume_uasset_24h DESC, verse_id DESC)
  WHERE volume_uasset_24h IS NOT NULL;
CREATE INDEX verse_totals_holders ON verse_totals (omni_holders DESC, verse_id DESC);
CREATE INDEX verse_totals_apr ON verse_totals (staking_apr DESC, verse_id DESC);
CREATE INDEX verse_totals_treasury ON verse_totals (treasury_usd DESC, verse_id DESC)
  WHERE treasury_usd IS NOT NULL;

-- Backfill. Verse-level columns are identical on every row by construction;
-- raise_asset / flash_genesis / market_cap_uasset are verified here instead of
-- silently taking the first row. Inconsistency is reported with RAISE WARNING
-- (and the deterministic max/bool_or is stored) so operators can audit the
-- anomalous verses rather than losing the signal. landed_chain_ids is a union.
DO $$
DECLARE
  bad_raise bigint;
  bad_flash bigint;
  bad_mc bigint;
BEGIN
  SELECT count(*) INTO bad_raise FROM (
    SELECT verse_id FROM verse_metrics GROUP BY verse_id
    HAVING count(DISTINCT raise_asset) > 1
  ) x;
  SELECT count(*) INTO bad_flash FROM (
    SELECT verse_id FROM verse_metrics GROUP BY verse_id
    HAVING count(DISTINCT flash_genesis) > 1
  ) x;
  SELECT count(*) INTO bad_mc FROM (
    SELECT verse_id FROM verse_metrics GROUP BY verse_id
    HAVING count(DISTINCT market_cap_uasset) > 1
  ) x;
  IF bad_raise > 0 THEN
    RAISE WARNING 'verse_totals backfill: % verse(s) have inconsistent raise_asset (using max)', bad_raise;
  END IF;
  IF bad_flash > 0 THEN
    RAISE WARNING 'verse_totals backfill: % verse(s) have inconsistent flash_genesis (using bool_or)', bad_flash;
  END IF;
  IF bad_mc > 0 THEN
    RAISE WARNING 'verse_totals backfill: % verse(s) have inconsistent market_cap_uasset (using max)', bad_mc;
  END IF;
END $$;

WITH landed AS (
  SELECT verse_id, array_agg(DISTINCT chain ORDER BY chain) AS ids
  FROM verse_metrics m
  CROSS JOIN LATERAL unnest(m.landed_chain_ids) AS chain
  GROUP BY verse_id
)
INSERT INTO verse_totals (
  verse_id, raise_asset, flash_genesis, landed_chain_ids,
  market_cap_uasset, size_uasset, omni_raised, omni_holders, omni_supply,
  volume_uasset_24h, staking_apr, treasury_assets, treasury_usd,
  omni_complete, omni_as_of, updated_at
)
SELECT
  m.verse_id,
  -- Orphan rows written outside the lanes have no identity left to recover;
  -- '' is the explicit unknown sentinel (all lane-written rows carry a symbol).
  COALESCE(max(m.raise_asset), ''),
  bool_or(m.flash_genesis),
  COALESCE(landed.ids, '{}'::int[]),
  max(m.market_cap_uasset),
  sum(m.size_uasset),
  max(m.omni_raised),
  max(m.omni_holders),
  max(m.omni_supply),
  max(m.volume_uasset_24h),
  max(m.staking_apr),
  max(m.treasury_assets::text)::jsonb,
  max(m.treasury_usd),
  bool_or(m.omni_complete),
  min(m.omni_as_of),
  max(m.updated_at)
FROM verse_metrics m
LEFT JOIN landed ON landed.verse_id = m.verse_id
GROUP BY m.verse_id, landed.ids;

-- Drop the now-duplicated columns (and every index that depended on them).
ALTER TABLE verse_metrics
  DROP COLUMN raise_asset,
  DROP COLUMN flash_genesis,
  DROP COLUMN landed_chain_ids,
  DROP COLUMN size_uasset,
  DROP COLUMN market_cap_uasset,
  DROP COLUMN omni_raised,
  DROP COLUMN omni_holders,
  DROP COLUMN omni_supply,
  DROP COLUMN volume_uasset_24h,
  DROP COLUMN staking_apr,
  DROP COLUMN treasury_assets,
  DROP COLUMN treasury_usd,
  DROP COLUMN omni_complete,
  DROP COLUMN omni_as_of;

-- Down migration
ALTER TABLE verse_metrics
  ADD COLUMN raise_asset text,
  ADD COLUMN flash_genesis boolean NOT NULL DEFAULT false,
  ADD COLUMN landed_chain_ids integer[] NOT NULL DEFAULT '{}',
  ADD COLUMN size_uasset numeric(78,0) NOT NULL DEFAULT 0,
  ADD COLUMN market_cap_uasset numeric(78,0),
  ADD COLUMN omni_raised numeric(78,0),
  ADD COLUMN omni_holders integer,
  ADD COLUMN omni_supply numeric(78,0),
  ADD COLUMN volume_uasset_24h numeric(78,0),
  ADD COLUMN staking_apr numeric(20,6),
  ADD COLUMN treasury_assets jsonb NOT NULL DEFAULT '{}'::jsonb,
  ADD COLUMN treasury_usd numeric(38,6),
  ADD COLUMN omni_complete boolean NOT NULL DEFAULT false,
  ADD COLUMN omni_as_of timestamptz;

UPDATE verse_metrics m
SET raise_asset = t.raise_asset,
    flash_genesis = t.flash_genesis,
    landed_chain_ids = t.landed_chain_ids,
    -- The per-chain value is exactly the row's own legs; the verse sum in
    -- verse_totals cannot be split back into rows.
    size_uasset = m.genesis_raised + m.leverage_interest,
    market_cap_uasset = t.market_cap_uasset,
    omni_raised = t.omni_raised,
    omni_holders = t.omni_holders,
    omni_supply = t.omni_supply,
    volume_uasset_24h = t.volume_uasset_24h,
    staking_apr = t.staking_apr,
    treasury_assets = t.treasury_assets,
    treasury_usd = t.treasury_usd,
    omni_complete = t.omni_complete,
    omni_as_of = t.omni_as_of
FROM verse_totals t
WHERE t.verse_id = m.verse_id;

-- Every migrated verse has a verse_totals row, so this restores 001's NOT NULL.
-- A row inserted outside the lanes (no totals row) has no recoverable identity;
-- the column stays nullable rather than inventing a symbol.
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM verse_metrics WHERE raise_asset IS NULL) THEN
    ALTER TABLE verse_metrics ALTER COLUMN raise_asset SET NOT NULL;
  END IF;
END $$;

CREATE INDEX verse_rank_size    ON verse_metrics (chain_id, stage, raise_asset, size_uasset DESC, verse_id DESC);
CREATE INDEX verse_rank_mc      ON verse_metrics (chain_id, stage, raise_asset, market_cap_uasset DESC, verse_id DESC);
CREATE INDEX verse_rank_vol     ON verse_metrics (chain_id, stage, raise_asset, volume_uasset_24h DESC, verse_id DESC);
CREATE INDEX verse_rank_hold    ON verse_metrics (chain_id, stage, omni_holders DESC, verse_id DESC);
CREATE INDEX verse_rank_treas   ON verse_metrics (chain_id, stage, treasury_usd DESC, verse_id DESC);
CREATE INDEX verse_rank_apr     ON verse_metrics (chain_id, stage, staking_apr DESC, verse_id DESC);
CREATE INDEX verse_chain_asset  ON verse_metrics (chain_id, raise_asset, stage);

DROP TABLE verse_totals;
