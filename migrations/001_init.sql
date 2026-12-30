-- Up migration
-- Complete baseline schema for a fresh Outrun Backend database.
-- Once a shared environment starts retaining data, append new numbered
-- migrations instead of rewriting this baseline.

-- ---------------------------------------------------------------------------
-- Metrics and ingestion
-- ---------------------------------------------------------------------------

CREATE TABLE verse_metrics (
  verse_id                   numeric(78,0) NOT NULL,
  chain_id                   integer       NOT NULL,
  stage                      text          NOT NULL,
  created_at                 timestamptz,
  genesis_raised             numeric(78,0) NOT NULL DEFAULT 0,
  leverage_interest          numeric(78,0) NOT NULL DEFAULT 0,
  preorder_raised            numeric(78,0) NOT NULL DEFAULT 0,
  local_supply               numeric(78,0),
  local_holders              integer,
  local_market_value_uasset  numeric(78,0),
  progress_sort              numeric(18,6),
  chain_market_cap_uasset    numeric(78,0),
  ends_at                    timestamptz,
  unlocks_at                 timestamptz,
  updated_at                 timestamptz   NOT NULL DEFAULT now(),
  leverage_debt              numeric(78,0),
  credit_interest            numeric(78,0) NOT NULL DEFAULT 0,
  PRIMARY KEY (verse_id, chain_id)
) WITH (
  autovacuum_vacuum_scale_factor = 0.02,
  autovacuum_vacuum_threshold = 1000,
  autovacuum_analyze_scale_factor = 0.01
);

CREATE INDEX verse_rank_prog
  ON verse_metrics (chain_id, stage, progress_sort DESC, verse_id DESC);
CREATE INDEX verse_rank_created
  ON verse_metrics (chain_id, stage, created_at DESC, verse_id DESC);
CREATE INDEX verse_rank_end
  ON verse_metrics (chain_id, stage, ends_at DESC, verse_id DESC);
CREATE INDEX verse_rank_unlock
  ON verse_metrics (chain_id, stage, unlocks_at DESC, verse_id DESC);
CREATE INDEX verse_metrics_stage_verse
  ON verse_metrics (verse_id)
  WHERE stage IN ('locked', 'unlocked');

CREATE TABLE verse_totals (
  verse_id           numeric(78,0) PRIMARY KEY,
  raise_asset        text          NOT NULL,
  flash_genesis      boolean       NOT NULL DEFAULT false,
  landed_chain_ids   integer[]     NOT NULL DEFAULT '{}',
  market_cap_uasset  numeric(78,0),
  size_uasset        numeric(78,0),
  omni_raised        numeric(78,0),
  omni_holders       integer,
  omni_supply        numeric(78,0),
  volume_uasset_24h  numeric(78,0) DEFAULT 0,
  staking_apr        numeric(20,6),
  treasury_assets    jsonb         NOT NULL DEFAULT '{}'::jsonb,
  treasury_usd       numeric(38,6),
  omni_complete      boolean       NOT NULL DEFAULT false,
  omni_as_of         timestamptz,
  updated_at         timestamptz   NOT NULL DEFAULT now(),
  last_rate_at       bigint,
  apr_chain_id       integer,
  treasury_as_of     timestamptz
) WITH (
  autovacuum_vacuum_scale_factor = 0.02,
  autovacuum_vacuum_threshold = 1000,
  autovacuum_analyze_scale_factor = 0.01
);

CREATE INDEX verse_totals_market_cap
  ON verse_totals (raise_asset, market_cap_uasset DESC, verse_id DESC)
  WHERE market_cap_uasset IS NOT NULL;
CREATE INDEX verse_totals_size
  ON verse_totals (raise_asset, size_uasset DESC, verse_id DESC)
  WHERE size_uasset IS NOT NULL;
CREATE INDEX verse_totals_volume
  ON verse_totals (raise_asset, volume_uasset_24h DESC, verse_id DESC)
  WHERE volume_uasset_24h IS NOT NULL;
CREATE INDEX verse_totals_holders
  ON verse_totals (omni_holders DESC, verse_id DESC);
CREATE INDEX verse_totals_apr
  ON verse_totals (staking_apr DESC, verse_id DESC);
CREATE INDEX verse_totals_treasury
  ON verse_totals (treasury_usd DESC, verse_id DESC)
  WHERE treasury_usd IS NOT NULL;
CREATE INDEX verse_totals_decay_due
  ON verse_totals (last_rate_at)
  WHERE (staking_apr <> 0::numeric OR staking_apr IS NULL)
    AND last_rate_at IS NOT NULL;

CREATE TABLE verse_volume_hour (
  verse_id       numeric(78,0) NOT NULL,
  chain_id       integer       NOT NULL,
  hour_start     timestamptz   NOT NULL,
  volume_uasset  numeric(78,0) NOT NULL,
  PRIMARY KEY (verse_id, chain_id, hour_start)
) WITH (
  autovacuum_vacuum_scale_factor = 0.02,
  autovacuum_vacuum_threshold = 1000,
  autovacuum_analyze_scale_factor = 0.01
);

CREATE INDEX verse_volume_hour_ts ON verse_volume_hour (hour_start);

CREATE TABLE sync_state (
  chain_id              integer PRIMARY KEY,
  backfill_done         boolean       NOT NULL DEFAULT false,
  last_activity_ts      bigint        NOT NULL,
  last_activity_verse   numeric(78,0),
  scanned_through_ts    bigint        NOT NULL,
  scanned_through_block bigint        NOT NULL,
  updated_at            timestamptz   NOT NULL,
  backfill_cursor       jsonb
);

CREATE TABLE threshold_state (
  chain_id        integer NOT NULL,
  u_asset         text    NOT NULL,
  min_total_fund  numeric(78,0),
  observed_at     timestamptz NOT NULL,
  PRIMARY KEY (chain_id, u_asset)
);

CREATE TABLE dirty (
  chain_id          integer       NOT NULL,
  verse_id          numeric(78,0) NOT NULL,
  lane              text          NOT NULL,
  attempts          integer       NOT NULL DEFAULT 0,
  next_attempt_at   timestamptz   NOT NULL,
  last_error        text,
  invalidated_at    timestamptz   NOT NULL DEFAULT now(),
  PRIMARY KEY (chain_id, verse_id, lane)
);

CREATE INDEX dirty_due
  ON dirty (lane, next_attempt_at)
  WHERE attempts < 5;

CREATE TABLE service_heartbeat (
  id       text PRIMARY KEY,
  beat_at  timestamptz NOT NULL,
  note     text
);

CREATE TABLE rollup_apr_state (
  chain_id         integer PRIMARY KEY,
  changed_through  bigint,
  sweep_cursor     text,
  swept_at         bigint,
  failures         integer NOT NULL DEFAULT 0,
  bootstrapped     boolean NOT NULL DEFAULT false,
  swept_head       bigint
);

CREATE TABLE hour_bucket_state (
  chain_id      integer PRIMARY KEY,
  through_hour  bigint      NOT NULL,
  updated_at    timestamptz NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- Season 1 claim API
-- ---------------------------------------------------------------------------

CREATE TABLE claim_snapshot (
  id                bigserial PRIMARY KEY,
  environment       text          NOT NULL,
  campaign_id       numeric(78,0) NOT NULL,
  solana_pool_id    numeric(78,0) NOT NULL,
  snapshot_utc      timestamptz   NOT NULL,
  manifest_sha256   text          NOT NULL,
  review_sha256     text,
  merkle_root       text          NOT NULL,
  evm_leaf_count    integer       NOT NULL,
  evm_total_wei     numeric(78,0) NOT NULL,
  solana_count      integer       NOT NULL,
  solana_total_wei  numeric(78,0) NOT NULL,
  source_dir        text          NOT NULL,
  allocation_sha256 jsonb,
  active            boolean       NOT NULL DEFAULT false,
  approved_by       text,
  approval_ref      text,
  approved_at       timestamptz,
  created_at        timestamptz   NOT NULL DEFAULT now(),
  CONSTRAINT claim_snapshot_environment_campaign_key
    UNIQUE (environment, campaign_id),
  CONSTRAINT claim_snapshot_campaign_id_nonzero
    CHECK (campaign_id > 0)
);

CREATE TABLE claim_evm_allocation (
  environment    text          NOT NULL,
  campaign_id    numeric(78,0) NOT NULL,
  account        text          NOT NULL,
  amount_usd     text          NOT NULL,
  amount_wei     numeric(78,0) NOT NULL,
  tier           text          NOT NULL,
  primary_chain  text          NOT NULL,
  protocols      text[]        NOT NULL,
  proof          text[]        NOT NULL,
  leaf_hash      text          NOT NULL,
  CONSTRAINT claim_evm_allocation_pkey
    PRIMARY KEY (environment, campaign_id, account),
  CONSTRAINT claim_evm_allocation_amount_positive
    CHECK (amount_wei > 0)
);

CREATE TABLE claim_solana_allocation (
  environment     text          NOT NULL,
  pool_id         numeric(78,0) NOT NULL,
  solana_pubkey   bytea         NOT NULL,
  solana_address  text          NOT NULL,
  amount_usd      text          NOT NULL,
  amount_wei      numeric(78,0) NOT NULL,
  tier            text          NOT NULL,
  protocols       text[]        NOT NULL,
  voucher_id      text,
  CONSTRAINT claim_solana_allocation_pkey
    PRIMARY KEY (environment, pool_id, solana_pubkey),
  CONSTRAINT claim_solana_allocation_pubkey_len
    CHECK (octet_length(solana_pubkey) = 32),
  CONSTRAINT claim_solana_allocation_amount_positive
    CHECK (amount_wei > 0)
);

CREATE UNIQUE INDEX claim_solana_allocation_voucher_id_key
  ON claim_solana_allocation (environment, pool_id, voucher_id);

CREATE TABLE claim_chain_lock (
  environment      text          NOT NULL,
  campaign_id      numeric(78,0) NOT NULL,
  account          text          NOT NULL,
  target_chain_id  integer       NOT NULL,
  locked_at        timestamptz   NOT NULL DEFAULT now(),
  CONSTRAINT claim_chain_lock_pkey
    PRIMARY KEY (environment, campaign_id, account)
);

CREATE TABLE claim_chain_lease (
  environment      text          NOT NULL,
  campaign_id      numeric(78,0) NOT NULL,
  account          text          NOT NULL,
  target_chain_id  integer       NOT NULL,
  nonce            text          NOT NULL,
  deadline         bigint        NOT NULL,
  expires_at       timestamptz   NOT NULL,
  created_at       timestamptz   NOT NULL DEFAULT now(),
  CONSTRAINT claim_chain_lease_pkey
    PRIMARY KEY (environment, campaign_id, account)
);

CREATE TABLE claim_intent (
  id               bigserial PRIMARY KEY,
  environment      text          NOT NULL,
  action           text          NOT NULL,
  actor            text          NOT NULL,
  nonce            text          NOT NULL,
  request_hash     text          NOT NULL,
  snapshot_id      bigint        NOT NULL REFERENCES claim_snapshot(id),
  manifest_sha256  text          NOT NULL,
  deadline         bigint        NOT NULL,
  chain_id         integer,
  voucher_id       text,
  amount_wei       numeric(78,0),
  response_json    jsonb,
  created_at       timestamptz   NOT NULL DEFAULT now(),
  CONSTRAINT claim_intent_action_check
    CHECK (action IN ('merkle_authorize', 'solana_bind', 'voucher_authorize')),
  CONSTRAINT claim_intent_environment_action_actor_nonce_key
    UNIQUE (environment, action, actor, nonce)
);

CREATE INDEX claim_intent_merkle_auth_reuse_idx
  ON claim_intent (environment, actor, chain_id, deadline DESC, id DESC)
  WHERE action = 'merkle_authorize' AND response_json IS NOT NULL;

CREATE INDEX claim_intent_voucher_auth_reuse_idx
  ON claim_intent (environment, actor, chain_id, voucher_id, deadline DESC, id DESC)
  WHERE action = 'voucher_authorize' AND response_json IS NOT NULL;

CREATE TABLE claim_authorization (
  id           bigserial PRIMARY KEY,
  environment  text          NOT NULL,
  mode         text          NOT NULL,
  chain_id     integer       NOT NULL,
  account      text          NOT NULL,
  voucher_id   text,
  deadline     bigint        NOT NULL,
  signature    text          NOT NULL,
  created_at   timestamptz   NOT NULL DEFAULT now(),
  CONSTRAINT claim_authorization_mode_check
    CHECK (mode IN ('merkle_signer', 'voucher'))
);

CREATE TABLE claim_record (
  environment   text          NOT NULL,
  campaign_id   numeric(78,0) NOT NULL,
  account       text          NOT NULL,
  chain_id      integer       NOT NULL,
  amount_wei    numeric(78,0) NOT NULL,
  tx_hash       text          NOT NULL,
  block_number  bigint        NOT NULL,
  claimed_at    timestamptz   NOT NULL DEFAULT now(),
  block_hash    text,
  log_index     integer,
  orphaned_at   timestamptz,
  CONSTRAINT claim_record_pkey
    PRIMARY KEY (environment, campaign_id, account)
);

CREATE INDEX claim_record_chain_block_idx
  ON claim_record (environment, chain_id, block_number)
  WHERE orphaned_at IS NULL;

CREATE TABLE solana_binding (
  environment        text          NOT NULL,
  pool_id            numeric(78,0) NOT NULL,
  solana_pubkey      bytea         NOT NULL,
  evm_address        text          NOT NULL,
  base58_address     text          NOT NULL,
  created_at         timestamptz   NOT NULL DEFAULT now(),
  app_domain         text,
  target_chain_id    integer,
  nonce              text,
  deadline           bigint,
  evm_signature      text,
  solana_signature   text,
  CONSTRAINT solana_binding_pkey
    PRIMARY KEY (environment, pool_id, solana_pubkey),
  CONSTRAINT solana_binding_pubkey_len
    CHECK (octet_length(solana_pubkey) = 32)
);

CREATE INDEX solana_binding_env_evm_idx
  ON solana_binding (environment, evm_address);

CREATE TABLE voucher_record (
  environment    text          NOT NULL,
  pool_id        numeric(78,0) NOT NULL,
  voucher_id     text          NOT NULL,
  evm_address    text          NOT NULL,
  solana_pubkey  bytea         NOT NULL,
  amount_wei     numeric(78,0) NOT NULL,
  tx_hash        text          NOT NULL,
  block_number   bigint        NOT NULL,
  claimed_at     timestamptz   NOT NULL DEFAULT now(),
  block_hash     text,
  log_index      integer,
  orphaned_at    timestamptz,
  CONSTRAINT voucher_record_pkey
    PRIMARY KEY (environment, pool_id, voucher_id)
);

CREATE INDEX voucher_record_pool_block_idx
  ON voucher_record (environment, pool_id, block_number)
  WHERE orphaned_at IS NULL;

CREATE TABLE claim_sync_state (
  environment            text          NOT NULL,
  chain_id               integer       NOT NULL,
  finalized_block        bigint        NOT NULL,
  updated_at             timestamptz   NOT NULL DEFAULT now(),
  finalized_block_hash   text,
  CONSTRAINT claim_sync_state_pkey
    PRIMARY KEY (environment, chain_id)
);

CREATE TABLE claim_finalized_checkpoint (
  environment   text          NOT NULL,
  chain_id      integer       NOT NULL,
  block_number  bigint        NOT NULL,
  block_hash    text          NOT NULL,
  created_at    timestamptz   NOT NULL DEFAULT now(),
  CONSTRAINT claim_finalized_checkpoint_pkey
    PRIMARY KEY (environment, chain_id, block_number)
);

CREATE TABLE claim_reorg_audit (
  id           bigserial PRIMARY KEY,
  table_name   text        NOT NULL,
  action       text        NOT NULL CHECK (action IN ('orphaned', 'reinstated')),
  row_before   jsonb       NOT NULL,
  row_after    jsonb       NOT NULL,
  recorded_at  timestamptz NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- Claim integrity guards
-- ---------------------------------------------------------------------------

CREATE FUNCTION claim_reject_mutation() RETURNS trigger AS $$
BEGIN
  RAISE EXCEPTION '% rows are append-only', TG_TABLE_NAME;
END;
$$ LANGUAGE plpgsql;

CREATE FUNCTION claim_reject_active_snapshot_mutation() RETURNS trigger AS $$
BEGIN
  IF OLD.active THEN
    RAISE EXCEPTION 'active claim snapshots are immutable';
  END IF;
  IF TG_OP = 'DELETE' THEN
    RETURN OLD;
  END IF;
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE FUNCTION claim_reject_active_evm_allocation_mutation() RETURNS trigger AS $$
DECLARE
  active_snapshot boolean;
BEGIN
  IF TG_OP IN ('UPDATE', 'DELETE') THEN
    SELECT EXISTS (
      SELECT 1 FROM claim_snapshot
      WHERE environment = OLD.environment
        AND campaign_id = OLD.campaign_id
        AND active = true
    ) INTO active_snapshot;
    IF active_snapshot THEN
      RAISE EXCEPTION 'active claim allocations are immutable';
    END IF;
  END IF;
  IF TG_OP IN ('INSERT', 'UPDATE') THEN
    SELECT EXISTS (
      SELECT 1 FROM claim_snapshot
      WHERE environment = NEW.environment
        AND campaign_id = NEW.campaign_id
        AND active = true
    ) INTO active_snapshot;
    IF active_snapshot THEN
      RAISE EXCEPTION 'active claim allocations are immutable';
    END IF;
  END IF;
  IF TG_OP = 'DELETE' THEN
    RETURN OLD;
  END IF;
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE FUNCTION claim_reject_active_solana_allocation_mutation() RETURNS trigger AS $$
DECLARE
  active_snapshot boolean;
BEGIN
  -- Permit the deterministic voucher_id backfill while an allocation is active.
  IF TG_OP = 'UPDATE'
    AND OLD.voucher_id IS NULL
    AND NEW.voucher_id IS NOT NULL
    AND NEW.environment IS NOT DISTINCT FROM OLD.environment
    AND NEW.pool_id IS NOT DISTINCT FROM OLD.pool_id
    AND NEW.solana_pubkey IS NOT DISTINCT FROM OLD.solana_pubkey
    AND NEW.solana_address IS NOT DISTINCT FROM OLD.solana_address
    AND NEW.amount_usd IS NOT DISTINCT FROM OLD.amount_usd
    AND NEW.amount_wei IS NOT DISTINCT FROM OLD.amount_wei
    AND NEW.tier IS NOT DISTINCT FROM OLD.tier
    AND NEW.protocols IS NOT DISTINCT FROM OLD.protocols
  THEN
    RETURN NEW;
  END IF;
  IF TG_OP IN ('UPDATE', 'DELETE') THEN
    SELECT EXISTS (
      SELECT 1 FROM claim_snapshot
      WHERE environment = OLD.environment
        AND solana_pool_id = OLD.pool_id
        AND active = true
    ) INTO active_snapshot;
    IF active_snapshot THEN
      RAISE EXCEPTION 'active claim allocations are immutable';
    END IF;
  END IF;
  IF TG_OP IN ('INSERT', 'UPDATE') THEN
    SELECT EXISTS (
      SELECT 1 FROM claim_snapshot
      WHERE environment = NEW.environment
        AND solana_pool_id = NEW.pool_id
        AND active = true
    ) INTO active_snapshot;
    IF active_snapshot THEN
      RAISE EXCEPTION 'active claim allocations are immutable';
    END IF;
  END IF;
  IF TG_OP = 'DELETE' THEN
    RETURN OLD;
  END IF;
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE FUNCTION claim_record_reorg_guard() RETURNS trigger AS $$
BEGIN
  IF TG_OP = 'DELETE' THEN
    RAISE EXCEPTION 'claim_record rows cannot be deleted';
  END IF;
  IF TG_OP = 'INSERT' THEN
    IF NEW.orphaned_at IS NOT NULL THEN
      RAISE EXCEPTION 'new claim_record rows must be active';
    END IF;
    RETURN NEW;
  END IF;
  IF OLD.orphaned_at IS NULL THEN
    IF NEW.orphaned_at IS NULL
       OR NEW.environment IS DISTINCT FROM OLD.environment
       OR NEW.campaign_id IS DISTINCT FROM OLD.campaign_id
       OR NEW.account IS DISTINCT FROM OLD.account
       OR NEW.chain_id IS DISTINCT FROM OLD.chain_id
       OR NEW.amount_wei IS DISTINCT FROM OLD.amount_wei
       OR NEW.tx_hash IS DISTINCT FROM OLD.tx_hash
       OR NEW.block_number IS DISTINCT FROM OLD.block_number
       OR NEW.block_hash IS DISTINCT FROM OLD.block_hash
       OR NEW.log_index IS DISTINCT FROM OLD.log_index
       OR NEW.claimed_at IS DISTINCT FROM OLD.claimed_at
    THEN
      RAISE EXCEPTION 'active claim_record rows are immutable';
    END IF;
    INSERT INTO claim_reorg_audit (table_name, action, row_before, row_after)
    VALUES (TG_TABLE_NAME, 'orphaned', to_jsonb(OLD), to_jsonb(NEW));
    RETURN NEW;
  END IF;
  IF NEW.orphaned_at IS NOT NULL THEN
    RAISE EXCEPTION 'orphaned claim_record can only be reinstated';
  END IF;
  INSERT INTO claim_reorg_audit (table_name, action, row_before, row_after)
  VALUES (TG_TABLE_NAME, 'reinstated', to_jsonb(OLD), to_jsonb(NEW));
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE FUNCTION voucher_record_reorg_guard() RETURNS trigger AS $$
BEGIN
  IF TG_OP = 'DELETE' THEN
    RAISE EXCEPTION 'voucher_record rows cannot be deleted';
  END IF;
  IF TG_OP = 'INSERT' THEN
    IF NEW.orphaned_at IS NOT NULL THEN
      RAISE EXCEPTION 'new voucher_record rows must be active';
    END IF;
    RETURN NEW;
  END IF;
  IF OLD.orphaned_at IS NULL THEN
    IF NEW.orphaned_at IS NULL
       OR NEW.environment IS DISTINCT FROM OLD.environment
       OR NEW.pool_id IS DISTINCT FROM OLD.pool_id
       OR NEW.voucher_id IS DISTINCT FROM OLD.voucher_id
       OR NEW.evm_address IS DISTINCT FROM OLD.evm_address
       OR NEW.solana_pubkey IS DISTINCT FROM OLD.solana_pubkey
       OR NEW.amount_wei IS DISTINCT FROM OLD.amount_wei
       OR NEW.tx_hash IS DISTINCT FROM OLD.tx_hash
       OR NEW.block_number IS DISTINCT FROM OLD.block_number
       OR NEW.block_hash IS DISTINCT FROM OLD.block_hash
       OR NEW.log_index IS DISTINCT FROM OLD.log_index
       OR NEW.claimed_at IS DISTINCT FROM OLD.claimed_at
    THEN
      RAISE EXCEPTION 'active voucher_record rows are immutable';
    END IF;
    INSERT INTO claim_reorg_audit (table_name, action, row_before, row_after)
    VALUES (TG_TABLE_NAME, 'orphaned', to_jsonb(OLD), to_jsonb(NEW));
    RETURN NEW;
  END IF;
  IF NEW.orphaned_at IS NOT NULL THEN
    RAISE EXCEPTION 'orphaned voucher_record can only be reinstated';
  END IF;
  INSERT INTO claim_reorg_audit (table_name, action, row_before, row_after)
  VALUES (TG_TABLE_NAME, 'reinstated', to_jsonb(OLD), to_jsonb(NEW));
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER claim_chain_lock_append_only
  BEFORE UPDATE OR DELETE ON claim_chain_lock
  FOR EACH ROW EXECUTE FUNCTION claim_reject_mutation();

CREATE TRIGGER solana_binding_append_only
  BEFORE UPDATE OR DELETE ON solana_binding
  FOR EACH ROW EXECUTE FUNCTION claim_reject_mutation();

CREATE TRIGGER claim_authorization_append_only
  BEFORE UPDATE OR DELETE ON claim_authorization
  FOR EACH ROW EXECUTE FUNCTION claim_reject_mutation();

CREATE TRIGGER claim_reorg_audit_append_only
  BEFORE UPDATE OR DELETE ON claim_reorg_audit
  FOR EACH ROW EXECUTE FUNCTION claim_reject_mutation();

CREATE TRIGGER claim_record_append_only
  BEFORE INSERT OR UPDATE OR DELETE ON claim_record
  FOR EACH ROW EXECUTE FUNCTION claim_record_reorg_guard();

CREATE TRIGGER voucher_record_append_only
  BEFORE INSERT OR UPDATE OR DELETE ON voucher_record
  FOR EACH ROW EXECUTE FUNCTION voucher_record_reorg_guard();

CREATE TRIGGER claim_snapshot_active_immutable
  BEFORE UPDATE OR DELETE ON claim_snapshot
  FOR EACH ROW EXECUTE FUNCTION claim_reject_active_snapshot_mutation();

CREATE TRIGGER claim_evm_allocation_active_immutable
  BEFORE INSERT OR UPDATE OR DELETE ON claim_evm_allocation
  FOR EACH ROW EXECUTE FUNCTION claim_reject_active_evm_allocation_mutation();

CREATE TRIGGER claim_solana_allocation_active_immutable
  BEFORE INSERT OR UPDATE OR DELETE ON claim_solana_allocation
  FOR EACH ROW EXECUTE FUNCTION claim_reject_active_solana_allocation_mutation();

-- Main-pool OHLCV candle store (1m rolling 30d window + 1h permanent archive)
-- and per-chain incremental swap cursor for the single-writer candle lane.

CREATE TABLE verse_candle_1m (
  chain_id        integer          NOT NULL,
  verse_id        numeric(78,0)    NOT NULL,
  bucket_start    timestamptz      NOT NULL,
  open_price      double precision NOT NULL,
  high_price      double precision NOT NULL,
  low_price       double precision NOT NULL,
  close_price     double precision NOT NULL,
  volume_uasset   numeric(78,0)    NOT NULL,
  uasset_decimals smallint         NOT NULL DEFAULT 18,
  swap_count      integer          NOT NULL,
  first_swap_key  bigint           NOT NULL,
  last_swap_key   bigint           NOT NULL,
  PRIMARY KEY (chain_id, verse_id, bucket_start)
) WITH (
  autovacuum_vacuum_scale_factor = 0.02,
  autovacuum_vacuum_threshold = 1000,
  autovacuum_analyze_scale_factor = 0.01
);

CREATE INDEX verse_candle_1m_ts ON verse_candle_1m (bucket_start);

CREATE TABLE verse_candle_1h (
  chain_id        integer          NOT NULL,
  verse_id        numeric(78,0)    NOT NULL,
  bucket_start    timestamptz      NOT NULL,
  open_price      double precision NOT NULL,
  high_price      double precision NOT NULL,
  low_price       double precision NOT NULL,
  close_price     double precision NOT NULL,
  volume_uasset   numeric(78,0)    NOT NULL,
  uasset_decimals smallint         NOT NULL DEFAULT 18,
  swap_count      integer          NOT NULL,
  first_swap_key  bigint           NOT NULL,
  last_swap_key   bigint           NOT NULL,
  PRIMARY KEY (chain_id, verse_id, bucket_start)
) WITH (
  autovacuum_vacuum_scale_factor = 0.02,
  autovacuum_vacuum_threshold = 1000,
  autovacuum_analyze_scale_factor = 0.01
);

CREATE TABLE candle_sync_state (
  chain_id           integer     PRIMARY KEY,
  last_block_number  bigint      NOT NULL DEFAULT 0,
  last_log_index     integer     NOT NULL DEFAULT -1,
  last_swap_ts       bigint      NOT NULL DEFAULT 0,
  updated_at         timestamptz NOT NULL DEFAULT now()
);

-- Down migration
DROP TABLE IF EXISTS
  candle_sync_state,
  verse_candle_1h,
  verse_candle_1m,
  claim_reorg_audit,
  claim_finalized_checkpoint,
  claim_authorization,
  claim_intent,
  claim_chain_lease,
  claim_chain_lock,
  claim_record,
  voucher_record,
  solana_binding,
  claim_solana_allocation,
  claim_evm_allocation,
  claim_sync_state,
  claim_snapshot,
  dirty,
  hour_bucket_state,
  service_heartbeat,
  threshold_state,
  sync_state,
  verse_volume_hour,
  verse_metrics,
  verse_totals,
  rollup_apr_state;

DROP FUNCTION IF EXISTS
  voucher_record_reorg_guard(),
  claim_record_reorg_guard(),
  claim_reject_active_solana_allocation_mutation(),
  claim_reject_active_evm_allocation_mutation(),
  claim_reject_active_snapshot_mutation(),
  claim_reject_mutation();
