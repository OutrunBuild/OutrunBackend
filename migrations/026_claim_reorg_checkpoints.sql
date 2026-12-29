-- Up migration
-- Persist block provenance and allow explicit reorg recovery to orphan an
-- irreversible claim without deleting its audit row.
ALTER TABLE claim_record
  ADD COLUMN IF NOT EXISTS block_hash text,
  ADD COLUMN IF NOT EXISTS log_index integer,
  ADD COLUMN IF NOT EXISTS orphaned_at timestamptz;

ALTER TABLE voucher_record
  ADD COLUMN IF NOT EXISTS block_hash text,
  ADD COLUMN IF NOT EXISTS log_index integer,
  ADD COLUMN IF NOT EXISTS orphaned_at timestamptz;

CREATE INDEX IF NOT EXISTS claim_record_chain_block_idx
  ON claim_record (environment, chain_id, block_number)
  WHERE orphaned_at IS NULL;

CREATE INDEX IF NOT EXISTS voucher_record_pool_block_idx
  ON voucher_record (environment, pool_id, block_number)
  WHERE orphaned_at IS NULL;

CREATE TABLE IF NOT EXISTS claim_finalized_checkpoint (
  environment text NOT NULL,
  chain_id integer NOT NULL,
  block_number bigint NOT NULL,
  block_hash text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT claim_finalized_checkpoint_pkey PRIMARY KEY (environment, chain_id, block_number)
);

CREATE TABLE IF NOT EXISTS claim_reorg_audit (
  id bigserial PRIMARY KEY,
  table_name text NOT NULL,
  action text NOT NULL CHECK (action IN ('orphaned', 'reinstated')),
  row_before jsonb NOT NULL,
  row_after jsonb NOT NULL,
  recorded_at timestamptz NOT NULL DEFAULT now()
);

CREATE TRIGGER claim_reorg_audit_append_only
  BEFORE UPDATE OR DELETE ON claim_reorg_audit
  FOR EACH ROW EXECUTE FUNCTION claim_reject_mutation();

INSERT INTO claim_finalized_checkpoint (environment, chain_id, block_number, block_hash)
SELECT environment, chain_id, finalized_block, finalized_block_hash
FROM claim_sync_state
WHERE finalized_block_hash IS NOT NULL
ON CONFLICT (environment, chain_id, block_number) DO NOTHING;

DROP TRIGGER IF EXISTS claim_record_append_only ON claim_record;
DROP TRIGGER IF EXISTS voucher_record_append_only ON voucher_record;

CREATE OR REPLACE FUNCTION claim_record_reorg_guard() RETURNS trigger AS $$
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

CREATE OR REPLACE FUNCTION voucher_record_reorg_guard() RETURNS trigger AS $$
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

CREATE TRIGGER claim_record_append_only
  BEFORE INSERT OR UPDATE OR DELETE ON claim_record
  FOR EACH ROW EXECUTE FUNCTION claim_record_reorg_guard();

CREATE TRIGGER voucher_record_append_only
  BEFORE INSERT OR UPDATE OR DELETE ON voucher_record
  FOR EACH ROW EXECUTE FUNCTION voucher_record_reorg_guard();

-- Down migration
DROP TRIGGER IF EXISTS claim_record_append_only ON claim_record;
DROP TRIGGER IF EXISTS voucher_record_append_only ON voucher_record;
DROP TRIGGER IF EXISTS claim_reorg_audit_append_only ON claim_reorg_audit;
DROP FUNCTION IF EXISTS claim_record_reorg_guard();
DROP FUNCTION IF EXISTS voucher_record_reorg_guard();

CREATE TRIGGER claim_record_append_only
  BEFORE UPDATE OR DELETE ON claim_record
  FOR EACH ROW EXECUTE FUNCTION claim_reject_mutation();

CREATE TRIGGER voucher_record_append_only
  BEFORE UPDATE OR DELETE ON voucher_record
  FOR EACH ROW EXECUTE FUNCTION claim_reject_mutation();

DROP TABLE IF EXISTS claim_finalized_checkpoint;
DROP TABLE IF EXISTS claim_reorg_audit;
DROP INDEX IF EXISTS voucher_record_pool_block_idx;
DROP INDEX IF EXISTS claim_record_chain_block_idx;
ALTER TABLE voucher_record
  DROP COLUMN IF EXISTS orphaned_at,
  DROP COLUMN IF EXISTS log_index,
  DROP COLUMN IF EXISTS block_hash;
ALTER TABLE claim_record
  DROP COLUMN IF EXISTS orphaned_at,
  DROP COLUMN IF EXISTS log_index,
  DROP COLUMN IF EXISTS block_hash;
