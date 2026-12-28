-- Up migration
-- Persist the exact signed binding proof so the independent Signer Service can
-- verify Solana ownership without trusting a mutable Claim API mapping.
ALTER TABLE solana_binding
  ADD COLUMN IF NOT EXISTS app_domain text,
  ADD COLUMN IF NOT EXISTS target_chain_id integer,
  ADD COLUMN IF NOT EXISTS nonce text,
  ADD COLUMN IF NOT EXISTS deadline bigint,
  ADD COLUMN IF NOT EXISTS evm_signature text,
  ADD COLUMN IF NOT EXISTS solana_signature text;

-- Legacy cursors have no canonical block hash and cannot be verified safely.
-- Dropping the cursor forces a bounded replay from each chain's startBlock.
DELETE FROM claim_sync_state
WHERE finalized_block_hash IS NULL;

-- Active snapshots and their allocation rows are immutable serving inputs.
-- Inactive snapshots remain replaceable by the import workflow.
CREATE OR REPLACE FUNCTION claim_reject_active_snapshot_mutation() RETURNS trigger AS $$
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

DROP TRIGGER IF EXISTS claim_snapshot_active_immutable ON claim_snapshot;
CREATE TRIGGER claim_snapshot_active_immutable
  BEFORE UPDATE OR DELETE ON claim_snapshot
  FOR EACH ROW EXECUTE FUNCTION claim_reject_active_snapshot_mutation();

CREATE OR REPLACE FUNCTION claim_reject_active_evm_allocation_mutation() RETURNS trigger AS $$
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

DROP TRIGGER IF EXISTS claim_evm_allocation_active_immutable ON claim_evm_allocation;
CREATE TRIGGER claim_evm_allocation_active_immutable
  BEFORE INSERT OR UPDATE OR DELETE ON claim_evm_allocation
  FOR EACH ROW EXECUTE FUNCTION claim_reject_active_evm_allocation_mutation();

CREATE OR REPLACE FUNCTION claim_reject_active_solana_allocation_mutation() RETURNS trigger AS $$
DECLARE
  active_snapshot boolean;
BEGIN
  -- Permit the one-time deterministic voucher_id backfill on legacy rows.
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

DROP TRIGGER IF EXISTS claim_solana_allocation_active_immutable ON claim_solana_allocation;
CREATE TRIGGER claim_solana_allocation_active_immutable
  BEFORE INSERT OR UPDATE OR DELETE ON claim_solana_allocation
  FOR EACH ROW EXECUTE FUNCTION claim_reject_active_solana_allocation_mutation();

-- Down migration
DROP TRIGGER IF EXISTS claim_solana_allocation_active_immutable ON claim_solana_allocation;
DROP TRIGGER IF EXISTS claim_evm_allocation_active_immutable ON claim_evm_allocation;
DROP TRIGGER IF EXISTS claim_snapshot_active_immutable ON claim_snapshot;
DROP FUNCTION IF EXISTS claim_reject_active_solana_allocation_mutation();
DROP FUNCTION IF EXISTS claim_reject_active_evm_allocation_mutation();
DROP FUNCTION IF EXISTS claim_reject_active_snapshot_mutation();
ALTER TABLE solana_binding
  DROP COLUMN IF EXISTS solana_signature,
  DROP COLUMN IF EXISTS evm_signature,
  DROP COLUMN IF EXISTS deadline,
  DROP COLUMN IF EXISTS nonce,
  DROP COLUMN IF EXISTS target_chain_id,
  DROP COLUMN IF EXISTS app_domain;
