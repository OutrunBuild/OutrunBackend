-- Up migration
ALTER TABLE claim_solana_allocation
  ADD COLUMN IF NOT EXISTS voucher_id text;

CREATE UNIQUE INDEX IF NOT EXISTS claim_solana_allocation_voucher_id_key
  ON claim_solana_allocation (environment, pool_id, voucher_id);

-- Down migration
DROP INDEX IF EXISTS claim_solana_allocation_voucher_id_key;
ALTER TABLE claim_solana_allocation DROP COLUMN IF EXISTS voucher_id;
