-- Up migration
CREATE INDEX IF NOT EXISTS solana_binding_env_evm_idx
  ON solana_binding (environment, evm_address);

-- Down migration
DROP INDEX IF EXISTS solana_binding_env_evm_idx;
