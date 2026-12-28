-- Up migration
-- Season 1 claim API persistence. Claim tables stay isolated from the
-- metrics tables: they share the database but never the write locks.
-- Amounts are numeric(78,0) decimal strings across the SQL boundary and
-- convert to bigint only in TypeScript.

CREATE TABLE claim_snapshot (
  id bigserial PRIMARY KEY,
  environment text NOT NULL,
  campaign_id numeric(78,0) NOT NULL,
  solana_pool_id numeric(78,0) NOT NULL,
  snapshot_utc timestamptz NOT NULL,
  manifest_sha256 text NOT NULL,
  review_sha256 text,
  merkle_root text NOT NULL,
  evm_leaf_count integer NOT NULL,
  evm_total_wei numeric(78,0) NOT NULL,
  solana_count integer NOT NULL,
  solana_total_wei numeric(78,0) NOT NULL,
  source_dir text NOT NULL,
  allocation_sha256 jsonb,
  active boolean NOT NULL DEFAULT false,
  approved_by text,
  approval_ref text,
  approved_at timestamptz,
  created_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT claim_snapshot_environment_campaign_key UNIQUE (environment, campaign_id),
  CONSTRAINT claim_snapshot_campaign_id_nonzero CHECK (campaign_id > 0)
);

CREATE TABLE claim_evm_allocation (
  environment text NOT NULL,
  campaign_id numeric(78,0) NOT NULL,
  account text NOT NULL,
  amount_usd text NOT NULL,
  amount_wei numeric(78,0) NOT NULL,
  tier text NOT NULL,
  primary_chain text NOT NULL,
  protocols text[] NOT NULL,
  proof text[] NOT NULL,
  leaf_hash text NOT NULL,
  CONSTRAINT claim_evm_allocation_pkey PRIMARY KEY (environment, campaign_id, account),
  CONSTRAINT claim_evm_allocation_amount_positive CHECK (amount_wei > 0)
);

CREATE TABLE claim_solana_allocation (
  environment text NOT NULL,
  pool_id numeric(78,0) NOT NULL,
  solana_pubkey bytea NOT NULL,
  solana_address text NOT NULL,
  amount_usd text NOT NULL,
  amount_wei numeric(78,0) NOT NULL,
  tier text NOT NULL,
  protocols text[] NOT NULL,
  CONSTRAINT claim_solana_allocation_pkey PRIMARY KEY (environment, pool_id, solana_pubkey),
  CONSTRAINT claim_solana_allocation_pubkey_len CHECK (octet_length(solana_pubkey) = 32),
  CONSTRAINT claim_solana_allocation_amount_positive CHECK (amount_wei > 0)
);

CREATE TABLE claim_chain_lock (
  environment text NOT NULL,
  campaign_id numeric(78,0) NOT NULL,
  account text NOT NULL,
  target_chain_id integer NOT NULL,
  locked_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT claim_chain_lock_pkey PRIMARY KEY (environment, campaign_id, account)
);

CREATE TABLE claim_intent (
  id bigserial PRIMARY KEY,
  environment text NOT NULL,
  action text NOT NULL,
  actor text NOT NULL,
  nonce text NOT NULL,
  request_hash text NOT NULL,
  snapshot_id bigint NOT NULL REFERENCES claim_snapshot(id),
  manifest_sha256 text NOT NULL,
  deadline bigint NOT NULL,
  chain_id integer,
  voucher_id text,
  amount_wei numeric(78,0),
  response_json jsonb,
  created_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT claim_intent_action_check
    CHECK (action IN ('merkle_authorize', 'solana_bind', 'voucher_authorize')),
  CONSTRAINT claim_intent_environment_action_actor_nonce_key
    UNIQUE (environment, action, actor, nonce)
);

CREATE TABLE claim_authorization (
  id bigserial PRIMARY KEY,
  environment text NOT NULL,
  mode text NOT NULL,
  chain_id integer NOT NULL,
  account text NOT NULL,
  voucher_id text,
  deadline bigint NOT NULL,
  signature text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT claim_authorization_mode_check CHECK (mode IN ('merkle_signer', 'voucher'))
);

CREATE TABLE claim_record (
  environment text NOT NULL,
  campaign_id numeric(78,0) NOT NULL,
  account text NOT NULL,
  chain_id integer NOT NULL,
  amount_wei numeric(78,0) NOT NULL,
  tx_hash text NOT NULL,
  block_number bigint NOT NULL,
  claimed_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT claim_record_pkey PRIMARY KEY (environment, campaign_id, account)
);

CREATE TABLE solana_binding (
  environment text NOT NULL,
  pool_id numeric(78,0) NOT NULL,
  solana_pubkey bytea NOT NULL,
  evm_address text NOT NULL,
  base58_address text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT solana_binding_pkey PRIMARY KEY (environment, pool_id, solana_pubkey),
  CONSTRAINT solana_binding_pubkey_len CHECK (octet_length(solana_pubkey) = 32)
);

CREATE TABLE voucher_record (
  environment text NOT NULL,
  pool_id numeric(78,0) NOT NULL,
  voucher_id text NOT NULL,
  evm_address text NOT NULL,
  solana_pubkey bytea NOT NULL,
  amount_wei numeric(78,0) NOT NULL,
  tx_hash text NOT NULL,
  block_number bigint NOT NULL,
  claimed_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT voucher_record_pkey PRIMARY KEY (environment, pool_id, voucher_id)
);

CREATE TABLE claim_sync_state (
  environment text NOT NULL,
  chain_id integer NOT NULL,
  finalized_block bigint NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT claim_sync_state_pkey PRIMARY KEY (environment, chain_id)
);

-- Claim locks and bindings are append-only; the database rejects any UPDATE or
-- DELETE so a bug or manual statement cannot rewrite a permanent chain choice.
CREATE FUNCTION claim_reject_mutation() RETURNS trigger AS $$
BEGIN
  RAISE EXCEPTION '% rows are append-only', TG_TABLE_NAME;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER claim_chain_lock_append_only
  BEFORE UPDATE OR DELETE ON claim_chain_lock
  FOR EACH ROW EXECUTE FUNCTION claim_reject_mutation();

CREATE TRIGGER solana_binding_append_only
  BEFORE UPDATE OR DELETE ON solana_binding
  FOR EACH ROW EXECUTE FUNCTION claim_reject_mutation();

CREATE TRIGGER claim_record_append_only
  BEFORE UPDATE OR DELETE ON claim_record
  FOR EACH ROW EXECUTE FUNCTION claim_reject_mutation();

CREATE TRIGGER voucher_record_append_only
  BEFORE UPDATE OR DELETE ON voucher_record
  FOR EACH ROW EXECUTE FUNCTION claim_reject_mutation();

-- claim_authorization is an append log; never rewrite issued signatures.
CREATE TRIGGER claim_authorization_append_only
  BEFORE UPDATE OR DELETE ON claim_authorization
  FOR EACH ROW EXECUTE FUNCTION claim_reject_mutation();

-- Down migration
DROP TABLE IF EXISTS
  claim_authorization,
  claim_intent,
  claim_chain_lock,
  claim_record,
  voucher_record,
  solana_binding,
  claim_solana_allocation,
  claim_evm_allocation,
  claim_sync_state,
  claim_snapshot;
DROP FUNCTION IF EXISTS claim_reject_mutation();
