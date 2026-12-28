-- Up migration
-- Short-lived authorization lease so permanent claim_chain_lock is committed
-- only after the signer returns a valid authorization signature.
CREATE TABLE IF NOT EXISTS claim_chain_lease (
  environment text NOT NULL,
  campaign_id numeric(78,0) NOT NULL,
  account text NOT NULL,
  target_chain_id integer NOT NULL,
  nonce text NOT NULL,
  deadline bigint NOT NULL,
  expires_at timestamptz NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT claim_chain_lease_pkey PRIMARY KEY (environment, campaign_id, account)
);

-- Persist canonical finalized block hash alongside finalized_block so reconcile
-- verifies cursor continuity and fails closed on unexpected chain forks.
ALTER TABLE claim_sync_state
  ADD COLUMN IF NOT EXISTS finalized_block_hash text;

-- Down migration
ALTER TABLE claim_sync_state
  DROP COLUMN IF EXISTS finalized_block_hash;

DROP TABLE IF EXISTS claim_chain_lease;
