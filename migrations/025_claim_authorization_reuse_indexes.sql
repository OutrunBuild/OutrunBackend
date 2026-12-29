-- Up migration
-- Support reusing the newest unexpired claim authorization for the same
-- account/chain (Merkle) or account/voucher (Solana voucher) before issuing a
-- fresh KMS signature.
CREATE INDEX IF NOT EXISTS claim_intent_merkle_auth_reuse_idx
  ON claim_intent (environment, actor, chain_id, deadline DESC, id DESC)
  WHERE action = 'merkle_authorize' AND response_json IS NOT NULL;

CREATE INDEX IF NOT EXISTS claim_intent_voucher_auth_reuse_idx
  ON claim_intent (environment, actor, chain_id, voucher_id, deadline DESC, id DESC)
  WHERE action = 'voucher_authorize' AND response_json IS NOT NULL;

-- Down migration
DROP INDEX IF EXISTS claim_intent_voucher_auth_reuse_idx;
DROP INDEX IF EXISTS claim_intent_merkle_auth_reuse_idx;
