-- Up migration
-- Append-only referral short code mapping with full EIP-712 proof columns for
-- offline cryptographic self-verification and R2 disaster recovery.

CREATE TABLE referral_codes (
  code        text        PRIMARY KEY,
  address     text        NOT NULL UNIQUE,
  app_domain  text        NOT NULL,
  chain_id    integer     NOT NULL,
  nonce       text        NOT NULL,
  deadline    bigint      NOT NULL,
  signature   text        NOT NULL,
  sig_version smallint    NOT NULL DEFAULT 1,
  created_at  timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT referral_codes_code_format
    CHECK (code ~ '^[0-9A-HJKMNP-TV-Z]{8}$'),
  CONSTRAINT referral_codes_address_format
    CHECK (address ~ '^0x[0-9a-f]{40}$' AND address <> '0x0000000000000000000000000000000000000000'),
  CONSTRAINT referral_codes_nonce_format
    CHECK (nonce ~ '^0x[0-9a-f]{64}$'),
  CONSTRAINT referral_codes_signature_format
    CHECK (signature ~ '^0x[0-9a-f]{130,}$'),
  CONSTRAINT referral_codes_sig_version_check
    CHECK (sig_version = 1),
  CONSTRAINT referral_codes_chain_id_positive
    CHECK (chain_id > 0),
  CONSTRAINT referral_codes_deadline_positive
    CHECK (deadline > 0)
);

CREATE INDEX referral_codes_created_at_idx
  ON referral_codes (created_at ASC, code ASC);

-- Down migration
DROP TABLE IF EXISTS referral_codes;
