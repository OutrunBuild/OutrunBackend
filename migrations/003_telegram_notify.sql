-- Up migration
-- Telegram notification subscriptions, single-use bind tokens, shared EIP-712
-- nonce replay guard, priority delivery queue (PII scrubbed on terminal state),
-- and scanner/polling cursors.

CREATE TABLE tg_subscriptions (
  address     text        PRIMARY KEY,
  chat_id     text        NOT NULL,
  app_domain  text        NOT NULL,
  chain_id    integer     NOT NULL,
  nonce       text        NOT NULL UNIQUE,
  deadline    bigint      NOT NULL,
  signature   text        NOT NULL,
  sig_version smallint    NOT NULL DEFAULT 1,
  created_at  timestamptz NOT NULL DEFAULT now(),
  updated_at  timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT tg_subscriptions_address_format
    CHECK (address ~ '^0x[0-9a-f]{40}$' AND address <> '0x0000000000000000000000000000000000000000'),
  CONSTRAINT tg_subscriptions_chat_id_format
    CHECK (chat_id ~ '^[1-9][0-9]{0,20}$'),
  CONSTRAINT tg_subscriptions_nonce_format
    CHECK (nonce ~ '^0x[0-9a-f]{64}$'),
  CONSTRAINT tg_subscriptions_signature_format
    CHECK (signature ~ '^0x[0-9a-f]{130,}$'),
  CONSTRAINT tg_subscriptions_sig_version_check
    CHECK (sig_version = 1),
  CONSTRAINT tg_subscriptions_chain_id_positive
    CHECK (chain_id > 0),
  CONSTRAINT tg_subscriptions_deadline_positive
    CHECK (deadline > 0)
);

CREATE INDEX tg_subscriptions_chat_id_idx
  ON tg_subscriptions (chat_id, address);

CREATE TABLE tg_bind_tokens (
  token_hash  text        PRIMARY KEY,
  address     text        NOT NULL,
  app_domain  text        NOT NULL,
  chain_id    integer     NOT NULL,
  nonce       text        NOT NULL UNIQUE,
  deadline    bigint      NOT NULL,
  signature   text        NOT NULL,
  sig_version smallint    NOT NULL DEFAULT 1,
  expires_at  timestamptz NOT NULL,
  consumed_at timestamptz,
  created_at  timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT tg_bind_tokens_hash_format
    CHECK (token_hash ~ '^[0-9a-f]{64}$'),
  CONSTRAINT tg_bind_tokens_address_format
    CHECK (address ~ '^0x[0-9a-f]{40}$' AND address <> '0x0000000000000000000000000000000000000000'),
  CONSTRAINT tg_bind_tokens_nonce_format
    CHECK (nonce ~ '^0x[0-9a-f]{64}$'),
  CONSTRAINT tg_bind_tokens_signature_format
    CHECK (signature ~ '^0x[0-9a-f]{130,}$'),
  CONSTRAINT tg_bind_tokens_sig_version_check
    CHECK (sig_version = 1),
  CONSTRAINT tg_bind_tokens_chain_id_positive
    CHECK (chain_id > 0),
  CONSTRAINT tg_bind_tokens_deadline_positive
    CHECK (deadline > 0)
);

CREATE INDEX tg_bind_tokens_expires_at_idx
  ON tg_bind_tokens (expires_at);

CREATE TABLE tg_consumed_nonces (
  nonce       text        PRIMARY KEY,
  action      text        NOT NULL,
  account     text        NOT NULL,
  expires_at  timestamptz NOT NULL,
  consumed_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT tg_consumed_nonces_nonce_format
    CHECK (nonce ~ '^0x[0-9a-f]{64}$'),
  CONSTRAINT tg_consumed_nonces_action_check
    CHECK (action IN ('BIND_TELEGRAM_NOTIFY', 'UNBIND_TELEGRAM_NOTIFY')),
  CONSTRAINT tg_consumed_nonces_account_format
    CHECK (account ~ '^0x[0-9a-f]{40}$' AND account <> '0x0000000000000000000000000000000000000000')
);

CREATE INDEX tg_consumed_nonces_expires_at_idx
  ON tg_consumed_nonces (expires_at);

CREATE TABLE tg_notify_deliveries (
  dedupe_key      text        PRIMARY KEY,
  priority        smallint    NOT NULL,
  chat_id         text,
  message_text    text,
  status          text        NOT NULL DEFAULT 'pending',
  attempts        smallint    NOT NULL DEFAULT 0,
  next_attempt_at timestamptz NOT NULL DEFAULT now(),
  last_error      text,
  sent_at         timestamptz,
  created_at      timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT tg_notify_deliveries_dedupe_len
    CHECK (length(dedupe_key) BETWEEN 1 AND 256),
  CONSTRAINT tg_notify_deliveries_priority_check
    CHECK (priority IN (0, 1, 2)),
  CONSTRAINT tg_notify_deliveries_chat_id_format
    CHECK (chat_id IS NULL OR chat_id ~ '^[1-9][0-9]{0,20}$'),
  CONSTRAINT tg_notify_deliveries_status_check
    CHECK (status IN ('pending', 'sent', 'failed', 'dropped')),
  CONSTRAINT tg_notify_deliveries_attempts_nonneg
    CHECK (attempts >= 0)
);

CREATE INDEX tg_notify_deliveries_pending_idx
  ON tg_notify_deliveries (priority ASC, next_attempt_at ASC, created_at ASC)
  WHERE status IN ('pending', 'failed');

CREATE TABLE tg_notify_cursors (
  cursor_key   text        PRIMARY KEY,
  cursor_value text        NOT NULL,
  updated_at   timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT tg_notify_cursors_key_len
    CHECK (length(cursor_key) BETWEEN 1 AND 128)
);

-- Down migration
DROP TABLE IF EXISTS tg_notify_cursors;
DROP TABLE IF EXISTS tg_notify_deliveries;
DROP TABLE IF EXISTS tg_consumed_nonces;
DROP TABLE IF EXISTS tg_bind_tokens;
DROP TABLE IF EXISTS tg_subscriptions;
