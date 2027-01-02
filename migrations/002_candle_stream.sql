-- Up migration
-- Candle RPC stream registry, per-chain finalized stream state and backfill
-- checkpoints. The legacy verse_candle_1m / verse_candle_1h / candle_sync_state
-- tables remain the finalized history store and are not modified here.

CREATE TABLE candle_pool (
  chain_id          integer       NOT NULL,
  pool_id           text          NOT NULL,
  verse_id          numeric(78,0) NOT NULL,
  currency0         text          NOT NULL,
  currency1         text          NOT NULL,
  u_asset           text          NOT NULL,
  start_price_x96   numeric(78,0) NOT NULL,
  memecoin_decimals smallint      NOT NULL,
  u_asset_decimals  smallint      NOT NULL,
  init_block_number bigint        NOT NULL,
  init_block_hash   text          NOT NULL,
  finalized         boolean       NOT NULL DEFAULT false,
  created_at        timestamptz   NOT NULL DEFAULT now(),
  updated_at        timestamptz   NOT NULL DEFAULT now(),
  PRIMARY KEY (chain_id, pool_id),
  CONSTRAINT candle_pool_pool_id_format
    CHECK (pool_id ~ '^0x[0-9a-f]{64}$'),
  CONSTRAINT candle_pool_address_format
    CHECK (
      currency0 ~ '^0x[0-9a-f]{40}$'
      AND currency1 ~ '^0x[0-9a-f]{40}$'
      AND u_asset ~ '^0x[0-9a-f]{40}$'
    ),
  CONSTRAINT candle_pool_hash_format
    CHECK (init_block_hash ~ '^0x[0-9a-f]{64}$'),
  CONSTRAINT candle_pool_decimals_range
    CHECK (memecoin_decimals BETWEEN 0 AND 36 AND u_asset_decimals BETWEEN 0 AND 36),
  CONSTRAINT candle_pool_block_non_negative
    CHECK (init_block_number >= 0)
);

CREATE INDEX candle_pool_verse_idx ON candle_pool (chain_id, verse_id);

CREATE TABLE candle_stream_state (
  chain_id                  integer     PRIMARY KEY,
  finalized_block_number    bigint      NOT NULL,
  finalized_block_hash      text        NOT NULL,
  finalized_block_timestamp bigint      NOT NULL,
  promoted_through_ts       bigint      NOT NULL,
  overlay_start_block       bigint      NOT NULL,
  overlay_start_hash        text        NOT NULL,
  registry_through_block    bigint      NOT NULL,
  registry_through_hash     text        NOT NULL,
  updated_at                timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT candle_stream_state_times_ordered
    CHECK (promoted_through_ts >= 0 AND finalized_block_timestamp >= 0),
  CONSTRAINT candle_stream_state_promotion_bound
    CHECK (promoted_through_ts <= finalized_block_timestamp),
  CONSTRAINT candle_stream_state_blocks_non_negative
    CHECK (
      finalized_block_number >= 0
      AND overlay_start_block >= 0
      AND registry_through_block >= 0
    ),
  CONSTRAINT candle_stream_state_hash_format
    CHECK (
      finalized_block_hash ~ '^0x[0-9a-f]{64}$'
      AND overlay_start_hash ~ '^0x[0-9a-f]{64}$'
      AND registry_through_hash ~ '^0x[0-9a-f]{64}$'
    )
);

CREATE TABLE candle_backfill_checkpoint (
  chain_id            integer     PRIMARY KEY,
  checkpoint_block    bigint      NOT NULL DEFAULT 0,
  checkpoint_hash     text        NULL,
  registry_scan_block bigint      NOT NULL DEFAULT 0,
  updated_at          timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT candle_backfill_checkpoint_block_non_negative
    CHECK (checkpoint_block >= 0 AND registry_scan_block >= 0),
  CONSTRAINT candle_backfill_checkpoint_hash_format
    CHECK (checkpoint_hash IS NULL OR checkpoint_hash ~ '^0x[0-9a-f]{64}$')
);

-- Down migration
DROP TABLE IF EXISTS candle_backfill_checkpoint;
DROP TABLE IF EXISTS candle_stream_state;
DROP TABLE IF EXISTS candle_pool;
