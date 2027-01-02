-- Up migration
-- The candle RPC stream owns its finalized boundary in candle_stream_state;
-- the Graph candle cursor table is no longer part of the schema.

DROP TABLE IF EXISTS candle_sync_state;

-- Down migration
CREATE TABLE candle_sync_state (
  chain_id           integer     PRIMARY KEY,
  last_block_number  bigint      NOT NULL DEFAULT 0,
  last_log_index     integer     NOT NULL DEFAULT -1,
  last_swap_ts       bigint      NOT NULL DEFAULT 0,
  updated_at         timestamptz NOT NULL DEFAULT now()
);
