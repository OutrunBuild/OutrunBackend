-- Up migration
-- Initial verse-metrics schema: per-chain metrics, hourly volume buckets, sync
-- state, threshold state, dirty queue, and service heartbeat.
CREATE TABLE verse_metrics (
  verse_id            numeric(78,0) NOT NULL,
  chain_id            integer       NOT NULL,
  stage               text          NOT NULL,   -- 本链阶段
  raise_asset         text          NOT NULL,   -- UUSD|UETH|UBNB
  flash_genesis       boolean       NOT NULL,
  landed_chain_ids    integer[]     NOT NULL,
  created_at          timestamptz,              -- 注册时间（默认排序）

  -- 输入（结构车道 / 价格车道各写各的）
  genesis_raised      numeric(78,0) NOT NULL DEFAULT 0,
  leverage_interest   numeric(78,0) NOT NULL DEFAULT 0,
  preorder_raised     numeric(78,0) NOT NULL DEFAULT 0,
  local_supply        numeric(78,0),            -- 本链供应量（结构车道在 locked 时读一次；对账每日重读）
  local_holders       integer,                  -- 本链 distinct 参与地址数（结构车道从 Graph 写）
  local_market_value_uasset  numeric(78,0),            -- 本链主池价 × 本链供应（价格车道）

  -- 派生（单装配器写）
  size_uasset         numeric(78,0) NOT NULL DEFAULT 0,   -- genesis + leverage
  progress_sort       numeric(18,6),
  chain_market_cap_uasset numeric(78,0),                  -- 本链贡献
  market_cap_uasset   numeric(78,0),                      -- Σ 各链贡献
  omni_raised         numeric(78,0),             -- Σ(genesis_raised + leverage_interest)，不含预购
  omni_holders        integer,                   -- Σ local_holders（跨链不去重）
  omni_supply         numeric(78,0),
  volume_uasset_24h   numeric(78,0),
  ends_at             timestamptz,
  unlocks_at          timestamptz,
  staking_apr         numeric(20,6),

  -- 国库
  treasury_assets     jsonb NOT NULL DEFAULT '{}'::jsonb,  -- {"USDC":"123","WETH":"4.5"} base unit 字符串
  treasury_usd        numeric(38,6),

  omni_complete       boolean NOT NULL DEFAULT false,
  omni_as_of          timestamptz,
  updated_at          timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (verse_id, chain_id)
);

CREATE INDEX verse_rank_size    ON verse_metrics (chain_id, stage, raise_asset, size_uasset DESC, verse_id DESC);
CREATE INDEX verse_rank_mc      ON verse_metrics (chain_id, stage, raise_asset, market_cap_uasset DESC, verse_id DESC);
CREATE INDEX verse_rank_vol     ON verse_metrics (chain_id, stage, raise_asset, volume_uasset_24h DESC, verse_id DESC);
CREATE INDEX verse_rank_prog    ON verse_metrics (chain_id, stage, progress_sort DESC, verse_id DESC);
CREATE INDEX verse_rank_hold    ON verse_metrics (chain_id, stage, omni_holders DESC, verse_id DESC);
CREATE INDEX verse_rank_treas   ON verse_metrics (chain_id, stage, treasury_usd DESC, verse_id DESC);
CREATE INDEX verse_rank_apr     ON verse_metrics (chain_id, stage, staking_apr DESC, verse_id DESC);
CREATE INDEX verse_rank_created ON verse_metrics (chain_id, stage, created_at DESC, verse_id DESC);
CREATE INDEX verse_rank_end     ON verse_metrics (chain_id, stage, ends_at DESC, verse_id DESC);
CREATE INDEX verse_rank_unlock  ON verse_metrics (chain_id, stage, unlocks_at DESC, verse_id DESC);
CREATE INDEX verse_chain_asset  ON verse_metrics (chain_id, raise_asset, stage);

CREATE TABLE verse_volume_hour (
  verse_id      numeric(78,0) NOT NULL,
  chain_id      integer       NOT NULL,
  hour_start    timestamptz   NOT NULL,
  volume_uasset numeric(78,0) NOT NULL,
  PRIMARY KEY (verse_id, chain_id, hour_start)
);
CREATE INDEX verse_volume_hour_ts ON verse_volume_hour (hour_start);
-- 保留窗口：汇总车道每轮删除 hour_start < now() - 25h 的桶（一个 verse 最多 25 行），
-- 否则这张表会随时间和 verse 数无界增长。

CREATE TABLE sync_state (
  chain_id              integer PRIMARY KEY,
  backfill_done         boolean NOT NULL DEFAULT false, -- 该链回填是否完成；auto 模式的闸门
  last_activity_ts      bigint NOT NULL,
  last_activity_verse   numeric(78,0),
  scanned_through_ts    bigint NOT NULL,
  scanned_through_block bigint NOT NULL,
  updated_at            timestamptz NOT NULL
);

CREATE TABLE threshold_state (            -- 阈值变更检测（9 组，与 verse 数无关）
  chain_id       integer NOT NULL,
  u_asset        text    NOT NULL,
  min_total_fund numeric(78,0),
  observed_at    timestamptz NOT NULL,
  PRIMARY KEY (chain_id, u_asset)
);

CREATE TABLE dirty (
  chain_id        integer NOT NULL,
  verse_id        numeric(78,0) NOT NULL,
  lane            text    NOT NULL,       -- price|structure|treasury
  attempts        integer NOT NULL DEFAULT 0,
  next_attempt_at timestamptz NOT NULL,
  last_error      text,
  PRIMARY KEY (chain_id, verse_id, lane)
);

CREATE TABLE service_heartbeat (
  id      text PRIMARY KEY,
  beat_at timestamptz NOT NULL,
  note    text
);

-- Down migration
DROP TABLE dirty, service_heartbeat, threshold_state, sync_state, verse_volume_hour, verse_metrics;
