# AGENTS.md — OutrunBackend

本仓是 Outrun verse 指标的后端：读链上/subgraph，把前端要展示的指标物化成共享 Postgres 里的派生索引，并提供前端「写后立即可见」所需的 loopback recompute 端点。它与 `../OutrunDapp` 是独立的兄弟仓：运行时不 import 前端代码，链上事实保存在 `config/chains.json`。

**写作规则：本文件与代码注释只描述当前状态，不引用任何文档，不写历史、历史决策或遗留语义。代码、测试、文档三者必须对齐；测试是可执行的契约。**

## 1. 跨仓契约

前端通过两个面消费本仓，没有其他 HTTP API。跨仓核对需要两个 checkout 并排；本仓运行时不依赖前端仓库。

**1）共享 Postgres（只读）。** 前端读取点：`../OutrunDapp/lib/data/metrics-repository.ts`，降级阶梯 `db → graph(search) → live(第一页) → none`。

- `verse_metrics`：每个 `(chain_id, verse_id)` 一行，只放真正逐链的值（排序键、progress、local supply、per-chain market 等）。
- `verse_totals`：每个 verse 一行，放跨链聚合值和 verse 级字段（`market_cap_uasset`、`size_uasset`、`omni_*`、`volume_uasset_24h`、`staking_apr`、`treasury_*`）。
- `sync_state.backfill_done`：前端的 auto 模式闸门，逐链必须为 true；前端还要求 worker 心跳未过期（默认 1h），且 `service_heartbeat.note` 为 null 或可解析并满足 `ok !== false`。
- `service_heartbeat`：`id='worker'` 的 `beat_at` + `note` 是前端判断 worker 是否仍在维护派生数据的主要信号（回填闸门另看 `sync_state`）。`note` 形如 `{ ok, reason, lanes }`。

**2）`POST http://127.0.0.1:4176/recompute`。** 只监听回环地址；token 恒时比较且不写日志。线协议定义在 `src/recompute.ts`：header `x-recompute-token`，body `{ chainId: number, verseId: string }`（`verseId` 必须是十进制字符串），成功 `200 { ok: true }`。后端端口固定 4176；`../OutrunDapp/lib/data/recompute.ts` 硬编码同一端口、客户端超时 2.5s、失败不抛；后端 `RECOMPUTE_TIMEOUT_MS` 默认 10s。

规则：

- 表/列名、类型、单位、主键、`verse_id` 的 `numeric(78,0)` + SQL 字符串表示、recompute 的 URL/端口/header/body 都是跨仓 ABI。改动必须同一次改动里同步前端代码与前端测试。线协议两端都有测试：`tests/recompute.test.ts` 与 `../OutrunDapp/tests/unit/data/recompute.test.ts`。
- 未知值一律 `null`，禁止用 `0` 或近似值顶替；schema 明确建模的真实零/空集除外（`volume_uasset_24h` 的真实零、空的 `treasury_assets`）。`size_uasset` 可为 NULL：NULL 表示从未计算，不是 0。前端 null 槽默认不渲染；不要为了填槽写占位值。
- 派生表不是真源：数据以链上/subgraph 读数为准，口径以代码、测试与合约入场 `require` 为准；表可由 backfill + lanes 重建。数据不一致就换源重读；口径不一致就查代码/合约，不要编解释性叙事。
- 本仓没有 `pnpm gates`、skill 路由或 lint 脚本；闸门是 `pnpm typecheck && pnpm test`。

## 2. 命令

前置：Node `>=26 <27`、pnpm 12.28、本地 Postgres 16（`docker compose`，宿主端口 5433）。

```bash
docker compose up -d --wait
pnpm install
cp .env.example .env          # 填 SUBGRAPH_URL_* 与 RECOMPUTE_TOKEN
pnpm migrate
pnpm dev                      # node --watch src/worker.ts
```

| 目的 | 命令 |
| --- | --- |
| 跑全部测试 | `pnpm test` |
| 跑单个测试文件 | `pnpm exec vitest run tests/price/market.test.ts` |
| 跑单个用例 | `pnpm exec vitest run tests/price/market.test.ts -t "用例名"` |
| 类型检查 | `pnpm typecheck`（`tsc --noEmit`） |
| 应用迁移 | `pnpm migrate` |
| 回填 | `pnpm backfill [--chain=<id>] [--limit=<rows>] [--rate=<rows/s>]` |
| 健康快照 | `pnpm health`（JSON 到 stdout；退出码 0 健康 / 2 不健康 / 1 探针自身失败） |
| 合成种子 | `pnpm seed --synthetic=<rows>`（必填；默认只允许本地库，远端需 `--allow-remote` 或 `SEED_ALLOW_REMOTE=1`） |

- **零构建**：Node 26 原生 type stripping 直接跑 `.ts`，没有 `build` 脚本、不产出 JS；相对 import 带 `.ts` 后缀。`erasableSyntaxOnly` 禁止 `enum`、`namespace`、参数属性等不可擦除语法。
- 生产部署用 `docker compose -f docker-compose.yml -f compose.prod.yml up -d --wait`：`compose.prod.yml` 是 bench 验证过的 4C/8G Postgres 参数，stock `docker-compose.yml` 只作本地默认。写热表的 per-table autovacuum 由迁移 `016_autovacuum_write_tables`（verse_metrics/verse_totals）和 `018_volume_bucket_autovacuum`（verse_volume_hour）应用。
- DB 套件依赖 `DATABASE_URL_TEST`。默认值是 unix socket 上的 `postgres:///outrun_test?host=/var/run/postgresql`；置空则 DB 套件跳过。`vitest.config.ts` 固定 `fileParallelism: false`，因为套件共享同一个测试库，`migrations.test` 会中途 `DROP SCHEMA public CASCADE`；不要并行化测试文件。
- 所有 runtime 脚本通过 `--env-file-if-exists=.env` 读 `.env`，没有 dotenv 依赖。
- 必需的 ENV：`DATABASE_URL`、`RECOMPUTE_TOKEN`、`SUBGRAPH_URL_421614` / `SUBGRAPH_URL_84532` / `SUBGRAPH_URL_11155111`。

## 3. 架构

进程边界：

- `src/worker.ts`：常驻写进程（backfill 是另一个人工运行的写 CLI）。持有定时 lanes、启动自检、30s 心跳、advisory lock 和 recompute server。`main()` 组装真实依赖；`startWorker()` 接收依赖注入，测试直接驱动。启动时先做 structure lane 的 readiness probe；任一链 indexer 未就绪就不写任何指标，按指数退避重试。
- `src/runtime.ts`：生产装配。读一次 `config/chains.json`（`readChainEntries` 解析后传给 `loadConfig` 复用），建 viem RPC 端口（按链的 `rpc.public` 顺序 failover，`rank: false`）、Graph reader、treasury readers、USD 快照。
- `src/backfill.ts`：独立 CLI，走自己的可恢复 cursor `sync_state.backfill_cursor`，与 structure lane 的实时 watermark 解耦。
- `src/health.ts`：只读快照 + 供 worker/backfill 写入状态记录的 helpers。
- `src/recompute.ts`：单 verse 的写后刷新端点，内部跑真实 lane，不做指标数学。
- `src/config.ts`：启动时用 zod 校验 ENV 与 `chains.json`，失败抛 `ConfigError`。

Lanes（`src/lanes/`）与职责（周期以源码常量为准；下表是当前值）：

| lane | 周期 | 写入 |
| --- | --- | --- |
| structure | 5 min | verse 身份、结构列、`local_supply`、`omni_*` |
| price | 10 min（`PRICE_LANE_MS`） | `verse_metrics.local_market_value_uasset` / `chain_market_cap_uasset` + `verse_totals.market_cap_uasset`；候选集 = 当前小时 + 上一个完整小时的 `VerseHourData` 桶 ∪ `dirty(price)`（按小时起点对齐，不是 `now-1h` 时间戳）；同一读写入 `verse_volume_hour`；`hour_bucket_state` 游标按 6h/轮分批补齐 25h 历史，是 rollup 判断覆盖的依据 |
| rollup | 1 h | `volume_uasset_24h`、`staking_apr`（volume 从本地 `verse_volume_hour` 求和，正常轮不再读 Graph 25h；仅当桶摄取游标落后于上一个完整小时（新库或停机）时按缺口补读，先 commit 再删 25h 前的桶） |
| treasury | 20 min | `treasury_assets`、`treasury_usd`、`treasury_as_of`；常规 pass 是 SQL 重估值（零 RPC），余额只在 first-sight/dirty 时读，价格用 price lane 刷新的缓存；治理事件失效 + dirty 重读；滚动窗口按目标周期（默认 1h）覆盖 `verse_totals` 一遍 |
| reconcile | 1 d | 抽样对账、补漏行、重读 `local_supply`、25h 桶对账（diff-only，修过的桶投 `dirty(price)`）；其余修复通过 `dirty(structure)` 交给 structure lane |

**单写者纪律**：每个 lane 只写自己拥有的列；reconcile 额外拥有漏行插入与每日 `local_supply` 重读，其余问题投 `dirty(lane)`，不要直接旁路写。`backfill` 是批量写入者，按同一套列定义和版本守卫写 structure/treasury 的列，并为 `price` 投 dirty（`treasury` 失败时投 `dirty(treasury)`）；`rollup` 没有 dirty lane。`recompute` 把目标 verse 强制喂给真实的 structure/price lane（scoped dirty store + 抑制环境扫描），不是第二套写入逻辑。

**ingest 层**：

- `src/ingest/graph.ts`：手写 GraphQL + fetch。keyset 分页按 `(lastActivityAt, id)`，Graph 每页上限 1000；`id_gt` 单独用会漏行，必须排空一个时间戳组再前进。verses 分页文档同时读 `_meta.block.number`（扫描水位用它）；Vault 页读 `_meta.block.timestamp`；`VerseHourData` 桶页不需要头。BigInt 字段只在 reader 转一次，永不经过 `Number`。
- `src/ingest/dirty.ts`：`(chain, verse, lane)` 重试队列。`takeDirty` 不 claim；失败才 `markDirtyFailed` 增加 attempts 并退避；`attempts >= 5`（`DIRTY_MAX_ATTEMPTS`）后 lanes 不再取，health 报告；treasury 的 parked 行不参与 gate。`invalidated_at` 保证读进行中到达的新事件不被 settle 吞掉。
- `src/ingest/gate.ts`：`backfill_done` 是派生状态，不是某个进程拥有的 flag。两个持久事实：`backfill_cursor.finished === true`，且没有可重试的 `dirty(treasury)`。gate 只开不关；worker 每个 treasury tick 重新推导。一次 `--limit` 或崩溃留下的半程 cursor 不会打开 gate；要等后续完整走到结尾。
- `src/ingest/watermark.ts`：实时扫描水位与 heartbeat 写入。

**金额与精度**：

- 金额路径全链路 BigInt；SQL 里是 `numeric(78,0)` 的十进制字符串；除法用整数运算，先乘后除，绝不经过 `Number` 或浮点。participants/holders 等整数计数可以用 `Number`。
- `verse_id` 是 uint256：跨 SQL/JSON 边界用十进制字符串，代码内用 `bigint`；任何 `Number(verseId)` 都是 bug。
- 列口径：`progress_sort` 是 0–100 的百分数（6 位小数）；`staking_apr` 是比率（前端 ×100）；`treasury_usd` 是 USD 6 位定点；`volume_uasset_24h`、`market_cap_uasset`、`size_uasset` 是 uAsset 18 位基本单位；`treasury_assets` 是 base-unit 整数字符串的 jsonb。
- `src/metrics/derive.ts` 是纯函数层，无 I/O；新增口径加在这里，并在 `tests/derive.test.ts` 配测试。

**null 语义**：

- 未知/读不到 = `null`，不是 0，也不是近似值。
- 跨链 market cap 是可读链的部分和：某条链读失败就跳过它，不要因一条链失败把整个值置 null；一条可读链都没有时保留已存值，从未计算过才是 null。
- treasury：持仓的白名单资产没有价格 → `treasury_usd = NULL`，不发布部分和；余额为 0 的资产不参与；白名单外资产不计入，但不会把值变 null。
- 缺失资产就是没有条目，不写零余额占位。

**数据库与运维细节**：

- `src/db.ts`：所有池 `statement_timeout = 5s`、`connectionTimeoutMillis = 1s`；worker 池 `max=8`（5 条 lane 与 loopback recompute 共享，长扫描可能占住客户端）。长扫描用 `queryLong`（120s、`SET LOCAL jit = off`）。死锁 `40P01` 只重试一次（`withDeadlockRetry`）。版本守卫比较数据库行时必须用 `readDatabaseNowPrecise()`（微秒精度），不要用 JS `Date`。
- `src/pacing.ts`：全进程共享一个 pacer，`WRITE_RATE` 按行版本计（不是 verse 数）；时钟从第一次写开始，空闲不积累信用，不允许突发。
- `src/ingest/hour-buckets.ts`：`VerseHourData` 桶的唯一读/写入口（price 摄取、rollup 补读、reconcile 对账共用同一 GraphQL 文档和 value-guarded upsert）。price 每轮写当前 + 上一完整小时的桶；`hour_bucket_state.through_hour` 由 6h/轮的缺口填充推进（每轮最多 6h），是 rollup 判断覆盖的唯一依据：静默小时没有桶行不等于缺数据。启动/停机的缺口按 6h/轮分批补齐；recompute 的 scoped 价格 lane 必须传 `ingestHourBuckets: false`，不能推进游标。
- advisory lock：第二个 worker 以退出码 78（`EX_CONFIG`，`WorkerBusyError`）结束；部署必须是单实例、先停旧再起新，supervisor 不要自动重启 78，直接告警。锁会话丢失时 `onFatal` 直接 exit 1：没有锁就一刻也不能写。
- 关闭：SIGINT/SIGTERM 先 abort lanes，让 round 在 checkpoint 退出；`SHUTDOWN_GRACE_MS` 30s，超时才强制退出。
- lane 不自我堆叠：上一轮没跑完的 tick 记为 skipped，不排队。
- `pnpm health` 的 `ok` = indexer ready + worker 心跳未过期 + 无滞后链 + 所有 lane 未 stale（超过 2× cadence）且 `lastError === null`。数据质量计数（null ratio、unpriced、reconcile 差异）不翻转 `ok`。
- 前端 auto 模式对 worker 新鲜度的判定只看 note 的 `ok` 和心跳年龄（`backfill_done` 另由 `sync_state` 判定）；SQL 超时/熔断等页面级降级另算。改了 worker 心跳 note 的结构等于改前端行为。

## 4. 配置（config/chains.json）

- 当前是三条测试网：421614（Arbitrum Sepolia）、84532（Base Sepolia）、11155111（Ethereum Sepolia，注册中心 hub）。链集合与地址也是跨仓契约：加链/换地址要同步 `../OutrunDapp/lib/web3/chains.ts`（`TESTNET_CHAIN_IDS`）与 `../OutrunDapp/deployments/`。
- 合约地址、chain id、RPC 列表与 `../OutrunDapp` 的 `lib/web3/chains.ts`、`lib/web3/browser-rpc.ts`、`deployments/<chainId>.json` 对齐。部署变化时手工重拷，不要运行时 import 前端。`subgraphUrl` 是空字符串，真实端点是 `SUBGRAPH_URL_<chainId>` 环境变量。
- `rpc.public` 是测试网/笔记本默认列表：第一项优先，其余 failover。生产部署必须换成专用服务端 RPC；Dapp 不允许把这张表合进它的服务端配置，本仓是测试网 ingestion 的显式例外。
- `treasuryWhitelist` 是七资产宇宙的逐链子集：只列该链上真实存在且地址可验证的资产。`priceFamily` 映射固定（UUSD/稳定币 = 1，`native` = ETH 家族 feed，`bnb` = BNB 家族 feed）；缺失 feed 绝不拿别的资产价格顶替；该资产有余额时，该 verse 的 `treasury_usd` 为 NULL。
- 当前测试网配置了三个 uAsset（18 位）。UBNB 当前无价：`UsdPriceTable.bnb` 是 `null`，`src/prices/usd-snapshot.ts` 只有一条 native/ETH feed 读取路径；给 UBNB 定价需要新增 `bnbUsdFeed` 配置与第二个 aggregator reader。
- 当前 native family 只在 11155111 定价：`NATIVE_FAMILY_CHAIN_ID = 11155111`，`chains.json` 里 421614 的 `nativeUsdFeed` 不读取。加第二个 native family 时必须把链 id 移进配置。
- `decimals` 是配置断言：backfill 会逐链抽样白名单资产的链上 `decimals()`；读成功且任一非 18 位会把 `omni_complete` 标 false（读失败只记日志）。

## 5. 迁移与运维红线

- 迁移是 `migrations/*.sql`，由打过补丁的 `node-pg-migrate` 应用：ledger 按插入顺序而不是 `run_on` 排序（`run_on` 是 wall-clock，时钟回拨会乱序）。补丁必须与依赖版本同步更新，并由 `tests/migrations.test.ts` 验证；没有重新证明补丁前不要升级/替换该依赖。
- 不要删除、重排或改写已应用的迁移；新变化追加新的编号迁移。
- 迁移不是热升级：先停 worker，再无 lane 写入地跑 `pnpm migrate`。当前 subgraph 必须暴露 `totalLeveragedDebt`，否则 worker 的 readiness probe 拒绝启动；迁移后跑一次 `pnpm backfill`，核对 `pnpm health` 与 gate。
- 重建派生表：truncate `verse_metrics` / `verse_totals` / `verse_volume_hour`，清空 `hour_bucket_state`（价格/rollup 的 25h 桶游标）与 `rollup_apr_state`（APR 水位/sweep），逐链清空整行 `sync_state`（`backfill_cursor` 与 `backfill_done` 都要清），并删除 `service_heartbeat` 的 `reconcile-start` / `reconcile-lane`（释放日闸门与轮转游标）。只清 cursor 不够，因为 gate 只开不关，前端会继续读半空表。
- 完整重建 = `pnpm backfill` 加一个 worker/reconcile 周期。backfill 写身份/结构行、`verse_totals` 的 identity/size 和 treasury 余额（失败投 `dirty(treasury)`），并为每行投 `dirty(price)`；price/omni/volume/APR 列由 lanes 与每日 reconcile 补齐。
- `pnpm backfill --limit` 的最小值是 1000（一页 Graph）；它是页粒度的软上限，可能越过一页后停止。
- `pnpm seed` 写入的行与真实数据不可区分：默认拒绝非本地数据库，别在共享库上随手跑。

## 6. 改动纪律

- 新指标先决定归属：逐链值进 `verse_metrics`，verse 级聚合进 `verse_totals`。不要在两处同时维护同一数值。
- 新指标的落地清单：`metrics/derive.ts` 纯函数（BigInt）→ 所属 lane → 迁移 → 若进入排序键则登记 `src/health.ts` 的 `SORT_KEY_COLUMNS` / `VERSE_SORT_KEY_COLUMNS` 与文档口径 → 前端读取点与测试。
- 指标列的修复路径是 `dirty` + 所属 lane 的重算；手工只用于清理 parked `dirty` 行，不要手工改指标列：会绕过版本守卫并使派生表与链上脱节。
- DB 套件用 `describe.skipIf` / `it.skipIf` 跟随 `DATABASE_URL_TEST`。
- 代码注释只写当前行为、不变量和当前原因；不得引用文档，不得写历史、历史决策或遗留语义。改行为时同步改代码、注释、测试与文档。
