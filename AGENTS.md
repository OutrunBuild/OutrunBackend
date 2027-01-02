# AGENTS.md — OutrunBackend

本仓包含 verse 指标 worker 与 Season 1 空投运行时（Airdrop API、Signer Service、airdrop-reconcile）。与 `../OutrunDapp` 独立、运行时不 import 前端；指标链事实在 `config/chains.json`，Airdrop 链配置来自 `AIRDROP_*`。系统模型见 `docs/spec.md`，本文件只放跨仓 ABI、命令、配置不变量和红线。

**写作规则：本文件与代码注释只描述当前状态，不写历史、历史决策或遗留语义。代码、测试、文档三者必须对齐；测试是可执行的契约。唯一例外是 `docs/adr/`：它记录决策的理由与历史。**

## 1. 跨仓契约

Dapp 目标仅经服务端消费四个面：只读 Metrics API、可配置 recompute 端点、Airdrop API `/v1/airdrop/*`、Account API（`/v1/referral/*` 与 `/v1/notify/*`）。浏览器不得直接访问或持有 token。生产 Vercel 不连接 Postgres；本地/测试保留只读直连回退。细节见 `docs/spec.md` §1–§2、§8–§9、§12–§15。

**1）只读 Metrics API。** `127.0.0.1:4181`（`src/metrics-api.ts`），Bearer 鉴权，生产经 Tunnel + Access；只读 `.env.metrics-api` 与 `outrun_ro`（`METRICS_API_DATABASE_URL`），执行闸门与 USD 折算，返回原始行、`prices`（8 位十进制字符串）与 `rankedAssets`；Dapp 持有 `CURSOR_SECRET` 游标，API 收 `position.seg`。Dapp 经 `OUTRUN_METRICS_API_URL`/`TOKEN` + Access 调用，降级 `api → graph(search) → live → none`；本地保留 `db` 回退，Vercel 禁配 `DATABASE_URL`。契约见 `contracts/metrics-api.json`、`tests/contracts/`。

数据库契约：
- `verse_metrics`：每 `(chain_id, verse_id)` 一行，逐链值（排序键、progress、local supply、per-chain market）。
- `verse_totals`：每 verse 一行，跨链聚合与 verse 级字段（`market_cap_uasset`、`size_uasset`、`omni_*`、`volume_uasset_24h`、`staking_apr`、`treasury_*`）。
- `sync_state.backfill_done`：Metrics API 闸门，逐链为 true；另要求 `worker` 心跳未过期（默认 1h）且 `note` 为 null 或 `ok !== false`。
- `service_heartbeat`：`id='worker'` 的 `beat_at` + `note`（`{ ok, reason, lanes }`，`lanes` 为 lane→`lastError|null`）判断活跃度；改 `note` 结构即改前端行为。

**2）`POST http://127.0.0.1:4176/recompute`。** 回环监听（容器内 `RECOMPUTE_HOST=0.0.0.0`，宿主只发 `127.0.0.1:4176`），token 恒时比较不记日志。契约见 `contracts/recompute.json`：header `x-recompute-token`，body `{ chainId, verseId: string }`，返回 `200 { ok: true }`。生产经 `OUTRUN_RECOMPUTE_URL`、`RECOMPUTE_TOKEN` + Access 调用；客户端超时 2.5s、失败不抛。

**3）Airdrop API。** `127.0.0.1:4177`，Tunnel + Access 暴露 `/v1/airdrop/*`；无私钥，签名走 Signer Service，回执由 `airdrop-reconcile` 补齐。路径/字段/错误码/状态枚举为跨仓 ABI（`docs/spec.md` §12）。

**4）Account API。** `127.0.0.1:4178`，Tunnel + Access 暴露 `/v1/referral/*` 与 `/v1/notify/*`（推荐短码 + Telegram 通知绑定/状态/解绑，契约 `contracts/account-api.json`）；`pnpm notify-worker` 单实例长轮询 Bot 并跑三类链上扫描器（`docs/spec.md` §13、§15）。

规则：

- 表/列名、类型、单位、主键、`verse_id` 的 `numeric(78,0)` + SQL 字符串表示、Metrics API 响应/游标、recompute 端口/header/body 都是跨仓 ABI；改动同步前端代码与测试。线协议测试见 `tests/contracts/`。
- `verse_id` 是 uint256：跨 SQL/JSON 边界用十进制字符串，代码内用 `bigint`；任何 `Number(verseId)` 都是 bug。金额路径全链路 BigInt，SQL 里是 `numeric(78,0)` 十进制字符串，绝不经过 `Number` 或浮点。
- 未知值一律 `null`，禁止用 `0` 或近似值顶替；schema 明确建模的真实零/空集除外（`volume_uasset_24h` 的真实零、空的 `treasury_assets`）。`size_uasset` 可为 NULL：NULL 表示从未计算，不是 0。前端 null 槽默认不渲染；不要为了填槽写占位值。列口径与完整 null 语义见 `docs/spec.md` §2。
- 派生表不是真源：数据以链上/subgraph 读数为准，口径以代码、测试与合约入场 `require` 为准；表可由 backfill + lanes 重建。数据不一致换源重读，口径不一致查代码/合约，不编叙事。

## 2. 命令

前置：Node `>=26 <27`、pnpm 12.28、本地 Postgres 16（`docker compose`，宿主端口 5433）。

```bash
docker compose up -d --wait
pnpm install
cp .env.example .env          # 填 DATABASE_URL、SUBGRAPH_URL_* 与 RECOMPUTE_TOKEN；.env.local 可覆盖
pnpm migrate
pnpm dev                      # node --watch src/worker.ts
```

| 目的 | 命令 |
| --- | --- |
| 本地闸门 | `pnpm check`（typecheck + lint + invariants + test） |
| 交付闸门 | `pnpm verify`（typecheck + lint + invariants + coverage） |
| 红线检查 | `pnpm invariants`（金额/verse_id 转换、迁移哈希、lane import 边界、跨仓 chain/address） |
| 追加迁移哈希 | `pnpm invariants:update`（只追加新文件；不会改写已登记哈希） |
| 依赖审计 | `pnpm audit:deps`（生产依赖 advisory + `docs/security/accepted-advisories.json`） |
| 跑全部测试 | `pnpm test` |
| 跑单个测试文件 | `pnpm exec vitest run tests/price/market.test.ts` |
| 跑单个用例 | `pnpm exec vitest run tests/price/market.test.ts -t "用例名"` |
| 类型检查 | `pnpm typecheck`（`tsc --noEmit`） |
| Lint/格式检查 | `pnpm lint`（`biome check .`） |
| 应用 lint/格式修复 | `pnpm lint:fix`（`biome check --write .`） |
| 覆盖率报告 | `pnpm coverage`（`vitest run --coverage`） |
| 安装 git hooks | `pnpm hooks`（`lefthook install --force`，尊重 `core.hooksPath`；pre-commit Biome + pre-push verify） |
| 应用迁移 | `pnpm migrate` |
| Airdrop 进程 | `pnpm airdrop-api`、`pnpm signer-service`、`pnpm airdrop-reconcile [--once]` |
| Account / Metrics / Notify | `pnpm account-api`（4178）、`pnpm referral:backup`、`pnpm referral:restore`、`pnpm metrics-api`（4181，`.env.metrics-api`）、`pnpm notify-worker` |
| 回填 | `pnpm backfill [--chain=<id>] [--limit=<rows>] [--rate=<rows/s>]` |
| 健康快照 | `pnpm health`（JSON 到 stdout；退出码 0 健康 / 2 不健康 / 1 探针自身失败） |
| 健康告警 | `pnpm health:alert`（healthchecks.io ping；可选 webhook/Telegram；`--dry-run`） |
| 合成种子 | `pnpm seed --synthetic=<rows>`（必填；默认只允许本地库，远端需 `--allow-remote` 或 `SEED_ALLOW_REMOTE=1`） |

- 本仓没有 `pnpm gates`、skill 路由。内环 `pnpm check`；交付前 `pnpm verify`。CI 跑 `pnpm audit:deps`、`pnpm verify`、Docker 镜像构建与 `docker compose ... config` 校验并上传覆盖率；密钥扫描由 GitHub 原生 Secret Scanning 与 Push Protection 负责。
- 跨仓契约 fixture 在 `contracts/`，由 `tests/contracts/` 守护；前端 vendored 副本在 `../OutrunDapp/contracts/outrun-backend/`，`pnpm invariants` 在两个 checkout 都存在时逐文件对比。
- **零构建**：Node 26 原生 type stripping 直接跑 `.ts`，没有 `build` 脚本、不产出 JS；相对 import 带 `.ts` 后缀。`erasableSyntaxOnly` 禁止 `enum`、`namespace`、参数属性等不可擦除语法。
- 测试按域放在 `tests/`（`price/`、`structure/`、`worker/`、`reconcile/`、`treasury/`、`rollup/`、`properties/`、`contracts/`、`airdrop/`、`referral/`、`notify/`、`metrics-api/`）。DB 套件用 `DATABASE_URL_TEST`（默认本地 unix socket `outrun_test`，置空跳过）。`vitest.config.ts` 固定 `fileParallelism: false`（共享测试库且 `migrations.test` 会重建 schema）。
- 所有 runtime 脚本按顺序读 `.env` 和 `.env.local`，没有 dotenv 依赖；Metrics API 只读 `.env.metrics-api` 与 `.env.metrics-api.local`，Signer 只读 `.env.signer` 与 `.env.signer.local`。
- 指标 worker 必需 ENV：`DATABASE_URL`、`RECOMPUTE_TOKEN`、`SUBGRAPH_URL_421614` / `SUBGRAPH_URL_84532` / `SUBGRAPH_URL_11155111`；Metrics API 用 `METRICS_API_*`（`.env.metrics-api.example`）。Airdrop 运行时配置与生产强制项见 `docs/spec.md` §12。
- 本地/自托管用 `docker compose -f docker-compose.yml -f compose.prod.yml up -d --wait`；生产托管 Postgres 不运行 compose Postgres。recompute 仅发布 `127.0.0.1:4176:4176`；entrypoint 把退出码 78 映射为 0。部署单实例、先停旧再起新，supervisor 不自动重启 78（`docs/spec.md` §8–§9）。

## 3. 进程边界与 lane 归属

| 进程 | 职责 |
| --- | --- |
| `src/worker.ts` + `src/worker/` | 常驻写进程。`src/worker/runtime.ts` 组装 `startWorker`：定时 lanes、启动自检、30s 心跳、advisory lock、loopback recompute server；`status.ts`/`lifecycle.ts`/`constants.ts`/`types.ts` 放无状态 helpers 与类型；`src/worker.ts` 是入口（真实装配、信号处理、`SHUTDOWN_GRACE_MS` 强制退出）。 |
| `src/runtime.ts` | 生产依赖装配：读一次 `config/chains.json`，建 viem RPC 端口（按 `rpc.public` 顺序 failover，`rank: false`）、Graph reader、treasury readers、USD 快照。 |
| `src/backfill.ts` | 独立 CLI，走自己的可恢复 cursor `sync_state.backfill_cursor`，与实时 watermark 解耦。 |
| `src/health.ts` + `src/health/` | 只读快照：`snapshot.ts` 生成报告，`parse.ts` 解析心跳 note，`records.ts` 写状态记录。 |
| `src/recompute.ts` | 单 verse 的写后刷新端点，内部跑真实 lane，不做指标数学。 |
| `src/airdrop-api.ts`、`src/signer-service.ts`、`src/airdrop-reconcile.ts` | 独立 Airdrop API（4177）、Signer Service（4180）和 finalized 扫链进程；边界见 `docs/spec.md` §12。 |
| `src/account-api.ts`、`src/notify-worker.ts` | 独立 Account API（4178：`/v1/referral/*` + `/v1/notify/*`）与单实例 Telegram 长轮询通知 worker；边界见 `docs/spec.md` §13、§15。 |
| `src/seed.ts` | 合成种子；默认拒绝非本地库。 |
| `src/config.ts` | 启动时用 zod 校验 ENV 与 `chains.json`，失败抛 `ConfigError`。 |

Lane 实现位于 `src/lanes/<name>/`，`src/lanes/<name>.ts` 只做公开面 re-export。

| lane | 周期 | 写入 |
| --- | --- | --- |
| structure | 5 min | verse 身份、结构列、`local_supply`、`omni_*` |
| price | 10 min（`PRICE_LANE_MS`） | `verse_metrics.local_market_value_uasset` / `chain_market_cap_uasset` + `verse_totals.market_cap_uasset`；同一读写入 `verse_volume_hour` |
| rollup | 1 h | `volume_uasset_24h`、`staking_apr` |
| treasury | 20 min | `treasury_assets`、`treasury_usd`、`treasury_as_of` |
| reconcile | 1 d | 抽样对账、补漏行、重读 `local_supply`、25h 桶对账 |

**单写者纪律**：每个 lane 只写自己拥有的列；reconcile 额外拥有漏行插入与每日 `local_supply` 重读，其余问题投 `dirty(lane)`，不要直接旁路写。`backfill` 是批量写入者，按同一套列定义和版本守卫写 structure/treasury 的列，并为 `price` 投 dirty（`treasury` 失败时投 `dirty(treasury)`）；`rollup` 没有 dirty lane。`recompute` 把目标 verse 强制喂给真实的 structure/price lane（scoped dirty store + 抑制环境扫描），不是第二套写入逻辑。读路径、Graph 分页、dirty/gate/watermark 的当前行为见 `docs/spec.md` §3–§5。

## 4. 配置不变量（config/chains.json）

- 当前是三条测试网：421614（Arbitrum Sepolia）、84532（Base Sepolia）、11155111（Ethereum Sepolia，注册中心 hub）。链集合与地址也是跨仓契约：加链/换地址要同步 `../OutrunDapp/lib/web3/chain-ids.ts`（`TESTNET_CHAIN_IDS`）与 `../OutrunDapp/deployments/`。
- 合约地址、chain id 与 `../OutrunDapp` 的 `lib/web3/chain-ids.ts`、`deployments/<chainId>.json` 对齐；`rpc.public` 以 `lib/web3/browser-rpc.ts` 为参照，当前 11155111 第二项不同（本仓 `sepolia.drpc.org`，Dapp `1rpc.io/sepolia`）。部署变化时手工重拷，不要运行时 import 前端。`subgraphUrl` 是空字符串，真实端点是 `SUBGRAPH_URL_<chainId>` 环境变量。
- `rpc.public` 是测试网/笔记本默认列表：第一项优先，其余 failover。生产部署必须换成专用服务端 RPC；Dapp 不允许把这张表合进它的服务端配置，本仓是测试网 ingestion 的显式例外。
- `treasuryWhitelist` 是七资产宇宙的逐链子集：只列该链上真实存在且地址可验证的资产。`priceFamily` 映射固定（UUSD/稳定币 = 1，`native` = ETH 家族 feed，`bnb` = BNB 家族 feed）；缺失 feed 绝不拿别的资产价格顶替；该资产有余额时，该 verse 的 `treasury_usd` 为 NULL，不发布部分和。
- `decimals` 是配置断言：backfill 会逐链抽样白名单资产的链上 `decimals()`；读成功且任一非 18 位会把 `omni_complete` 标 false（读失败只记日志）。
- 当前值（三条链的三个 uAsset、UBNB 无价、native family 只在 11155111 定价）与完整规则见 `docs/spec.md` §7.2。给 UBNB 定价需要新增 `bnbUsdFeed` 配置与第二个 aggregator reader；加第二个 native family 时必须把链 id 移进配置。

## 5. 迁移与运维红线

- 迁移是 `migrations/*.sql`，由打过补丁的 `node-pg-migrate` 应用：ledger 按插入顺序而不是 `run_on` 排序（`run_on` 是 wall-clock，时钟回拨会乱序）。补丁必须与依赖版本同步更新，并由 `tests/migrations.test.ts` 验证；没有重新证明补丁前不要升级/替换该依赖。
- 首次共享部署前只维护完整基线 `migrations/001_init.sql`；重塑基线须在同一变更更新 `migrations/.manifest.json` 并重建旧本地库。`pnpm invariants:update` 只追加新文件，不改已有哈希。
- 首次共享部署后进入 append-only：不得删除、重排或改写已应用迁移；新变化追加编号文件并运行 `pnpm invariants:update`。已记录哈希变化会使 `pnpm invariants` 失败。
- 迁移不是热升级：先停 worker，再无 lane 写入地跑 `pnpm migrate`。当前 subgraph 必须暴露 `lastActivityAt`、`totalLeveragedDebt` 与 `totalCreditInterest`，且最新 verse 的 `lastActivityAt` 非零，否则 worker 的 readiness probe 拒绝启动；迁移后跑一次 `pnpm backfill`，核对 `pnpm health` 与 gate。
- 重建派生表：只清 `sync_state.backfill_cursor` 不够——gate 只开不关，前端会继续读半空表；完整重建 = `pnpm backfill` 加一个 worker/reconcile 周期。truncate/clear 清单见 `docs/spec.md` §10。
- `pnpm backfill --limit` 的最小值是 1000（一页 Graph）；它是页粒度的软上限，可能越过一页后停止。
- `pnpm seed` 写入的行与真实数据不可区分：默认拒绝非本地数据库，别在共享库上随手跑。
- 单实例：worker 持 advisory lock，第二个实例以退出码 78（`EX_CONFIG`，`WorkerBusyError`）结束；锁会话丢失时 `onFatal` 直接 exit 1。部署先停旧再起新，supervisor 不要自动重启 78，直接告警。
- 关闭：SIGINT/SIGTERM 先 abort lanes，让 round 在 checkpoint 退出；`SHUTDOWN_GRACE_MS` 30s，超时才强制退出。lane 不自我堆叠：上一轮没跑完的 tick 记为 skipped，不排队。

## 6. 改动纪律

- 新指标先决定归属：逐链值进 `verse_metrics`，verse 级聚合进 `verse_totals`。不要在两处同时维护同一数值。
- 新指标的落地清单：`metrics/derive.ts` 纯函数（BigInt）→ 所属 lane → 迁移（首次共享部署前更新基线，之后追加迁移）→ 若进入排序键则登记 `src/health/snapshot.ts` 的 `SORT_KEY_COLUMNS` / `VERSE_SORT_KEY_COLUMNS` 与 `docs/spec.md` 口径 → 前端读取点与测试。
- 指标列的修复路径是 `dirty` + 所属 lane 的重算；手工只用于清理 parked `dirty` 行，不要手工改指标列：会绕过版本守卫并使派生表与链上脱节。
- DB 套件用 `describe.skipIf` / `it.skipIf` 跟随 `DATABASE_URL_TEST`。
- 代码注释只写当前行为、不变量和当前原因；不得引用文档，不得写历史、历史决策或遗留语义。改行为时同步改代码、注释、测试与 `docs/spec.md`；本文件只放规则，不复制系统模型。
