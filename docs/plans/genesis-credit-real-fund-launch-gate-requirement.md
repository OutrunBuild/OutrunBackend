# 需求草案：创世真实资金成盘门槛与 GenesisCredit 子上限（OutrunBackend）

> 状态：已实现于当前工作树，待上游合约与子图部署后联调。
> 迁移说明（2026-12-29）：开发阶段迁移已合并为单基线 `migrations/001_init.sql`，下文 `019_credit_interest.sql` 仅作为当时的实现记录保留。
> 上游真源：`../Memeverse/docs/requirements/genesis-credit-real-fund-requirement.md` 与合入后的 `../Memeverse/docs/spec/**`；子图真源在 `../OutrunDapp/subgraph/**`。本仓契约见 `docs/spec.md`、`contracts/schema.json`、`migrations/.manifest.json`。

## 1. 结论：后端需要改，但只需最小改动面

**需要改的原因只有一个**：前端发现页的 `progress` 排序与 DB 卡片读数直接消费本仓 `verse_metrics.progress_sort`（见 `../OutrunDapp/lib/data/metrics-repository.ts:170`、`:476-517`、`components/discovery/economy-card.tsx:78-140`、`lib/data/verse-sort.ts:17-25`）。新规则要求成盘进度按真实资金计算：

```text
totalRealFunds = totalGenesisFunds + (totalLeveragedInterest - totalCreditInterest)
progress = totalRealFunds * 100 / threshold（6 位小数截断，保留饱和上限）
```

当前本仓：

- `src/ingest/graph.ts:144-156` 的 `VERSE_FIELDS` 与 `VerseRow` 没有 `totalCreditInterest`；
- `src/metrics/derive.ts:60-76` 的 `progressOf` 为 `max(normal, leverage) / threshold × 100`；
- `src/lanes/structure/thresholds.ts:21-24` 的批量 SQL 同样使用 `GREATEST(m.genesis_raised, m.leverage_interest)`；
- `verse_metrics` 没有 Credit 分栏列。

若后端不改，DB 主读路径无法知道 Credit 占比，纯 Credit 刷量盘仍会按旧 `max(normal, leverage)` 取得高进度并排到前面；Dapp 若要绕开，只能放弃 `verse_metrics` 主路径改为每页实时读子图/链上，破坏现有 DB → Graph → live 降级阶梯。因此在当前产品架构下，后端不能零改动。

同时必须明确**不需要的改动**：

- 本仓不保存合约 ABI，也不直接调用 POLend / Launcher 的新接口（`src/lanes/structure/ports.ts` 里既有内联 ABI 只读 `fundMetaDatas` 与 `getMemeverseByVerseId`，本次均不变）。因此**不需要同步 `IPOLend` / `IMemeverseLauncher` ABI**；上游跨仓清单里的这一条只适用于消费新 ABI 的下游（Dapp），不落到本仓代码。
- 不在 `verse_totals` 新增 `credit_interest`：Dapp 的进度排序与阈值反推走逐链 `verse_metrics`，`size_uasset` / `omni_raised` 公式与数据结构保持不变。
- 不新增 `total_real_funds`、`total_credit_interest`、`meet_min_total_fund`、`remaining_additional_credit_interest` 存储列：前三个由 `credit_interest` + 现有列 + 阈值派生，最后一个由 Dapp 实时调用 POLend `getLeveragedDebtInfo` 读取（写入 Postgres 会陈旧）。
- 不改 `FundraisingLegs` 共享结构体、不改 `price` lane（市场市值公式仅用 `normal + leverageDebt + preorder`，与 Credit 无关）；仅在进度计算 helper 上增加 `credit` 入参。
- `seed.ts` 不必改生产路径：新列有 `DEFAULT 0`；仅测试夹具需要非零 Credit 时再补 seed 示例行。
- 不改 `getDebtCapBaseByVerseId`、`previewPreorderCapacity`、市场市值、`size_uasset`、前端降级阶梯。

## 2. 跨仓数据依赖

### 2.1 子图（`../OutrunDapp/subgraph/**`）先升级

- `Verse` 实体新增 `totalCreditInterest: BigInt!`；`totalLeveragedInterest` 继续累计 direct + credit 两部分；`handleLeveragedGenesis` 只加 `totalLeveragedInterest`，`handleLeveragedGenesisWithCredit` 同时加 `totalLeveragedInterest` 与 `totalCreditInterest`；`totalLeveragedDebt` 读数不变。
- 本仓 GraphQL 查询同步选择 `totalCreditInterest`；旧子图缺少该字段时 readiness probe 阻止 worker 启动，避免写入半初始化数据。

### 2.2 本仓共享 Postgres 契约

新增迁移 `migrations/019_credit_interest.sql`（只追加，不修改已应用迁移；完成后执行 `pnpm invariants:update` 刷新 `.manifest.json`）：

```sql
ALTER TABLE verse_metrics ADD COLUMN credit_interest numeric(78,0) NOT NULL DEFAULT 0;
-- 让已有杠杆行从升级后的子图重读 Credit 分栏；worker 在 readiness 通过前不会消费这些 dirty 行。
INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
SELECT chain_id, verse_id, 'structure', 0, now()
FROM verse_metrics
WHERE leverage_interest > 0
ON CONFLICT (chain_id, verse_id, lane) DO NOTHING;
```

`contracts/schema.json` 仅在 `tables.verse_metrics` 增加 `"credit_interest": "numeric(78,0)"`。

## 3. 最小代码改动清单

### 3.1 `src/metrics/derive.ts`

- 保持 `FundraisingLegs` 与 `sizeOf`、`storedLeverageDebt`、市场市值函数不变。
- 新增 `realFundsOf(legs, credit) = legs.normal + legs.leverage - credit`。
- `progressOf(legs, threshold, credit)` 改为使用 `realFundsOf`（调用方必须显式传 `credit`，保持类型检查覆盖全部调用点），保留：
  - `threshold === null || threshold <= 0` 返回 `null`；
  - 真实 0 返回 `0.000000`；
  - 6 位小数截断与 `PROGRESS_MAX_SCALED = 999999999999.999999` 饱和；
  - 不做负值钳制吞掉上游 `credit > leverage` 异常，由测试和契约保证 `0 <= credit <= leverage`。

### 3.2 `src/ingest/graph.ts` 与 readiness

- `VERSE_FIELDS` 增 `totalCreditInterest`；`VerseRow` 增 `creditInterest: bigint`；`GraphVersePayload` 增 `totalCreditInterest: string`；`decodeVerse` 增 `creditInterest: BigInt(payload.totalCreditInterest)`。
- `src/lanes/structure/readiness.ts`：`READINESS_QUERY` 增选 `totalCreditInterest`，错误文案同步；worker 启动自检与 structure lane round-start 复用同一 probe。
- `docs/spec.md` §2、§3、§9、§10 同步字段、进度公式、readiness 字段与迁移/回填操作顺序。

### 3.3 写入、批量与对账链路

| 文件 | 必要改动 |
|---|---|
| `src/lanes/structure/thresholds.ts` | `PROGRESS_BATCH_WRITE_SQL` 分子改为 `m.genesis_raised + m.leverage_interest - m.credit_interest`；保留 6 位截断与饱和上限；`WHERE ...` 与分页逻辑不变。 |
| `src/lanes/structure/write.ts` | `UPSERT_VERSE_SQL` 增 `credit_interest` 列及 `ON CONFLICT` 更新；参数传入 `verse.creditInterest.toString()`；`progressOf(legs, threshold, verse.creditInterest)`。`UPSERT_TOTALS_SQL` 与 sibling 汇总不变。 |
| `src/backfill.ts` | `UPSERT_GUARDED_SQL` 增 `credit_interest` 列/占位参数/更新；`progressOf(legs, threshold, verse.creditInterest)`。`UPSERT_TOTALS_SQL`（`size_uasset`、`omni_*`）不变。 |
| `src/lanes/reconcile/sql.ts` | `CANDIDATE_COLUMNS` 增 `m.credit_interest::text AS credit_interest`；`INSERT_MISSING_SQL` 列清单与 `VALUES` 增 `credit_interest`。 |
| `src/lanes/reconcile/types.ts` | `CandidateRow` 增 `credit_interest: string`。 |
| `src/lanes/reconcile/structure.ts` | `diffStructure` 比较 `row.credit_interest !== graphRow.creditInterest.toString()` 并登记漂移字段；`progressOf(legs, threshold, graphRow.creditInterest)`。 |
| `src/lanes/reconcile/missing.ts` | `INSERT_MISSING_SQL` 参数列表补 `graphRow.creditInterest.toString()`；`progressOf(legs, threshold, graphRow.creditInterest)`。 |

明确不改：

- `src/lanes/structure/scan.ts` / `types.ts`：sibling 只用于 `size_uasset` / `omni_*`，不需要 Credit 列；
- `src/lanes/price/**`：`FundraisingLegs` 不变，市场市值公式不变；
- `src/seed.ts`：列默认 0 即可运行（测试需要非零 Credit 时再扩展 seed）；
- `src/health/snapshot.ts`：`SORT_KEY_COLUMNS` 仍为 `progress_sort`，列名不变。

## 4. 列表派生口径（不改表结构）

Dapp 从 `verse_metrics` 直接读取新列后派生：

- 逐链 `totalRealFunds = genesis_raised + (leverage_interest - credit_interest)`；
- `totalCreditInterest = credit_interest`；
- `progress_sort` 即为 `totalRealFunds / threshold * 100`；
- `meetMinTotalFund` 由 `progress_sort >= 100` 或重读阈值比较（阈值由 Dapp 现有路径读取）；
- `remainingAdditionalCreditInterest` 由 Dapp 详情页实时读 POLend `getLeveragedDebtInfo(verseId)`，不经过本仓持久化。

纯 Credit 行（`genesis_raised=0` 且 `leverage_interest=credit_interest`）真实资金为 0，`progress_sort='0.000000'`，不会排入接近成盘前列。

## 5. 测试与文档

- `tests/derive.test.ts`、`tests/properties/derive.test.ts`：`realFundsOf` / `progressOf(legs, threshold, credit)` 覆盖纯真实、纯 Credit、混合、Credit 满额、`threshold<=0/null`、饱和值与属性 `credit` 增加只会降低/保持进度（固定 `leverage`）。
- `tests/structure/thresholds.test.ts`：SQL 批量按 `genesis + leverage - credit` 更新；纯 Credit 行得 `0.000000`；阈值变更批处理保留。
- `tests/structure/writes.test.ts`：`credit_interest` 写入与冲突更新。
- `tests/reconcile/missing.test.ts`、`diff.test.ts`、`omni.test.ts`、`supply.test.ts`：`credit_interest` 插入、漂移检测与修复；`omni_*`/`size_uasset` 断言保持不变。
- `tests/ingest.test.ts`：GraphQL 投影包含 `totalCreditInterest`，payload 解析与字段缺失失败路径。
- `tests/backfill.test.ts`、`tests/structure/readiness.test.ts`、`tests/contracts/schema.test.ts`、`tests/migrations.test.ts`、`tests/docs.test.ts`：回填列值、readiness 新字段、schema 列、迁移 manifest 与文档口径。
- `tests/health.test.ts` 等不需要改变行为预期（`progress_sort` 列名与 null 语义不变）；`price` 测试不需要改。
- `docs/spec.md` 与 `contracts/schema.json` 同步；`pnpm invariants:update` 仅登记新迁移。

## 6. 验收与上线顺序

1. 上游 Memeverse 合约合入并部署；`OutrunDapp` 子图升级并重新索引，暴露 `totalCreditInterest`。
2. 本仓冻结旧 worker，执行 `migrations/019_credit_interest.sql` 与 `contracts/schema.json` 对齐；`pnpm invariants:update` → `pnpm check`。
3. 启动 worker 前确认 readiness 能查询 `totalCreditInterest`；执行 `pnpm backfill` → 启动 worker → `pnpm health` 核对。
4. 验收数值：子图 `totalGenesisFunds=30e18`、`totalLeveragedInterest=40e18`、`totalCreditInterest=20e18`、阈值 `50e18` 时，`credit_interest=20e18`、`progress_sort=100.000000`（`realFunds=(30+40-20)e18=50e18`；旧 `max(30,40)` 会错误得到 `80.000000`）；纯 Credit 行 `progress_sort=0.000000`；Dapp DB 路径排序与卡片展示一致。
5. `pnpm verify` 通过；DB 套件（`DATABASE_URL_TEST`）验证迁移、回填、对账和 readiness。
