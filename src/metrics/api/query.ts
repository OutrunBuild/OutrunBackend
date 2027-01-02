// Ranked-query data layer for the Metrics API. The SQL shapes, probes,
// empty-page fallback and cross-asset merge are ported from OutrunDapp's
// direct-Postgres metrics repository so API mode and the local db fallback
// return the same row ordering and cursor boundaries.
import type { Logger } from 'pino';

import { logger as defaultLogger } from '../../logger.ts';
import {
  CROSS_ASSETS,
  type CrossAsset,
  DEFAULT_SORT,
  type Mode,
  type Order,
  type RankedPosition,
  type SortDefinition,
  type SortKey,
  SORT_DEFINITIONS,
  type Stage,
  type VerseCursorSegment,
} from './contract.ts';
import { MetricsApiError } from './errors.ts';
import { GateNotReadyError, GateReadError, type MetricsGate } from './gate.ts';
import { emptyRankingPrices, type RankingPriceReader, type RankingPrices } from './price.ts';
import {
  QueryAbortedError,
  QueryDataError,
  QueryTimeoutError,
  type QueryExecutor,
} from './query-executor.ts';

const MIN_FALLBACK_BUDGET_MS = 1_000;
const PROBE_CACHE_LIMIT = 512;

export type RankedQueryParams = {
  chainId: number;
  stage: Stage;
  mode: Mode;
  sort: SortKey;
  order: Order;
  limit: number;
  overfetch: number;
  position: RankedPosition | null;
};

export type RankedRowsOutcome =
  | {
      kind: 'rows';
      sortApplied: SortKey;
      fallbackToDefault: boolean;
      rankedAssets: CrossAsset[] | null;
      rows: readonly Record<string, unknown>[];
      prices: RankingPrices;
    }
  | { kind: 'fallback'; reason: 'unpriced-asset' };

export type QueryBudget = {
  deadlineAt: number;
  isAborted: () => boolean;
};

export type RankedQueryServiceDeps = {
  db: QueryExecutor;
  gate: MetricsGate;
  priceReader: RankingPriceReader;
  chainIds: readonly number[];
  probeTtlMs: number;
  now?: () => number;
  logger?: Logger;
};

export type RankedQueryService = {
  ranked(params: RankedQueryParams, budget: QueryBudget): Promise<RankedRowsOutcome>;
  totals(budget: QueryBudget): Promise<{ deployedVerseCount: number }>;
  clearCaches(): void;
};

type BuiltQuery = { text: string; values: readonly unknown[] };

type QueryBuilder = {
  param: (value: unknown, cast: string) => string;
  values: unknown[];
};

function createBuilder(): QueryBuilder {
  const values: unknown[] = [];
  return {
    values,
    param(value, cast) {
      values.push(value);
      return `$${values.length}::${cast}`;
    },
  };
}

const TOTALS_CARD_COLUMNS = [
  'verse_id',
  'raise_asset',
  'flash_genesis',
  'landed_chain_ids',
  'market_cap_uasset',
  'size_uasset',
  'omni_raised',
  'omni_holders',
  'volume_uasset_24h',
  'staking_apr',
  'treasury_usd',
] as const;

const TOTALS_JOIN_COLUMNS = TOTALS_CARD_COLUMNS.filter((column) => column !== 'verse_id');

const METRICS_CARD_COLUMNS = [
  'chain_id',
  'stage',
  'created_at',
  'ends_at',
  'unlocks_at',
  'genesis_raised',
  'leverage_interest',
  'preorder_raised',
  'local_holders',
  'progress_sort',
] as const;

function selectColumns(alias: string, columns: readonly string[]): string {
  return columns.map((column) => `${alias}.${column}`).join(', ');
}

const PARTIAL_HOLDERS_COLUMN =
  '(CASE WHEN t.omni_holders IS NOT NULL THEN NULL ELSE' +
  ' (SELECT sum(mm.local_holders) FROM verse_metrics mm WHERE mm.verse_id = m.verse_id) END)' +
  ' AS partial_holders';

function cardColumns(driver: SortDefinition['table']): string {
  const holders = `, ${PARTIAL_HOLDERS_COLUMN}`;
  return driver === 'totals'
    ? `${selectColumns('t', TOTALS_CARD_COLUMNS)}, ${selectColumns('m', METRICS_CARD_COLUMNS)}${holders}`
    : `m.verse_id, ${selectColumns('m', METRICS_CARD_COLUMNS)}, ${selectColumns('t', TOTALS_JOIN_COLUMNS)}${holders}`;
}

function rankingFrom(driver: SortDefinition['table']): string {
  return driver === 'totals'
    ? 'verse_totals t JOIN verse_metrics m ON m.verse_id = t.verse_id'
    : 'verse_metrics m JOIN verse_totals t ON t.verse_id = m.verse_id';
}

function sortAlias(table: SortDefinition['table']): 'm' | 't' {
  return table === 'totals' ? 't' : 'm';
}

function sortTextExpression(alias: string, column: string, kind: SortDefinition['kind']): string {
  return kind === 'timestamp'
    ? `to_char(${alias}.${column} AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')`
    : `${alias}.${column}::text`;
}

function modeClause(params: RankedQueryParams, builder: QueryBuilder): string {
  if (params.stage !== 'genesis' || params.mode === 'all') return '';
  const value = builder.param(params.mode === 'fast', 'boolean');
  return ` AND t.flash_genesis = ${value}`;
}

function boundaryClause(
  definition: SortDefinition,
  segment: VerseCursorSegment | null,
  direction: Order,
  builder: QueryBuilder,
): string {
  if (!segment) return '';
  const cast = definition.kind === 'timestamp' ? 'timestamptz' : 'numeric';
  const value = builder.param(segment.v, cast);
  const operator = direction === 'asc' ? '>' : '<';
  const alias = sortAlias(definition.table);
  const id = builder.param(segment.id, 'numeric');
  return ` AND (${alias}.${definition.column}, ${alias}.verse_id) ${operator} (${value}, ${id})`;
}

export function buildCrossAssetQuery(
  params: RankedQueryParams,
  definition: SortDefinition,
  position: RankedPosition | null,
  prices: Readonly<Record<CrossAsset, string | null>>,
  rankedAssets: ReadonlySet<CrossAsset>,
): BuiltQuery {
  const builder = createBuilder();
  const chainId = builder.param(params.chainId, 'int');
  const stage = builder.param(params.stage, 'text');
  const mode = modeClause(params, builder);
  const directionSql = params.order === 'asc' ? 'ASC' : 'DESC';
  const outputLimit = params.limit + params.overfetch;
  const fetchLimit = outputLimit + 1;
  const legLimit = outputLimit * 2;
  const alias = sortAlias(definition.table);
  const legs: string[] = [];
  for (const asset of CROSS_ASSETS) {
    if (!rankedAssets.has(asset)) continue;
    const usd = prices[asset];
    if (usd == null) throw new Error(`cross-asset sort requires a price for ${asset}`);
    const assetParam = builder.param(asset, 'text');
    const usdParam = builder.param(usd, 'numeric');
    const boundary = boundaryClause(
      definition,
      position?.seg[asset] ?? null,
      params.order,
      builder,
    );
    legs.push(
      `(SELECT ${cardColumns(definition.table)},` +
        ` ${sortTextExpression(alias, definition.column, definition.kind)} AS sort_text,` +
        ` ${usdParam} AS usd FROM ${rankingFrom(definition.table)}` +
        ` WHERE m.chain_id = ${chainId} AND m.stage = ${stage} AND t.raise_asset = ${assetParam}` +
        ` AND ${alias}.${definition.column} IS NOT NULL${mode}${boundary}` +
        ` ORDER BY ${alias}.${definition.column} ${directionSql}, ${alias}.verse_id ${directionSql}` +
        ` LIMIT ${legLimit})`,
    );
  }
  const text =
    `SELECT u.*, (u.${definition.column} * u.usd) AS sort_value FROM (${legs.join(' UNION ALL ')}) u` +
    ` ORDER BY sort_value ${directionSql}, u.verse_id ${directionSql} LIMIT ${fetchLimit}`;
  return { text, values: builder.values };
}

export function buildSingleKeyQuery(
  params: RankedQueryParams,
  definition: SortDefinition,
  position: RankedPosition | null,
): BuiltQuery {
  const builder = createBuilder();
  const fetchLimit = params.limit + params.overfetch + 1;
  const chainId = builder.param(params.chainId, 'int');
  const stage = builder.param(params.stage, 'text');
  const mode = modeClause(params, builder);
  const boundary = boundaryClause(definition, position?.seg['*'] ?? null, params.order, builder);
  const directionSql = params.order === 'asc' ? 'ASC' : 'DESC';
  const alias = sortAlias(definition.table);
  const text =
    `SELECT ${cardColumns(definition.table)},` +
    ` ${sortTextExpression(alias, definition.column, definition.kind)} AS sort_text` +
    ` FROM ${rankingFrom(definition.table)}` +
    ` WHERE m.chain_id = ${chainId} AND m.stage = ${stage}` +
    ` AND ${alias}.${definition.column} IS NOT NULL${mode}${boundary}` +
    ` ORDER BY ${alias}.${definition.column} ${directionSql}, ${alias}.verse_id ${directionSql}` +
    ` LIMIT ${fetchLimit}`;
  return { text, values: builder.values };
}

function asInteger(value: unknown): number | null {
  if (typeof value === 'number' && Number.isInteger(value)) return value;
  if (typeof value === 'string' && /^-?\d+$/.test(value)) {
    const parsed = Number(value);
    return Number.isSafeInteger(parsed) ? parsed : null;
  }
  return null;
}

export function createRankedQueryService(deps: RankedQueryServiceDeps): RankedQueryService {
  const now = deps.now ?? Date.now;
  const log = deps.logger ?? defaultLogger;
  const probeCache = new Map<string, { at: number; present: boolean }>();
  const probeInflight = new Map<string, Promise<{ present: boolean; queried: boolean }>>();

  function probeCacheFresh(at: number, cachedAt: number): boolean {
    return at >= cachedAt && at - cachedAt < deps.probeTtlMs;
  }

  function rememberProbe(key: string, present: boolean): void {
    probeCache.delete(key);
    probeCache.set(key, { at: now(), present });
    while (probeCache.size > PROBE_CACHE_LIMIT) {
      const oldest = probeCache.keys().next().value;
      if (oldest === undefined) break;
      probeCache.delete(oldest);
    }
  }

  async function sortKeyHasRows(
    params: RankedQueryParams,
    column: string,
    asset: string | null,
    budget: QueryBudget,
  ): Promise<{ present: boolean; queried: boolean }> {
    const key = `${params.chainId}|${params.stage}|${params.mode}|${asset ?? '*'}|${column}`;
    const cached = probeCache.get(key);
    const at = now();
    if (cached !== undefined && probeCacheFresh(at, cached.at)) {
      return { present: cached.present, queried: false };
    }
    const inflight = probeInflight.get(key);
    if (inflight !== undefined) return inflight;
    const probe = (async (): Promise<{ present: boolean; queried: boolean }> => {
      const builder = createBuilder();
      const chainId = builder.param(params.chainId, 'int');
      const stage = builder.param(params.stage, 'text');
      const assetParam = asset == null ? null : builder.param(asset, 'text');
      const mode = modeClause(params, builder);
      const scope = assetParam == null ? '' : ` AND t.raise_asset = ${assetParam}`;
      const text =
        assetParam != null && params.stage === 'genesis'
          ? `SELECT 1 FROM verse_totals t
             JOIN verse_metrics m ON m.verse_id = t.verse_id
             WHERE m.chain_id = ${chainId} AND m.stage = ${stage} AND t.raise_asset = ${assetParam}
               AND t.${column} IS NOT NULL${mode}
             LIMIT 1`
          : `SELECT 1 AS ranked FROM verse_metrics m
             CROSS JOIN LATERAL (
               SELECT 1 FROM verse_totals t
               WHERE t.verse_id = m.verse_id${scope}
                 AND t.${column} IS NOT NULL${mode}
               LIMIT 1
             ) keyed
             WHERE m.chain_id = ${chainId} AND m.stage = ${stage}
             LIMIT 1`;
      const result = await deps.db.query(text, builder.values, budget.deadlineAt, budget.isAborted);
      const present = result.rows.length > 0;
      rememberProbe(key, present);
      return { present, queried: true };
    })();
    probeInflight.set(key, probe);
    try {
      return await probe;
    } finally {
      if (probeInflight.get(key) === probe) probeInflight.delete(key);
    }
  }

  async function stageHasRows(params: RankedQueryParams, budget: QueryBudget): Promise<boolean> {
    const key = `${params.chainId}|${params.stage}|${params.mode}|rows`;
    const cached = probeCache.get(key);
    const at = now();
    if (cached !== undefined && probeCacheFresh(at, cached.at)) return cached.present;
    const inflight = probeInflight.get(key);
    if (inflight !== undefined) return (await inflight).present;
    const builder = createBuilder();
    const chainId = builder.param(params.chainId, 'int');
    const stage = builder.param(params.stage, 'text');
    const mode = modeClause(params, builder);
    const probe = (async (): Promise<{ present: boolean; queried: boolean }> => {
      const result = await deps.db.query(
        `SELECT 1 FROM verse_metrics m
         JOIN verse_totals t ON t.verse_id = m.verse_id
         WHERE m.chain_id = ${chainId} AND m.stage = ${stage}${mode}
         LIMIT 1`,
        builder.values,
        budget.deadlineAt,
        budget.isAborted,
      );
      const present = result.rows.length > 0;
      rememberProbe(key, present);
      return { present, queried: true };
    })();
    probeInflight.set(key, probe);
    try {
      const result = await probe;
      return result.present;
    } finally {
      if (probeInflight.get(key) === probe) probeInflight.delete(key);
    }
  }

  async function runQuery(
    text: string,
    values: readonly unknown[],
    budget: QueryBudget,
  ): Promise<readonly Record<string, unknown>[]> {
    if (budget.isAborted()) throw new QueryAbortedError();
    if (budget.deadlineAt - now() < MIN_FALLBACK_BUDGET_MS / 2) throw new QueryTimeoutError();
    const result = await deps.db.query(text, values, budget.deadlineAt, budget.isAborted);
    return result.rows;
  }

  async function queryRows(
    params: RankedQueryParams,
    definition: SortDefinition,
    position: RankedPosition | null,
    prices: RankingPrices,
    rankedAssets: ReadonlySet<CrossAsset> | null,
    budget: QueryBudget,
  ): Promise<readonly Record<string, unknown>[]> {
    if (definition.crossAsset) {
      const assets = rankedAssets ?? new Set<CrossAsset>(CROSS_ASSETS);
      const built = buildCrossAssetQuery(params, definition, position, prices, assets);
      return runQuery(built.text, built.values, budget);
    }
    const built = buildSingleKeyQuery(params, definition, position);
    return runQuery(built.text, built.values, budget);
  }

  async function emptyPageFallback(
    params: RankedQueryParams,
    pricesPromise: Promise<RankingPrices>,
    budget: QueryBudget,
  ): Promise<RankedRowsOutcome | null> {
    if (params.sort === DEFAULT_SORT) return null;
    if (budget.deadlineAt - now() < MIN_FALLBACK_BUDGET_MS) return null;
    let fallbackRows: readonly Record<string, unknown>[];
    try {
      const hasRows = await stageHasRows(params, budget);
      if (!hasRows) return null;
      if (budget.deadlineAt - now() < MIN_FALLBACK_BUDGET_MS) return null;
      fallbackRows = await queryRows(
        params,
        SORT_DEFINITIONS[DEFAULT_SORT],
        null,
        emptyRankingPrices(),
        null,
        budget,
      );
    } catch (error) {
      log.warn(
        {
          chainId: params.chainId,
          stage: params.stage,
          sort: params.sort,
          order: params.order,
          error: error instanceof Error ? error.name : 'error',
        },
        'empty-page fallback failed; keeping the empty page',
      );
      return null;
    }
    if (fallbackRows.length === 0) return null;
    const prices = await pricesPromise;
    log.warn(
      {
        chainId: params.chainId,
        stage: params.stage,
        sort: params.sort,
        order: params.order,
      },
      'ranked sort empty on a non-empty stage: serving default order',
    );
    return {
      kind: 'rows',
      sortApplied: DEFAULT_SORT,
      fallbackToDefault: true,
      rankedAssets: null,
      rows: fallbackRows,
      prices,
    };
  }

  async function rankedWithDefinition(
    params: RankedQueryParams,
    definition: SortDefinition,
    pricesPromise: Promise<RankingPrices>,
    budget: QueryBudget,
  ): Promise<RankedRowsOutcome> {
    const firstPage = params.position === null;
    if (!definition.crossAsset) {
      // Single-key sorts do not need prices for SQL; let the price read run in
      // parallel with probes and the ranked statement.
      if (definition.table === 'totals' && params.stage !== 'genesis') {
        const probe = await sortKeyHasRows(params, definition.column, null, budget);
        if (!probe.present) {
          const fallback = firstPage
            ? await emptyPageFallback(params, pricesPromise, budget)
            : null;
          if (fallback) return fallback;
          return {
            kind: 'rows',
            sortApplied: params.sort,
            fallbackToDefault: false,
            rankedAssets: null,
            rows: [],
            prices: await pricesPromise,
          };
        }
      }
      try {
        const rows = await queryRows(
          params,
          definition,
          params.position,
          emptyRankingPrices(),
          null,
          budget,
        );
        if (rows.length === 0 && firstPage) {
          const fallback = await emptyPageFallback(params, pricesPromise, budget);
          if (fallback) return fallback;
        }
        return {
          kind: 'rows',
          sortApplied: params.sort,
          fallbackToDefault: false,
          rankedAssets: null,
          rows,
          prices: await pricesPromise,
        };
      } catch (error) {
        if (error instanceof QueryTimeoutError && firstPage) {
          try {
            const fallback = await emptyPageFallback(params, pricesPromise, budget);
            if (fallback) return fallback;
          } catch {
            // fall through to TIMEOUT
          }
        }
        throw error;
      }
    }

    // Cross-asset: priced assets with rows compete in the merge; an unpriced
    // asset that has rows in this partition cannot be compared in USD, so the
    // caller degrades to live instead of fabricating an order.
    let prices: RankingPrices;
    const pricesRecord: Record<CrossAsset, string | null> = {
      UUSD: null,
      UETH: null,
      UBNB: null,
    };
    let rankedAssets: Set<CrossAsset>;
    let probeResults: Array<{ present: boolean; queried: boolean }> = [];
    let probedAssets: readonly CrossAsset[];
    if (params.stage === 'genesis') {
      prices = await pricesPromise;
      pricesRecord.UUSD = prices.UUSD;
      pricesRecord.UETH = prices.UETH;
      pricesRecord.UBNB = prices.UBNB;
      probedAssets = CROSS_ASSETS.filter((asset) => pricesRecord[asset] == null);
      probeResults = await Promise.all(
        probedAssets.map((asset) => sortKeyHasRows(params, definition.column, asset, budget)),
      );
      const presentUnpriced = probedAssets.find(
        (asset, index) => probeResults[index]?.present === true && pricesRecord[asset] == null,
      );
      if (presentUnpriced !== undefined) {
        log.warn(
          { sort: params.sort, asset: presentUnpriced },
          'cross-asset ranking degraded: unpriced asset has rows',
        );
        return { kind: 'fallback', reason: 'unpriced-asset' };
      }
      rankedAssets = new Set(CROSS_ASSETS.filter((asset) => pricesRecord[asset] != null));
    } else {
      probedAssets = CROSS_ASSETS;
      const [priceResult, results] = await Promise.all([
        pricesPromise,
        Promise.all(
          probedAssets.map((asset) => sortKeyHasRows(params, definition.column, asset, budget)),
        ),
      ]);
      prices = priceResult;
      pricesRecord.UUSD = prices.UUSD;
      pricesRecord.UETH = prices.UETH;
      pricesRecord.UBNB = prices.UBNB;
      probeResults = results;
      rankedAssets = new Set<CrossAsset>();
      let presentUnpriced: CrossAsset | null = null;
      for (let index = 0; index < probedAssets.length; index += 1) {
        const asset = probedAssets[index]!;
        const probe = probeResults[index]!;
        if (!probe.present) continue;
        if (pricesRecord[asset] != null) {
          rankedAssets.add(asset);
          continue;
        }
        presentUnpriced = asset;
        break;
      }
      if (presentUnpriced !== null) {
        log.warn(
          { sort: params.sort, asset: presentUnpriced },
          'cross-asset ranking degraded: unpriced asset has rows',
        );
        return { kind: 'fallback', reason: 'unpriced-asset' };
      }
    }
    if (rankedAssets.size === 0) {
      const fallback = firstPage
        ? await emptyPageFallback(params, Promise.resolve(prices), budget)
        : null;
      if (fallback) return fallback;
      return {
        kind: 'rows',
        sortApplied: params.sort,
        fallbackToDefault: false,
        rankedAssets: [],
        rows: [],
        prices,
      };
    }
    try {
      const rows = await queryRows(
        params,
        definition,
        params.position,
        prices,
        rankedAssets,
        budget,
      );
      if (rows.length === 0 && firstPage) {
        const fallback = await emptyPageFallback(params, Promise.resolve(prices), budget);
        if (fallback) return fallback;
      }
      return {
        kind: 'rows',
        sortApplied: params.sort,
        fallbackToDefault: false,
        rankedAssets: CROSS_ASSETS.filter((asset) => rankedAssets.has(asset)),
        rows,
        prices,
      };
    } catch (error) {
      if (error instanceof QueryTimeoutError && firstPage) {
        try {
          const fallback = await emptyPageFallback(params, Promise.resolve(prices), budget);
          if (fallback) return fallback;
        } catch {
          // fall through to TIMEOUT
        }
      }
      throw error;
    }
  }

  async function assertGate(budget: QueryBudget): Promise<void> {
    try {
      await deps.gate.assertReady(budget.deadlineAt, budget.isAborted);
    } catch (error) {
      if (error instanceof GateNotReadyError) {
        throw new MetricsApiError('NOT_READY', error.message);
      }
      if (error instanceof QueryTimeoutError || error instanceof QueryAbortedError) {
        throw new MetricsApiError('TIMEOUT', 'gate read timed out');
      }
      if (error instanceof GateReadError) throw new MetricsApiError('UNAVAILABLE', error.message);
      throw error;
    }
  }

  return {
    clearCaches() {
      probeCache.clear();
      probeInflight.clear();
    },
    async ranked(params, budget) {
      await assertGate(budget);
      const definition = SORT_DEFINITIONS[params.sort];
      // Start the price read immediately: single-key SQL and cross-asset
      // probes can run while a cold feed read resolves.
      const pricesPromise = deps.priceReader.read();
      try {
        return await rankedWithDefinition(params, definition, pricesPromise, budget);
      } catch (error) {
        if (error instanceof MetricsApiError) throw error;
        if (error instanceof QueryDataError) {
          throw new MetricsApiError('INVALID_REQUEST', 'invalid query boundary');
        }
        if (error instanceof QueryTimeoutError) {
          throw new MetricsApiError('TIMEOUT', 'query timed out');
        }
        if (error instanceof QueryAbortedError) {
          throw new MetricsApiError('TIMEOUT', 'request aborted');
        }
        log.warn({ error: error instanceof Error ? error.name : 'error' }, 'ranked query failed');
        throw new MetricsApiError('UNAVAILABLE', 'database unavailable');
      }
    },
    async totals(budget) {
      await assertGate(budget);
      try {
        const result = await deps.db.query(
          `SELECT count(DISTINCT verse_id)::int AS deployed_verse_count
           FROM verse_metrics
           WHERE stage IN ('locked', 'unlocked')`,
          [],
          budget.deadlineAt,
          budget.isAborted,
        );
        const count = asInteger(result.rows[0]?.deployed_verse_count);
        if (count === null) throw new MetricsApiError('UNAVAILABLE', 'invalid aggregate result');
        return { deployedVerseCount: count };
      } catch (error) {
        if (error instanceof MetricsApiError) throw error;
        if (error instanceof QueryTimeoutError || error instanceof QueryAbortedError) {
          throw new MetricsApiError('TIMEOUT', 'query timed out');
        }
        if (error instanceof QueryDataError) {
          throw new MetricsApiError('INVALID_REQUEST', 'invalid query');
        }
        throw new MetricsApiError('UNAVAILABLE', 'database unavailable');
      }
    },
  };
}
