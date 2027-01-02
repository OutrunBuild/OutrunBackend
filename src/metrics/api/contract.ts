// Cross-repo wire contract for the read-only Metrics API.
// The fixture contracts/metrics-api.json mirrors these constants and is pinned
// by tests/contracts/wire.test.ts. The API returns raw ranking rows; Dapp owns
// cursor encoding/signing and hydration. Money/price values stay decimal
// strings (never JS Number) on this boundary.
import { z } from 'zod';

export const METRICS_API_PORT = 4181;
export const METRICS_API_BASE_PATH = '/v1/metrics';
export const METRICS_API_SCHEMA_VERSION = 1;
export const METRICS_API_TOKEN_HEADER = 'authorization';
export const METRICS_PRICE_DECIMALS = 8;
export const DEFAULT_LIMIT = 24;
export const MAX_LIMIT = 100;
export const DEFAULT_OVERFETCH = 8;
export const MAX_OVERFETCH = 16;

export const STAGES = ['genesis', 'locked', 'unlocked', 'refund'] as const;
export type Stage = (typeof STAGES)[number];

export const MODES = ['all', 'fast', 'normal'] as const;
export type Mode = (typeof MODES)[number];

export const ORDERS = ['asc', 'desc'] as const;
export type Order = (typeof ORDERS)[number];

export const CROSS_ASSETS = ['UUSD', 'UETH', 'UBNB'] as const;
export type CrossAsset = (typeof CROSS_ASSETS)[number];

export const SINGLE_SEGMENT = '*';

export const ERROR_CODES = [
  'UNAUTHORIZED',
  'INVALID_REQUEST',
  'NOT_FOUND',
  'METHOD_NOT_ALLOWED',
  'PAYLOAD_TOO_LARGE',
  'UNSUPPORTED_MEDIA_TYPE',
  'NOT_READY',
  'UNAVAILABLE',
  'TIMEOUT',
  'BUSY',
  'INTERNAL_ERROR',
] as const;
export type ErrorCode = (typeof ERROR_CODES)[number];

export type SortKind = 'numeric' | 'timestamp';
export type SortTable = 'metrics' | 'totals';

export type SortDefinition = {
  column: string;
  kind: SortKind;
  crossAsset: boolean;
  table: SortTable;
  /** Only progress_sort legally stores negative numerics. */
  allowNegative: boolean;
  /** Maximum fractional digits the column stores (0 for integer/base-unit columns). */
  maxScale: number;
};

export const SORT_DEFINITIONS = {
  createtime: {
    column: 'created_at',
    kind: 'timestamp',
    crossAsset: false,
    table: 'metrics',
    allowNegative: false,
    maxScale: 0,
  },
  endtime: {
    column: 'ends_at',
    kind: 'timestamp',
    crossAsset: false,
    table: 'metrics',
    allowNegative: false,
    maxScale: 0,
  },
  unlocktime: {
    column: 'unlocks_at',
    kind: 'timestamp',
    crossAsset: false,
    table: 'metrics',
    allowNegative: false,
    maxScale: 0,
  },
  participants: {
    column: 'omni_holders',
    kind: 'numeric',
    crossAsset: false,
    table: 'totals',
    allowNegative: false,
    maxScale: 0,
  },
  progress: {
    column: 'progress_sort',
    kind: 'numeric',
    crossAsset: false,
    table: 'metrics',
    allowNegative: true,
    maxScale: 6,
  },
  stakingapr: {
    column: 'staking_apr',
    kind: 'numeric',
    crossAsset: false,
    table: 'totals',
    allowNegative: false,
    maxScale: 6,
  },
  treasury: {
    column: 'treasury_usd',
    kind: 'numeric',
    crossAsset: false,
    table: 'totals',
    allowNegative: false,
    maxScale: 6,
  },
  size: {
    column: 'size_uasset',
    kind: 'numeric',
    crossAsset: true,
    table: 'totals',
    allowNegative: false,
    maxScale: 0,
  },
  marketcap: {
    column: 'market_cap_uasset',
    kind: 'numeric',
    crossAsset: true,
    table: 'totals',
    allowNegative: false,
    maxScale: 0,
  },
  volume: {
    column: 'volume_uasset_24h',
    kind: 'numeric',
    crossAsset: true,
    table: 'totals',
    allowNegative: false,
    maxScale: 0,
  },
} satisfies Record<string, SortDefinition>;

export const SORT_KEYS = Object.keys(SORT_DEFINITIONS) as SortKey[];
export type SortKey = keyof typeof SORT_DEFINITIONS;

export const DEFAULT_SORT: SortKey = 'createtime';

export type VerseCursorSegment = { v: string; id: string };

export type RankedPosition = {
  seg: Record<string, VerseCursorSegment | null>;
};

const UINT256_LIMIT = 1n << 256n;
const MAX_NUMERIC_LENGTH = 80;
const NUMERIC_BOUNDARY = /^(-?)(\d{1,78})(?:\.(\d{1,18}))?$/;
const TIMESTAMP_BOUNDARY = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?Z$/;
const DIGITS = /^\d+$/;

export function isValidVerseId(value: string): boolean {
  if (!DIGITS.test(value) || value.length > 78) return false;
  return BigInt(value) < UINT256_LIMIT;
}

function daysInMonth(year: number, month: number): number {
  if (month === 2) {
    const leap = (year % 4 === 0 && year % 100 !== 0) || year % 400 === 0;
    return leap ? 29 : 28;
  }
  return [4, 6, 9, 11].includes(month) ? 30 : 31;
}

/** Strict ISO-8601 UTC timestamp with calendar-component validation. */
export function isValidTimestampBoundary(value: string): boolean {
  const match = TIMESTAMP_BOUNDARY.exec(value);
  if (match === null) return false;
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  const hour = Number(match[4]);
  const minute = Number(match[5]);
  const second = Number(match[6]);
  if (year < 1 || year > 9999) return false;
  if (month < 1 || month > 12) return false;
  if (day < 1 || day > daysInMonth(year, month)) return false;
  if (hour > 23 || minute > 59 || second > 59) return false;
  return true;
}

/** Numeric boundary validation bound to one sort column's sign/scale rules. */
export function isValidNumericBoundary(value: string, definition: SortDefinition): boolean {
  if (value.length === 0 || value.length > MAX_NUMERIC_LENGTH) return false;
  const match = NUMERIC_BOUNDARY.exec(value);
  if (match === null) return false;
  if (match[1] === '-' && !definition.allowNegative) return false;
  const fraction = match[3] ?? '';
  return fraction.length <= definition.maxScale;
}

export function isValidBoundaryValue(value: string, definition: SortDefinition): boolean {
  return definition.kind === 'timestamp'
    ? isValidTimestampBoundary(value)
    : isValidNumericBoundary(value, definition);
}

export function expectedSegmentKeys(definition: SortDefinition): string[] {
  return definition.crossAsset ? [...CROSS_ASSETS] : [SINGLE_SEGMENT];
}

const segmentSchema = z
  .object({
    v: z.string().min(1),
    id: z.string().min(1),
  })
  .strict();

const positionSchema = z
  .object({
    seg: z.record(z.string(), segmentSchema.nullable()),
  })
  .strict();

export const rankedRequestSchema = z
  .object({
    schemaVersion: z.literal(METRICS_API_SCHEMA_VERSION),
    chainId: z.number().int().positive(),
    stage: z.enum(STAGES),
    mode: z.enum(MODES).default('all'),
    sort: z.enum(SORT_KEYS as [SortKey, ...SortKey[]]),
    order: z.enum(ORDERS).default('desc'),
    limit: z.number().int().min(1).max(MAX_LIMIT).default(DEFAULT_LIMIT),
    overfetch: z.number().int().min(0).max(MAX_OVERFETCH).default(DEFAULT_OVERFETCH),
    position: positionSchema.nullable().optional(),
  })
  .strict();

export type RankedRequest = z.infer<typeof rankedRequestSchema>;

export type RankedPositionValidation =
  | { ok: true; position: RankedPosition | null }
  | { ok: false; message: string };

/** Validate `position.seg` shape/keys/boundaries against the requested sort. */
export function validateRankedPosition(
  request: Pick<RankedRequest, 'sort'>,
  position: RankedPosition | null | undefined,
): RankedPositionValidation {
  if (position == null) return { ok: true, position: null };
  const definition = SORT_DEFINITIONS[request.sort];
  const expected = expectedSegmentKeys(definition);
  const actualKeys = Object.keys(position.seg);
  if (
    actualKeys.length !== expected.length ||
    !expected.every((key) => Object.hasOwn(position.seg, key))
  ) {
    return { ok: false, message: 'cursor position segment keys do not match the sort' };
  }
  let hasBoundary = false;
  const normalized: Record<string, VerseCursorSegment | null> = {};
  for (const key of expected) {
    const segment = position.seg[key];
    if (segment == null) {
      normalized[key] = null;
      continue;
    }
    if (!isValidBoundaryValue(segment.v, definition)) {
      return { ok: false, message: 'cursor boundary value has an invalid shape' };
    }
    if (!isValidVerseId(segment.id)) {
      return { ok: false, message: 'cursor verse id is not a uint256 decimal string' };
    }
    normalized[key] = { v: segment.v, id: segment.id };
    hasBoundary = true;
  }
  if (!hasBoundary) {
    return { ok: false, message: 'cursor position segments are all null' };
  }
  return { ok: true, position: { seg: normalized } };
}

export const priceStringSchema = z
  .string()
  .regex(/^\d{1,78}(?:\.\d{1,8})?$/, 'price must be a decimal string');

export const pricesSchema = z
  .object({
    UUSD: priceStringSchema.nullable(),
    UETH: priceStringSchema.nullable(),
    UBNB: priceStringSchema.nullable(),
  })
  .strict();

export const rawRowSchema = z.record(z.string(), z.unknown());

export const rankedRowsResponseSchema = z
  .object({
    schemaVersion: z.literal(METRICS_API_SCHEMA_VERSION),
    requestId: z.string().min(1),
    outcome: z.literal('rows'),
    sortApplied: z.enum(SORT_KEYS as [SortKey, ...SortKey[]]),
    fallbackToDefault: z.boolean(),
    rankedAssets: z.array(z.enum(CROSS_ASSETS)).nullable(),
    rows: z.array(rawRowSchema),
    prices: pricesSchema,
  })
  .strict();

export const rankedFallbackResponseSchema = z
  .object({
    schemaVersion: z.literal(METRICS_API_SCHEMA_VERSION),
    requestId: z.string().min(1),
    outcome: z.literal('fallback'),
    reason: z.literal('unpriced-asset'),
  })
  .strict();

export const rankedResponseSchema = z.discriminatedUnion('outcome', [
  rankedRowsResponseSchema,
  rankedFallbackResponseSchema,
]);

export const totalsResponseSchema = z
  .object({
    schemaVersion: z.literal(METRICS_API_SCHEMA_VERSION),
    requestId: z.string().min(1),
    deployedVerseCount: z.number().int().nonnegative(),
  })
  .strict();

export const healthResponseSchema = z
  .object({
    schemaVersion: z.literal(METRICS_API_SCHEMA_VERSION),
    ok: z.literal(true),
  })
  .strict();

export const errorEnvelopeSchema = z
  .object({
    error: z
      .object({
        code: z.enum(ERROR_CODES),
        message: z.string(),
      })
      .strict(),
    requestId: z.string().min(1),
  })
  .strict();

/** Format an 8-decimal BigInt USD price as a decimal string ("1.00000000"). */
export function formatPrice8(price8: bigint): string {
  const scale = 10n ** BigInt(METRICS_PRICE_DECIMALS);
  const whole = price8 / scale;
  const fraction = (price8 % scale).toString().padStart(METRICS_PRICE_DECIMALS, '0');
  return `${whole.toString()}.${fraction}`;
}
