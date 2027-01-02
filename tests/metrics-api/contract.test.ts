import { describe, expect, it } from 'vitest';

import {
  DEFAULT_OVERFETCH,
  ERROR_CODES,
  METRICS_API_BASE_PATH,
  METRICS_API_PORT,
  METRICS_API_SCHEMA_VERSION,
  SORT_DEFINITIONS,
  SORT_KEYS,
  formatPrice8,
  isValidNumericBoundary,
  isValidTimestampBoundary,
  isValidVerseId,
  rankedRequestSchema,
  validateRankedPosition,
} from '../../src/metrics/api/contract.ts';
import { MetricsApiError, errorStatus } from '../../src/metrics/api/errors.ts';

function request(overrides: Record<string, unknown> = {}): unknown {
  return {
    schemaVersion: 1,
    chainId: 421614,
    stage: 'genesis',
    mode: 'all',
    sort: 'marketcap',
    order: 'desc',
    limit: 24,
    overfetch: DEFAULT_OVERFETCH,
    ...overrides,
  };
}

describe('metrics api contract', () => {
  it('pins the service constants', () => {
    expect(METRICS_API_PORT).toBe(4181);
    expect(METRICS_API_BASE_PATH).toBe('/v1/metrics');
    expect(METRICS_API_SCHEMA_VERSION).toBe(1);
    expect(SORT_KEYS).toHaveLength(10);
    expect([...ERROR_CODES]).toEqual([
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
    ]);
  });

  it('accepts a valid request and applies enum defaults', () => {
    const parsed = rankedRequestSchema.safeParse({
      schemaVersion: 1,
      chainId: 421614,
      stage: 'genesis',
      sort: 'createtime',
    });
    expect(parsed.success).toBe(true);
    if (!parsed.success) return;
    expect(parsed.data.mode).toBe('all');
    expect(parsed.data.order).toBe('desc');
    expect(parsed.data.limit).toBe(24);
    expect(parsed.data.overfetch).toBe(8);
  });

  it('rejects unknown fields, invalid enums, and out-of-range limits', () => {
    expect(rankedRequestSchema.safeParse(request({ extra: true })).success).toBe(false);
    expect(rankedRequestSchema.safeParse(request({ stage: 'draft' })).success).toBe(false);
    expect(rankedRequestSchema.safeParse(request({ sort: 'supply' })).success).toBe(false);
    expect(rankedRequestSchema.safeParse(request({ limit: 0 })).success).toBe(false);
    expect(rankedRequestSchema.safeParse(request({ limit: 101 })).success).toBe(false);
    expect(rankedRequestSchema.safeParse(request({ overfetch: 17 })).success).toBe(false);
    expect(rankedRequestSchema.safeParse(request({ schemaVersion: 2 })).success).toBe(false);
  });

  it('validates timestamps strictly, including calendar components', () => {
    expect(isValidTimestampBoundary('2026-01-01T00:00:00Z')).toBe(true);
    expect(isValidTimestampBoundary('2026-01-01T00:00:00.123456Z')).toBe(true);
    expect(isValidTimestampBoundary('2024-02-29T23:59:59Z')).toBe(true);
    expect(isValidTimestampBoundary('2026-02-31T00:00:00Z')).toBe(false);
    expect(isValidTimestampBoundary('2026-02-29T00:00:00Z')).toBe(false);
    expect(isValidTimestampBoundary('0000-01-01T00:00:00Z')).toBe(false);
    expect(isValidTimestampBoundary('2026-13-01T00:00:00Z')).toBe(false);
    expect(isValidTimestampBoundary('2026-01-01T24:00:00Z')).toBe(false);
    expect(isValidTimestampBoundary('2026-01-01T00:00:00.1234567Z')).toBe(false);
  });

  it('validates numeric boundaries per sort sign and scale rules', () => {
    expect(isValidNumericBoundary('12345', SORT_DEFINITIONS.marketcap)).toBe(true);
    expect(isValidNumericBoundary('-5.000000', SORT_DEFINITIONS.progress)).toBe(true);
    expect(isValidNumericBoundary('50.123456', SORT_DEFINITIONS.progress)).toBe(true);
    expect(isValidNumericBoundary('50.1234567', SORT_DEFINITIONS.progress)).toBe(false);
    expect(isValidNumericBoundary('-1', SORT_DEFINITIONS.treasury)).toBe(false);
    expect(isValidNumericBoundary('1.5', SORT_DEFINITIONS.marketcap)).toBe(false);
    expect(isValidNumericBoundary('9'.repeat(79), SORT_DEFINITIONS.progress)).toBe(false);
  });

  it('bounds verse ids by uint256', () => {
    expect(isValidVerseId('1')).toBe(true);
    expect(isValidVerseId((2n ** 256n - 1n).toString())).toBe(true);
    expect(isValidVerseId((2n ** 256n).toString())).toBe(false);
    expect(isValidVerseId('0x1')).toBe(false);
    expect(isValidVerseId('')).toBe(false);
  });

  it('validates position keys, values, and rejects all-null segments', () => {
    const singleSort = { sort: 'progress' as const };
    expect(
      validateRankedPosition(singleSort, {
        seg: { '*': { v: '-5.000000', id: '1' } },
      }),
    ).toEqual({ ok: true, position: { seg: { '*': { v: '-5.000000', id: '1' } } } });
    expect(validateRankedPosition(singleSort, { seg: { '*': null } }).ok).toBe(false);
    expect(validateRankedPosition(singleSort, { seg: { UUSD: { v: '1', id: '1' } } }).ok).toBe(
      false,
    );
    expect(
      validateRankedPosition(
        { sort: 'marketcap' },
        {
          seg: {
            UUSD: { v: '10', id: '1' },
            UETH: null,
            UBNB: null,
            extra: null,
          },
        },
      ).ok,
    ).toBe(false);
    expect(
      validateRankedPosition(
        { sort: 'marketcap' },
        {
          seg: { UUSD: { v: '10', id: '1' }, UETH: null, UBNB: null },
        },
      ).ok,
    ).toBe(true);
    expect(
      validateRankedPosition(
        { sort: 'marketcap' },
        {
          seg: { UUSD: { v: '-10', id: '1' }, UETH: null, UBNB: null },
        },
      ).ok,
    ).toBe(false);
    expect(
      validateRankedPosition(
        { sort: 'createtime' },
        {
          seg: { '*': { v: '2026-02-31T00:00:00Z', id: '1' } },
        },
      ).ok,
    ).toBe(false);
  });

  it('formats 8-decimal prices without floating point', () => {
    expect(formatPrice8(100_000_000n)).toBe('1.00000000');
    expect(formatPrice8(314_025_000_000n)).toBe('3140.25000000');
    expect(formatPrice8(1n)).toBe('0.00000001');
  });

  it('derives HTTP statuses from error codes', () => {
    expect(new MetricsApiError('NOT_READY', 'x').status).toBe(503);
    expect(errorStatus('TIMEOUT')).toBe(504);
    expect(errorStatus('UNAUTHORIZED')).toBe(401);
  });
});
