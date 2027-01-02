// Cross-repo wire contracts: the recompute endpoint and the worker heartbeat
// note. The fixtures in contracts/ are the files the frontend can pin; these
// tests keep the backend constants and serializers equal to them.
import { readFileSync } from 'node:fs';

import { describe, expect, it } from 'vitest';

import { ACCOUNT_API_BASE_PATH, ACCOUNT_API_PORT } from '../../src/account/config.ts';
import { parseWorkerLaneErrors } from '../../src/health/parse.ts';
import {
  DEFAULT_LIMIT,
  DEFAULT_OVERFETCH,
  ERROR_CODES,
  MAX_LIMIT,
  MAX_OVERFETCH,
  METRICS_API_BASE_PATH,
  METRICS_API_PORT,
  METRICS_API_SCHEMA_VERSION,
  METRICS_API_TOKEN_HEADER,
  METRICS_PRICE_DECIMALS,
  SORT_DEFINITIONS,
  errorEnvelopeSchema,
  healthResponseSchema,
  isValidBoundaryValue,
  rankedRequestSchema,
  rankedResponseSchema,
  totalsResponseSchema,
} from '../../src/metrics/api/contract.ts';
import {
  BIND_TELEGRAM_NOTIFY_TYPES,
  DEFAULT_ALLOWED_NOTIFY_CHAIN_IDS,
  NOTIFY_BIND_ACTION,
  NOTIFY_BIND_TOKEN_BYTES,
  NOTIFY_BIND_TOKEN_LENGTH,
  NOTIFY_BIND_TOKEN_PATTERN,
  NOTIFY_BIND_TOKEN_TTL_SECONDS,
  NOTIFY_DOMAIN_NAME,
  NOTIFY_DOMAIN_VERSION,
  NOTIFY_MAX_ADDRESSES_PER_CHAT,
  NOTIFY_MAX_DEADLINE_SKEW_SECONDS,
  NOTIFY_UNBIND_ACTION,
  UNBIND_TELEGRAM_NOTIFY_TYPES,
} from '../../src/notify/auth.ts';
import { NOTIFY_API_BASE_PATH } from '../../src/notify/config.ts';
import { NOTIFY_ERROR_CODES } from '../../src/notify/errors.ts';
import {
  CREATE_REFERRAL_CODE_TYPES,
  DEFAULT_ALLOWED_REFERRAL_CHAIN_IDS,
  REFERRAL_CREATE_ACTION,
  REFERRAL_DOMAIN_NAME,
  REFERRAL_DOMAIN_VERSION,
  REFERRAL_MAX_DEADLINE_SKEW_SECONDS,
} from '../../src/referral/auth.ts';
import {
  REFERRAL_CODE_ALPHABET,
  REFERRAL_CODE_LENGTH,
  REFERRAL_CODE_PATTERN,
} from '../../src/referral/code.ts';
import { REFERRAL_API_BASE_PATH } from '../../src/referral/config.ts';
import { REFERRAL_ERROR_CODES } from '../../src/referral/errors.ts';
import {
  bodySchema,
  RECOMPUTE_PATH,
  RECOMPUTE_PORT,
  RECOMPUTE_TOKEN_HEADER,
} from '../../src/recompute.ts';
import type { LaneName } from '../../src/worker/types.ts';
import { workerHeartbeatNote } from '../../src/worker/status.ts';

type RecomputeContract = {
  method: string;
  path: string;
  port: number;
  header: string;
  contentType: string;
  body: {
    fields: string[];
    example: unknown;
    invalidNumberExample: unknown;
  };
};

type HeartbeatNote = {
  ok: boolean;
  reason: string | null;
  lanes: Record<LaneName, string | null>;
};

type HeartbeatContract = {
  ok: HeartbeatNote;
  failed: HeartbeatNote;
};

function readContract<T>(name: string): T {
  return JSON.parse(readFileSync(new URL(`../../contracts/${name}`, import.meta.url), 'utf8')) as T;
}

describe('recompute wire contract', () => {
  const contract = readContract<RecomputeContract>('recompute.json');

  it('matches the server constants', () => {
    expect(contract.method).toBe('POST');
    expect(contract.path).toBe(RECOMPUTE_PATH);
    expect(contract.port).toBe(RECOMPUTE_PORT);
    expect(contract.header).toBe(RECOMPUTE_TOKEN_HEADER);
    expect(contract.contentType).toBe('application/json');
  });

  it('accepts the fixture body and rejects a JSON-number verseId', () => {
    expect(bodySchema.safeParse(contract.body.example).success).toBe(true);
    expect(bodySchema.safeParse(contract.body.invalidNumberExample).success).toBe(false);
    expect(contract.body.fields).toEqual(['chainId', 'verseId']);
  });
});

describe('worker heartbeat note contract', () => {
  const contract = readContract<HeartbeatContract>('heartbeat-note.json');

  it('serializes the ok and failed fixtures exactly', () => {
    expect(JSON.parse(workerHeartbeatNote({ ok: true, reason: null }, contract.ok.lanes))).toEqual(
      contract.ok,
    );
    expect(
      JSON.parse(
        workerHeartbeatNote({ ok: false, reason: contract.failed.reason }, contract.failed.lanes),
      ),
    ).toEqual(contract.failed);
  });

  it('parses the failed fixture into lane errors', () => {
    const errors = parseWorkerLaneErrors(JSON.stringify(contract.failed));
    expect(Object.fromEntries(errors)).toEqual({ price: 'graph timeout' });
  });
});

interface AccountApiContract {
  port: number;
  basePath: string;
  health: { method: string; path: string };
  referral: {
    basePath: string;
    code: {
      alphabet: string;
      length: number;
      pattern: string;
    };
    eip712: {
      domainName: string;
      domainVersion: string;
      primaryType: string;
      action: string;
      maxDeadlineSkewSeconds: number;
      defaultAllowedChainIds: number[];
      types: {
        CreateReferralCode: Array<{ name: string; type: string }>;
      };
    };
    errorCodes: string[];
  };
  notify: {
    basePath: string;
    bindToken: {
      byteLength: number;
      encodedLength: number;
      pattern: string;
      ttlSeconds: number;
    };
    limits: {
      maxAddressesPerChat: number;
    };
    eip712: {
      domainName: string;
      domainVersion: string;
      maxDeadlineSkewSeconds: number;
      defaultAllowedChainIds: number[];
      actions: {
        bind: string;
        unbind: string;
      };
      primaryTypes: {
        bind: string;
        unbind: string;
      };
      types: {
        BindTelegramNotify: Array<{ name: string; type: string }>;
        UnbindTelegramNotify: Array<{ name: string; type: string }>;
      };
    };
    errorCodes: string[];
  };
}

describe('account api wire contract', () => {
  const contract = readContract<AccountApiContract>('account-api.json');

  it('matches server constants, referral code grammar, notify token format, EIP-712 schemas, and error codes', () => {
    expect(contract.port).toBe(ACCOUNT_API_PORT);
    expect(contract.basePath).toBe(ACCOUNT_API_BASE_PATH);
    expect(contract.health).toEqual({ method: 'GET', path: `${ACCOUNT_API_BASE_PATH}/health` });

    expect(contract.referral.basePath).toBe(REFERRAL_API_BASE_PATH);
    expect(contract.referral.code.alphabet).toBe(REFERRAL_CODE_ALPHABET);
    expect(contract.referral.code.length).toBe(REFERRAL_CODE_LENGTH);
    expect(contract.referral.code.pattern).toBe(REFERRAL_CODE_PATTERN.source);
    expect(contract.referral.eip712.domainName).toBe(REFERRAL_DOMAIN_NAME);
    expect(contract.referral.eip712.domainVersion).toBe(REFERRAL_DOMAIN_VERSION);
    expect(contract.referral.eip712.primaryType).toBe('CreateReferralCode');
    expect(contract.referral.eip712.action).toBe(REFERRAL_CREATE_ACTION);
    expect(contract.referral.eip712.maxDeadlineSkewSeconds).toBe(
      REFERRAL_MAX_DEADLINE_SKEW_SECONDS,
    );
    expect(contract.referral.eip712.defaultAllowedChainIds).toEqual([
      ...DEFAULT_ALLOWED_REFERRAL_CHAIN_IDS,
    ]);
    expect(contract.referral.eip712.types.CreateReferralCode).toEqual([
      ...CREATE_REFERRAL_CODE_TYPES.CreateReferralCode,
    ]);
    expect(contract.referral.errorCodes).toEqual([...REFERRAL_ERROR_CODES]);

    expect(contract.notify.basePath).toBe(NOTIFY_API_BASE_PATH);
    expect(contract.notify.bindToken.byteLength).toBe(NOTIFY_BIND_TOKEN_BYTES);
    expect(contract.notify.bindToken.encodedLength).toBe(NOTIFY_BIND_TOKEN_LENGTH);
    expect(contract.notify.bindToken.pattern).toBe(NOTIFY_BIND_TOKEN_PATTERN.source);
    expect(contract.notify.bindToken.ttlSeconds).toBe(NOTIFY_BIND_TOKEN_TTL_SECONDS);
    expect(contract.notify.limits.maxAddressesPerChat).toBe(NOTIFY_MAX_ADDRESSES_PER_CHAT);
    expect(contract.notify.eip712.domainName).toBe(NOTIFY_DOMAIN_NAME);
    expect(contract.notify.eip712.domainVersion).toBe(NOTIFY_DOMAIN_VERSION);
    expect(contract.notify.eip712.maxDeadlineSkewSeconds).toBe(NOTIFY_MAX_DEADLINE_SKEW_SECONDS);
    expect(contract.notify.eip712.defaultAllowedChainIds).toEqual([
      ...DEFAULT_ALLOWED_NOTIFY_CHAIN_IDS,
    ]);
    expect(contract.notify.eip712.actions.bind).toBe(NOTIFY_BIND_ACTION);
    expect(contract.notify.eip712.actions.unbind).toBe(NOTIFY_UNBIND_ACTION);
    expect(contract.notify.eip712.primaryTypes.bind).toBe('BindTelegramNotify');
    expect(contract.notify.eip712.primaryTypes.unbind).toBe('UnbindTelegramNotify');
    expect(contract.notify.eip712.types.BindTelegramNotify).toEqual([
      ...BIND_TELEGRAM_NOTIFY_TYPES.BindTelegramNotify,
    ]);
    expect(contract.notify.eip712.types.UnbindTelegramNotify).toEqual([
      ...UNBIND_TELEGRAM_NOTIFY_TYPES.UnbindTelegramNotify,
    ]);
    expect(contract.notify.errorCodes).toEqual([...NOTIFY_ERROR_CODES]);
  });
});

interface MetricsApiContract {
  service: string;
  port: number;
  basePath: string;
  schemaVersion: number;
  auth: { header: string; scheme: string; tokenEnv: string };
  priceDecimals: number;
  limits: {
    defaultLimit: number;
    maxLimit: number;
    defaultOverfetch: number;
    maxOverfetch: number;
    maxBodyBytes: number;
    requestTimeoutMs: number;
    clientTimeoutMs: number;
  };
  assets: string[];
  stages: string[];
  modes: string[];
  orders: string[];
  sorts: Record<
    string,
    {
      column: string;
      kind: string;
      crossAsset: boolean;
      table: string;
      allowNegative: boolean;
      maxScale: number;
    }
  >;
  routes: Record<string, { method: string; path: string }>;
  request: { example: unknown; positionExample: unknown };
  responses: {
    rowsExample: unknown;
    fallbackExample: unknown;
    totalsExample: unknown;
    healthExample: unknown;
    errorExample: unknown;
  };
  errorCodes: Record<string, number>;
}

describe('metrics api wire contract', () => {
  const contract = readContract<MetricsApiContract>('metrics-api.json');

  it('matches server constants, limits, routes, and error codes', () => {
    expect(contract.service).toBe('metrics-api');
    expect(contract.port).toBe(METRICS_API_PORT);
    expect(contract.basePath).toBe(METRICS_API_BASE_PATH);
    expect(contract.schemaVersion).toBe(METRICS_API_SCHEMA_VERSION);
    expect(contract.auth.header).toBe(METRICS_API_TOKEN_HEADER);
    expect(contract.auth.scheme).toBe('Bearer');
    expect(contract.priceDecimals).toBe(METRICS_PRICE_DECIMALS);
    expect(contract.limits.defaultLimit).toBe(DEFAULT_LIMIT);
    expect(contract.limits.maxLimit).toBe(MAX_LIMIT);
    expect(contract.limits.defaultOverfetch).toBe(DEFAULT_OVERFETCH);
    expect(contract.limits.maxOverfetch).toBe(MAX_OVERFETCH);
    expect(contract.limits.maxBodyBytes).toBe(16 * 1024);
    expect(contract.limits.requestTimeoutMs).toBe(8_000);
    expect(contract.limits.clientTimeoutMs).toBe(10_000);
    expect(Object.keys(contract.sorts)).toEqual(Object.keys(SORT_DEFINITIONS));
    expect(contract.routes.health).toEqual({
      method: 'GET',
      path: `${METRICS_API_BASE_PATH}/health`,
    });
    expect(contract.routes.ranked).toEqual({
      method: 'POST',
      path: `${METRICS_API_BASE_PATH}/ranked`,
    });
    expect(contract.routes.totals).toEqual({
      method: 'GET',
      path: `${METRICS_API_BASE_PATH}/totals`,
    });
    expect(contract.errorCodes).toEqual({
      UNAUTHORIZED: 401,
      INVALID_REQUEST: 400,
      NOT_FOUND: 404,
      METHOD_NOT_ALLOWED: 405,
      PAYLOAD_TOO_LARGE: 413,
      UNSUPPORTED_MEDIA_TYPE: 415,
      NOT_READY: 503,
      UNAVAILABLE: 503,
      TIMEOUT: 504,
      BUSY: 503,
      INTERNAL_ERROR: 500,
    });
    expect(Object.keys(contract.errorCodes)).toEqual([...ERROR_CODES]);
  });

  it('matches the sort vocabulary and validates fixture examples', () => {
    for (const [key, definition] of Object.entries(SORT_DEFINITIONS)) {
      expect(contract.sorts[key]).toEqual(definition);
    }
    expect(rankedRequestSchema.safeParse(contract.request.example).success).toBe(true);
    expect(rankedRequestSchema.safeParse(contract.request.positionExample).success).toBe(true);
    expect(rankedResponseSchema.safeParse(contract.responses.rowsExample).success).toBe(true);
    expect(rankedResponseSchema.safeParse(contract.responses.fallbackExample).success).toBe(true);
    expect(totalsResponseSchema.safeParse(contract.responses.totalsExample).success).toBe(true);
    expect(healthResponseSchema.safeParse(contract.responses.healthExample).success).toBe(true);
    expect(errorEnvelopeSchema.safeParse(contract.responses.errorExample).success).toBe(true);
    const rows = contract.responses.rowsExample as { rows: Array<Record<string, unknown>> };
    const sample = SORT_DEFINITIONS.marketcap;
    expect(isValidBoundaryValue(String(rows.rows[0]?.sort_text), sample)).toBe(true);
  });
});
