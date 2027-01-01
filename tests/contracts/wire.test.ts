// Cross-repo wire contracts: the recompute endpoint and the worker heartbeat
// note. The fixtures in contracts/ are the files the frontend can pin; these
// tests keep the backend constants and serializers equal to them.
import { readFileSync } from 'node:fs';

import { describe, expect, it } from 'vitest';

import { parseWorkerLaneErrors } from '../../src/health/parse.ts';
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
import { REFERRAL_API_BASE_PATH, REFERRAL_API_PORT } from '../../src/referral/config.ts';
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

interface ReferralApiContract {
  port: number;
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
}

describe('referral api wire contract', () => {
  const contract = readContract<ReferralApiContract>('referral-api.json');

  it('matches server constants, code grammar, EIP-712 schema, and error codes', () => {
    expect(contract.port).toBe(REFERRAL_API_PORT);
    expect(contract.basePath).toBe(REFERRAL_API_BASE_PATH);
    expect(contract.code.alphabet).toBe(REFERRAL_CODE_ALPHABET);
    expect(contract.code.length).toBe(REFERRAL_CODE_LENGTH);
    expect(contract.code.pattern).toBe(REFERRAL_CODE_PATTERN.source);
    expect(contract.eip712.domainName).toBe(REFERRAL_DOMAIN_NAME);
    expect(contract.eip712.domainVersion).toBe(REFERRAL_DOMAIN_VERSION);
    expect(contract.eip712.primaryType).toBe('CreateReferralCode');
    expect(contract.eip712.action).toBe(REFERRAL_CREATE_ACTION);
    expect(contract.eip712.maxDeadlineSkewSeconds).toBe(REFERRAL_MAX_DEADLINE_SKEW_SECONDS);
    expect(contract.eip712.defaultAllowedChainIds).toEqual([...DEFAULT_ALLOWED_REFERRAL_CHAIN_IDS]);
    expect(contract.eip712.types.CreateReferralCode).toEqual([
      ...CREATE_REFERRAL_CODE_TYPES.CreateReferralCode,
    ]);
    expect(contract.errorCodes).toEqual([...REFERRAL_ERROR_CODES]);
  });
});
