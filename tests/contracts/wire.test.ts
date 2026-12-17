// Cross-repo wire contracts: the recompute endpoint and the worker heartbeat
// note. The fixtures in contracts/ are the files the frontend can pin; these
// tests keep the backend constants and serializers equal to them.
import { readFileSync } from 'node:fs';

import { describe, expect, it } from 'vitest';

import { parseWorkerLaneErrors } from '../../src/health/parse.ts';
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
