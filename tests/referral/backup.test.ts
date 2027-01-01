import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';

import type { Pool } from 'pg';
import { privateKeyToAccount } from 'viem/accounts';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import {
  CREATE_REFERRAL_CODE_TYPES,
  REFERRAL_CREATE_ACTION,
  referralTypedDataDomain,
} from '../../src/referral/auth.ts';
import {
  ReferralBackupIntegrityError,
  ReferralBackupShrinkError,
  runReferralBackup,
  runReferralRestore,
} from '../../src/referral/backup.ts';
import { createR2Client } from '../../src/referral/r2-client.ts';
import { createOrGetReferralCode, readReferralCodesSnapshot } from '../../src/referral/store.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
const describeDb = describe.skipIf(!databaseUrl);

const ACCOUNT_A = privateKeyToAccount(
  '0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80',
);
const ACCOUNT_B = privateKeyToAccount(
  '0x59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d',
);

interface MockR2Object {
  body: Buffer;
  contentType: string;
  lastModified: string;
}

function escapeXml(value: string): string {
  return value.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');
}

function createMockR2Server(bucketName: string) {
  const objects = new Map<string, MockR2Object>();
  const recordedAuthHeaders: string[] = [];
  const recordedPutLengths: Array<string | undefined> = [];

  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    const auth = req.headers.authorization;
    if (typeof auth === 'string') recordedAuthHeaders.push(auth);

    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    const prefixPath = `/${bucketName}`;
    if (!url.pathname.startsWith(prefixPath)) {
      res.statusCode = 404;
      res.end('bucket not found');
      return;
    }

    const key = decodeURIComponent(url.pathname.slice(prefixPath.length).replace(/^\/+/, ''));
    const method = (req.method ?? 'GET').toUpperCase();

    if (method === 'GET' && url.searchParams.get('list-type') === '2') {
      const prefix = url.searchParams.get('prefix') ?? '';
      const matched = [...objects.entries()]
        .filter(([k]) => k.startsWith(prefix))
        .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
      const itemsXml = matched
        .map(
          ([k, obj]) =>
            `<Contents><Key>${escapeXml(k)}</Key><Size>${obj.body.byteLength}</Size><LastModified>${obj.lastModified}</LastModified></Contents>`,
        )
        .join('');
      const xml = `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><IsTruncated>false</IsTruncated>${itemsXml}</ListBucketResult>`;
      res.statusCode = 200;
      res.setHeader('content-type', 'application/xml');
      res.end(xml);
      return;
    }

    if (method === 'PUT') {
      recordedPutLengths.push(req.headers['content-length']);
      if (req.headers['content-length'] === undefined) {
        res.statusCode = 411;
        res.end('MissingContentLength');
        return;
      }
      const chunks: Buffer[] = [];
      req.on('data', (chunk: Buffer) => chunks.push(chunk));
      req.on('end', () => {
        objects.set(key, {
          body: Buffer.concat(chunks),
          contentType: String(req.headers['content-type'] ?? 'application/octet-stream'),
          lastModified: new Date().toISOString(),
        });
        res.statusCode = 200;
        res.setHeader('etag', '"mock-etag"');
        res.end();
      });
      return;
    }

    if (method === 'HEAD') {
      const obj = objects.get(key);
      if (obj === undefined) {
        res.statusCode = 404;
        res.end();
        return;
      }
      res.statusCode = 200;
      res.setHeader('content-length', String(obj.body.byteLength));
      res.setHeader('etag', '"mock-etag"');
      res.end();
      return;
    }

    if (method === 'GET') {
      const obj = objects.get(key);
      if (obj === undefined) {
        res.statusCode = 404;
        res.end();
        return;
      }
      res.statusCode = 200;
      res.setHeader('content-type', obj.contentType);
      res.setHeader('content-length', String(obj.body.byteLength));
      res.end(obj.body);
      return;
    }

    if (method === 'DELETE') {
      objects.delete(key);
      res.statusCode = 204;
      res.end();
      return;
    }

    res.statusCode = 405;
    res.end();
  });

  return {
    objects,
    recordedAuthHeaders,
    recordedPutLengths,
    async start(): Promise<string> {
      return await new Promise((resolve) => {
        server.listen(0, '127.0.0.1', () => {
          const addr = server.address();
          if (addr === null || typeof addr === 'string') throw new Error('unexpected addr');
          resolve(`http://127.0.0.1:${addr.port}`);
        });
      });
    },
    async close(): Promise<void> {
      await new Promise<void>((resolve, reject) => {
        server.close((err) => (err ? reject(err) : resolve()));
      });
    },
  };
}

async function seedAccount(
  pool: Pool,
  account: ReturnType<typeof privateKeyToAccount>,
  nonceByte: string,
) {
  const nonce = `0x${nonceByte.repeat(32)}` as `0x${string}`;
  const deadline = Math.floor(Date.now() / 1000) + 300;
  const signature = await account.signTypedData({
    domain: referralTypedDataDomain(11155111),
    types: CREATE_REFERRAL_CODE_TYPES,
    primaryType: 'CreateReferralCode',
    message: {
      appDomain: 'outrun.build',
      account: account.address,
      action: REFERRAL_CREATE_ACTION,
      nonce,
      deadline: BigInt(deadline),
    },
  });
  return createOrGetReferralCode(pool, {
    account: account.address.toLowerCase() as `0x${string}`,
    appDomain: 'outrun.build',
    chainId: 11155111,
    nonce,
    deadline,
    signature,
  });
}

describeDb('referral R2 backup & restore end-to-end', () => {
  const getPool = useDbSuite(['referral_codes']);
  const mockR2 = createMockR2Server('outrun-dr-private');
  let endpoint: string;

  beforeAll(async () => {
    endpoint = await mockR2.start();
  });

  beforeEach(() => {
    mockR2.objects.clear();
    mockR2.recordedAuthHeaders.length = 0;
    mockR2.recordedPutLengths.length = 0;
  });

  afterAll(async () => {
    await mockR2.close();
  });

  const makeClient = () =>
    createR2Client({
      endpoint,
      bucket: 'outrun-dr-private',
      accessKeyId: 'test-access-key',
      secretAccessKey: 'test-secret-key',
    });

  it('backs up with SigV4 + Content-Length, verifies, wipes DB, and restores with signature checks', async () => {
    const pool = getPool();
    await seedAccount(pool, ACCOUNT_A, '11');
    await seedAccount(pool, ACCOUNT_B, '22');
    const originalRows = await readReferralCodesSnapshot(pool);

    const r2 = makeClient();
    const backup = await runReferralBackup({
      pool,
      r2,
      prefix: 'referral-codes',
      retentionDays: 90,
      now: () => new Date('2027-01-01T03:15:00.000Z'),
    });

    expect(backup.manifest.rowCount).toBe(2);
    expect(backup.previousRowCount).toBeNull();
    expect(mockR2.objects.has('referral-codes/latest.json')).toBe(true);
    expect(mockR2.objects.has(backup.manifest.snapshotKey)).toBe(true);
    expect(mockR2.objects.has(backup.manifest.manifestKey)).toBe(true);
    expect(mockR2.recordedAuthHeaders.every((h) => h.startsWith('AWS4-HMAC-SHA256 '))).toBe(true);
    expect(mockR2.recordedPutLengths.every((len) => len !== undefined)).toBe(true);

    // Verify-only succeeds
    const verified = await runReferralRestore({
      r2,
      prefix: 'referral-codes',
      apply: false,
    });
    expect(verified.verifiedRows).toBe(2);
    expect(verified.applied).toBeNull();

    // Wipe DB and apply restore
    await pool.query('TRUNCATE referral_codes');
    const restored = await runReferralRestore({
      r2,
      prefix: 'referral-codes',
      pool,
      apply: true,
    });
    expect(restored.applied).toEqual({ total: 2, inserted: 2, alreadyPresent: 0 });
    expect(await readReferralCodesSnapshot(pool)).toEqual(originalRows);
  });

  it('blocks backup overwrite when rowCount shrinks unless --allow-shrink is passed', async () => {
    const pool = getPool();
    await seedAccount(pool, ACCOUNT_A, '33');
    await seedAccount(pool, ACCOUNT_B, '44');
    const r2 = makeClient();

    await runReferralBackup({
      pool,
      r2,
      prefix: 'referral-codes',
      retentionDays: 90,
      now: () => new Date('2027-01-01T03:15:00.000Z'),
    });

    // Simulate accidental table truncation
    await pool.query('TRUNCATE referral_codes');
    await expect(
      runReferralBackup({
        pool,
        r2,
        prefix: 'referral-codes',
        retentionDays: 90,
        now: () => new Date('2027-01-02T03:15:00.000Z'),
      }),
    ).rejects.toThrow(ReferralBackupShrinkError);

    // latest.json still points to the 2-row snapshot
    const latest = JSON.parse(
      mockR2.objects.get('referral-codes/latest.json')!.body.toString('utf8'),
    ) as { rowCount: number };
    expect(latest.rowCount).toBe(2);

    // Explicit allowShrink succeeds
    const forced = await runReferralBackup({
      pool,
      r2,
      prefix: 'referral-codes',
      retentionDays: 90,
      allowShrink: true,
      now: () => new Date('2027-01-02T03:15:00.000Z'),
    });
    expect(forced.manifest.rowCount).toBe(0);
  });

  it('prunes expired snapshots older than retentionDays while preserving at least minKeep', async () => {
    const pool = getPool();
    await seedAccount(pool, ACCOUNT_A, '66');
    const r2 = makeClient();

    // Seed 9 old snapshots across 2026
    for (let day = 1; day <= 9; day += 1) {
      const dd = String(day).padStart(2, '0');
      const stem = `referral-codes/snapshots/2026/01/${dd}/referral-codes-202601${dd}T031500Z-deadbeef`;
      mockR2.objects.set(`${stem}.jsonl.gz`, {
        body: Buffer.from('old'),
        contentType: 'application/gzip',
        lastModified: `2026-01-${dd}T03:15:00.000Z`,
      });
      mockR2.objects.set(`${stem}.manifest.json`, {
        body: Buffer.from('{}'),
        contentType: 'application/json',
        lastModified: `2026-01-${dd}T03:15:00.000Z`,
      });
    }

    const result = await runReferralBackup({
      pool,
      r2,
      prefix: 'referral-codes',
      retentionDays: 90,
      minKeep: 7,
      now: () => new Date('2027-01-01T03:15:00.000Z'),
    });

    // Total 10 snapshots (9 old + 1 new): newest 7 kept (1 new + 6 old), oldest 3 deleted (6 objects)
    expect(result.prunedKeys).toHaveLength(6);
    const remainingSnapshots = [...mockR2.objects.keys()].filter((k) => k.endsWith('.jsonl.gz'));
    expect(remainingSnapshots).toHaveLength(7);
  });

  it('aborts restore if stored snapshot payload is tampered in R2', async () => {
    const pool = getPool();
    await seedAccount(pool, ACCOUNT_A, '77');
    const r2 = makeClient();
    const backup = await runReferralBackup({
      pool,
      r2,
      prefix: 'referral-codes',
      retentionDays: 90,
      now: () => new Date('2027-01-01T03:15:00.000Z'),
    });

    // Corrupt a byte inside the stored R2 object
    const obj = mockR2.objects.get(backup.manifest.snapshotKey)!;
    const corrupted = Buffer.from(obj.body);
    corrupted[0] = (corrupted[0]! ^ 0xff) & 0xff;
    mockR2.objects.set(backup.manifest.snapshotKey, { ...obj, body: corrupted });

    await expect(
      runReferralRestore({
        r2,
        prefix: 'referral-codes',
        apply: false,
      }),
    ).rejects.toThrow(ReferralBackupIntegrityError);
  });
});
