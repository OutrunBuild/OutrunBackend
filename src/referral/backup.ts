import { createHash } from 'node:crypto';
import { gunzipSync, gzipSync } from 'node:zlib';

import type { Pool } from 'pg';
import { z } from 'zod';

import {
  normalizeEvmAddress,
  verifyCreateReferralCodeSignature,
  type NormalizedAddress,
} from './auth.ts';
import { normalizeReferralCode } from './code.ts';
import type { R2Client } from './r2-client.ts';
import {
  readReferralCodesSnapshot,
  restoreReferralCodes,
  type ReferralCodeRow,
  type RestoreResult,
} from './store.ts';

export const REFERRAL_BACKUP_SCHEMA_VERSION = 1;
export const REFERRAL_BACKUP_MIN_KEEP = 7;

export class ReferralBackupShrinkError extends Error {
  readonly previousCount: number;
  readonly currentCount: number;

  constructor(previousCount: number, currentCount: number) {
    super(
      `refusing to overwrite latest referral backup: rowCount shrunk from ${previousCount} to ${currentCount} (pass --allow-shrink to override)`,
    );
    this.name = 'ReferralBackupShrinkError';
    this.previousCount = previousCount;
    this.currentCount = currentCount;
  }
}

export class ReferralBackupIntegrityError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ReferralBackupIntegrityError';
  }
}

export interface ReferralBackupManifest {
  schemaVersion: 1;
  createdAt: string;
  rowCount: number;
  jsonlBytes: number;
  gzipBytes: number;
  jsonlSha256: string;
  gzipSha256: string;
  snapshotKey: string;
  manifestKey: string;
  firstCode: string | null;
  lastCode: string | null;
}

const backupRowSchema = z.object({
  code: z.string(),
  address: z.string(),
  appDomain: z.string().min(1),
  chainId: z.number().int().positive(),
  nonce: z.string().regex(/^0x[0-9a-f]{64}$/),
  deadline: z.number().int().positive(),
  signature: z.string().regex(/^0x[0-9a-f]{130}$/),
  sigVersion: z.literal(1),
  createdAt: z
    .string()
    .min(1)
    .refine((value) => Number.isFinite(Date.parse(value)), 'invalid createdAt timestamp'),
});

const safeObjectKeySchema = z
  .string()
  .min(1)
  .refine((value) => !value.includes('..') && !value.startsWith('/'), 'unsafe object key');

const backupManifestSchema = z.object({
  schemaVersion: z.literal(1),
  createdAt: z
    .string()
    .min(1)
    .refine((value) => Number.isFinite(Date.parse(value)), 'invalid createdAt timestamp'),
  rowCount: z.number().int().nonnegative(),
  jsonlBytes: z.number().int().nonnegative(),
  gzipBytes: z.number().int().positive(),
  jsonlSha256: z.string().regex(/^[0-9a-f]{64}$/),
  gzipSha256: z.string().regex(/^[0-9a-f]{64}$/),
  snapshotKey: safeObjectKeySchema,
  manifestKey: safeObjectKeySchema,
  firstCode: z.string().nullable(),
  lastCode: z.string().nullable(),
});

function sha256Hex(data: Uint8Array): string {
  return createHash('sha256').update(data).digest('hex');
}

function formatSnapshotTimestamp(date: Date): {
  yyyy: string;
  mm: string;
  dd: string;
  compact: string;
} {
  const iso = date.toISOString();
  const yyyy = iso.slice(0, 4);
  const mm = iso.slice(5, 7);
  const dd = iso.slice(8, 10);
  const hh = iso.slice(11, 13);
  const mi = iso.slice(14, 16);
  const ss = iso.slice(17, 19);
  return { yyyy, mm, dd, compact: `${yyyy}${mm}${dd}T${hh}${mi}${ss}Z` };
}

export interface SerializedReferralSnapshot {
  jsonl: Buffer;
  gzip: Buffer;
  jsonlSha256: string;
  gzipSha256: string;
  rowCount: number;
  firstCode: string | null;
  lastCode: string | null;
}

/**
 * Deterministic JSONL + gzip serializer for referral_codes rows.
 */
export function serializeReferralSnapshot(
  rows: readonly ReferralCodeRow[],
): SerializedReferralSnapshot {
  const lines = rows.map((row) =>
    JSON.stringify({
      code: row.code,
      address: row.address,
      appDomain: row.appDomain,
      chainId: row.chainId,
      nonce: row.nonce,
      deadline: row.deadline,
      signature: row.signature,
      sigVersion: row.sigVersion,
      createdAt: row.createdAt,
    }),
  );
  const jsonlText = lines.length > 0 ? `${lines.join('\n')}\n` : '';
  const jsonl = Buffer.from(jsonlText, 'utf8');
  const gzip = gzipSync(jsonl, { level: 9 });
  return {
    jsonl,
    gzip,
    jsonlSha256: sha256Hex(jsonl),
    gzipSha256: sha256Hex(gzip),
    rowCount: rows.length,
    firstCode: rows[0]?.code ?? null,
    lastCode: rows.length > 0 ? rows[rows.length - 1]!.code : null,
  };
}

/**
 * Parse and cryptographically verify a backup snapshot payload against its manifest.
 * Re-verifies every row's EIP-712 signature so corrupted or tampered snapshots fail closed.
 */
export async function verifyReferralSnapshotPayload(
  manifest: ReferralBackupManifest,
  gzipBytes: Uint8Array,
): Promise<ReferralCodeRow[]> {
  if (gzipBytes.byteLength !== manifest.gzipBytes) {
    throw new ReferralBackupIntegrityError(
      `gzip byte length mismatch: expected ${manifest.gzipBytes}, got ${gzipBytes.byteLength}`,
    );
  }
  const actualGzipSha = sha256Hex(gzipBytes);
  if (actualGzipSha !== manifest.gzipSha256) {
    throw new ReferralBackupIntegrityError(
      `gzip sha256 mismatch: expected ${manifest.gzipSha256}, got ${actualGzipSha}`,
    );
  }
  let jsonlBuffer: Buffer;
  try {
    jsonlBuffer = gunzipSync(gzipBytes);
  } catch {
    throw new ReferralBackupIntegrityError('failed to gunzip referral snapshot payload');
  }
  if (jsonlBuffer.byteLength !== manifest.jsonlBytes) {
    throw new ReferralBackupIntegrityError(
      `jsonl byte length mismatch: expected ${manifest.jsonlBytes}, got ${jsonlBuffer.byteLength}`,
    );
  }
  const actualJsonlSha = sha256Hex(jsonlBuffer);
  if (actualJsonlSha !== manifest.jsonlSha256) {
    throw new ReferralBackupIntegrityError(
      `jsonl sha256 mismatch: expected ${manifest.jsonlSha256}, got ${actualJsonlSha}`,
    );
  }
  const text = jsonlBuffer.toString('utf8');
  const lines = text.length === 0 ? [] : text.split('\n').filter((line) => line.length > 0);
  if (lines.length !== manifest.rowCount) {
    throw new ReferralBackupIntegrityError(
      `rowCount mismatch: manifest=${manifest.rowCount}, parsed=${lines.length}`,
    );
  }

  const seenCodes = new Set<string>();
  const seenAddresses = new Set<string>();
  const rows: ReferralCodeRow[] = [];

  for (let idx = 0; idx < lines.length; idx += 1) {
    let raw: unknown;
    try {
      raw = JSON.parse(lines[idx]!);
    } catch {
      throw new ReferralBackupIntegrityError(`invalid JSON at snapshot line ${idx + 1}`);
    }
    const parsed = backupRowSchema.safeParse(raw);
    if (!parsed.success) {
      throw new ReferralBackupIntegrityError(`invalid row schema at snapshot line ${idx + 1}`);
    }
    const normalizedCode = normalizeReferralCode(parsed.data.code);
    if (normalizedCode !== parsed.data.code) {
      throw new ReferralBackupIntegrityError(`invalid referral code at snapshot line ${idx + 1}`);
    }
    const normalizedAddress = normalizeEvmAddress(parsed.data.address);
    if (normalizedAddress !== parsed.data.address) {
      throw new ReferralBackupIntegrityError(`invalid address at snapshot line ${idx + 1}`);
    }
    if (seenCodes.has(normalizedCode)) {
      throw new ReferralBackupIntegrityError(`duplicate code ${normalizedCode} in snapshot`);
    }
    if (seenAddresses.has(normalizedAddress)) {
      throw new ReferralBackupIntegrityError(`duplicate address ${normalizedAddress} in snapshot`);
    }
    seenCodes.add(normalizedCode);
    seenAddresses.add(normalizedAddress);

    const sigValid = await verifyCreateReferralCodeSignature({
      account: normalizedAddress,
      appDomain: parsed.data.appDomain,
      chainId: parsed.data.chainId,
      nonce: parsed.data.nonce as `0x${string}`,
      deadline: parsed.data.deadline,
      signature: parsed.data.signature as `0x${string}`,
    });
    if (!sigValid) {
      throw new ReferralBackupIntegrityError(
        `invalid EIP-712 signature for code ${normalizedCode} at snapshot line ${idx + 1}`,
      );
    }
    rows.push({
      code: normalizedCode,
      address: normalizedAddress as NormalizedAddress,
      appDomain: parsed.data.appDomain,
      chainId: parsed.data.chainId,
      nonce: parsed.data.nonce as `0x${string}`,
      deadline: parsed.data.deadline,
      signature: parsed.data.signature as `0x${string}`,
      sigVersion: 1,
      createdAt: parsed.data.createdAt,
    });
  }

  const expectedFirst = rows[0]?.code ?? null;
  const expectedLast = rows.length > 0 ? rows[rows.length - 1]!.code : null;
  if (expectedFirst !== manifest.firstCode || expectedLast !== manifest.lastCode) {
    throw new ReferralBackupIntegrityError('snapshot boundary codes do not match manifest');
  }

  return rows;
}

export function parseBackupManifest(bytes: Uint8Array): ReferralBackupManifest {
  let raw: unknown;
  try {
    raw = JSON.parse(Buffer.from(bytes).toString('utf8'));
  } catch {
    throw new ReferralBackupIntegrityError('backup manifest is not valid JSON');
  }
  const parsed = backupManifestSchema.safeParse(raw);
  if (!parsed.success) {
    throw new ReferralBackupIntegrityError('backup manifest failed schema validation');
  }
  return parsed.data;
}

const SNAPSHOT_STEM_RE =
  /^(.*\/snapshots\/\d{4}\/\d{2}\/\d{2}\/referral-codes-(\d{8}T\d{6}Z)-[0-9a-f]{8})\.(jsonl\.gz|manifest\.json)$/;

function parseCompactUtc(compact: string): number {
  const iso = `${compact.slice(0, 4)}-${compact.slice(4, 6)}-${compact.slice(6, 8)}T${compact.slice(9, 11)}:${compact.slice(11, 13)}:${compact.slice(13, 15)}Z`;
  return Date.parse(iso);
}

export interface BackupRunOptions {
  pool: Pool;
  r2: R2Client;
  prefix: string;
  retentionDays: number;
  allowShrink?: boolean | undefined;
  minKeep?: number | undefined;
  now?: (() => Date) | undefined;
}

export interface BackupRunResult {
  manifest: ReferralBackupManifest;
  previousRowCount: number | null;
  prunedKeys: string[];
}

export async function runReferralBackup(options: BackupRunOptions): Promise<BackupRunResult> {
  const nowDate = (options.now ?? (() => new Date()))();
  const latestKey = `${options.prefix}/latest.json`;

  const rows = await readReferralCodesSnapshot(options.pool);
  const previousBytes = await options.r2.getObject(latestKey);
  const previousManifest = previousBytes !== null ? parseBackupManifest(previousBytes) : null;
  if (
    previousManifest !== null &&
    rows.length < previousManifest.rowCount &&
    options.allowShrink !== true
  ) {
    throw new ReferralBackupShrinkError(previousManifest.rowCount, rows.length);
  }

  const serialized = serializeReferralSnapshot(rows);
  const ts = formatSnapshotTimestamp(nowDate);
  const stem = `${options.prefix}/snapshots/${ts.yyyy}/${ts.mm}/${ts.dd}/referral-codes-${ts.compact}-${serialized.jsonlSha256.slice(0, 8)}`;
  const snapshotKey = `${stem}.jsonl.gz`;
  const manifestKey = `${stem}.manifest.json`;

  const manifest: ReferralBackupManifest = {
    schemaVersion: REFERRAL_BACKUP_SCHEMA_VERSION,
    createdAt: nowDate.toISOString(),
    rowCount: serialized.rowCount,
    jsonlBytes: serialized.jsonl.byteLength,
    gzipBytes: serialized.gzip.byteLength,
    jsonlSha256: serialized.jsonlSha256,
    gzipSha256: serialized.gzipSha256,
    snapshotKey,
    manifestKey,
    firstCode: serialized.firstCode,
    lastCode: serialized.lastCode,
  };
  const manifestJson = `${JSON.stringify(manifest, null, 2)}\n`;

  await options.r2.putObject(snapshotKey, serialized.gzip, 'application/gzip');
  await options.r2.putObject(manifestKey, manifestJson, 'application/json; charset=utf-8');

  const snapshotHead = await options.r2.headObject(snapshotKey);
  if (
    !snapshotHead.exists ||
    (snapshotHead.contentLength !== null &&
      snapshotHead.contentLength !== serialized.gzip.byteLength)
  ) {
    throw new ReferralBackupIntegrityError(
      `HEAD verification failed for uploaded snapshot ${snapshotKey}`,
    );
  }
  const manifestHead = await options.r2.headObject(manifestKey);
  if (!manifestHead.exists) {
    throw new ReferralBackupIntegrityError(
      `HEAD verification failed for uploaded manifest ${manifestKey}`,
    );
  }

  await options.r2.putObject(latestKey, manifestJson, 'application/json; charset=utf-8');

  const prunedKeys = await pruneExpiredBackups({
    r2: options.r2,
    prefix: options.prefix,
    retentionDays: options.retentionDays,
    minKeep: options.minKeep ?? REFERRAL_BACKUP_MIN_KEEP,
    protectedStem: stem,
    nowMs: nowDate.getTime(),
  });

  return {
    manifest,
    previousRowCount: previousManifest?.rowCount ?? null,
    prunedKeys,
  };
}

export async function pruneExpiredBackups(options: {
  r2: R2Client;
  prefix: string;
  retentionDays: number;
  minKeep: number;
  protectedStem: string;
  nowMs: number;
}): Promise<string[]> {
  const listed = await options.r2.listObjects(`${options.prefix}/snapshots/`);
  const groups = new Map<string, { timestampMs: number; keys: string[] }>();

  for (const obj of listed) {
    const match = SNAPSHOT_STEM_RE.exec(obj.key);
    if (match === null) continue;
    const stem = match[1]!;
    const tsMs = parseCompactUtc(match[2]!);
    const existing = groups.get(stem);
    if (existing === undefined) {
      groups.set(stem, { timestampMs: tsMs, keys: [obj.key] });
    } else {
      existing.keys.push(obj.key);
    }
  }

  const sorted = [...groups.entries()].sort((a, b) => b[1].timestampMs - a[1].timestampMs);
  const cutoffMs = options.nowMs - options.retentionDays * 86_400_000;
  const prunedKeys: string[] = [];

  for (let idx = 0; idx < sorted.length; idx += 1) {
    const [stem, group] = sorted[idx]!;
    if (idx < options.minKeep) continue;
    if (stem === options.protectedStem) continue;
    if (group.timestampMs >= cutoffMs) continue;
    for (const key of group.keys) {
      await options.r2.deleteObject(key);
      prunedKeys.push(key);
    }
  }

  return prunedKeys;
}

export interface RestoreRunOptions {
  r2: R2Client;
  prefix: string;
  manifestKey?: string | undefined;
  pool?: Pool | undefined;
  apply: boolean;
}

export interface RestoreRunResult {
  manifest: ReferralBackupManifest;
  verifiedRows: number;
  applied: RestoreResult | null;
}

export async function runReferralRestore(options: RestoreRunOptions): Promise<RestoreRunResult> {
  const manifestKey = options.manifestKey ?? `${options.prefix}/latest.json`;
  const manifestBytes = await options.r2.getObject(manifestKey);
  if (manifestBytes === null) {
    throw new ReferralBackupIntegrityError(`backup manifest not found at ${manifestKey}`);
  }
  const manifest = parseBackupManifest(manifestBytes);
  const snapshotBytes = await options.r2.getObject(manifest.snapshotKey);
  if (snapshotBytes === null) {
    throw new ReferralBackupIntegrityError(`backup snapshot not found at ${manifest.snapshotKey}`);
  }
  const verifiedRows = await verifyReferralSnapshotPayload(manifest, snapshotBytes);
  if (!options.apply) {
    return {
      manifest,
      verifiedRows: verifiedRows.length,
      applied: null,
    };
  }
  if (options.pool === undefined) {
    throw new Error('database pool is required when apply=true');
  }
  const applied = await restoreReferralCodes(options.pool, verifiedRows);
  return {
    manifest,
    verifiedRows: verifiedRows.length,
    applied,
  };
}
