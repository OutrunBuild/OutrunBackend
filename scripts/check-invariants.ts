// Source-level invariants that behavior tests cannot see: money/verse_id
// conversions, migration immutability, lane import boundaries, and the
// backend <-> OutrunDapp chain/address contract.
//
//   pnpm invariants                 check the tree
//   pnpm invariants:update          append new migration hashes
//
// The migration manifest is append-only: existing hashes must match, so an
// edited applied migration fails even in update mode.
import { createHash } from 'node:crypto';
import { existsSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, join, relative, resolve, sep } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const LANES = ['price', 'structure', 'rollup', 'treasury', 'reconcile', 'candle'] as const;
type Lane = (typeof LANES)[number];

const LANE_SET: ReadonlySet<string> = new Set(LANES);

/** JSON fixtures vendored by the frontend under contracts/outrun-backend/. */
const CONTRACT_FILES = ['recompute.json', 'heartbeat-note.json', 'schema.json'] as const;
/** Fixtures checked for exact parity whenever mirrored into the frontend checkout. */
const OPTIONAL_CONTRACT_FILES = ['account-api.json', 'metrics-api.json'] as const;

// Money/verse identifiers. Counts, chain ids, timestamps, and token decimals
// are not money and stay allowed.
const MONEY_ARG =
  /\b(?:verseId|verse_id|[A-Za-z0-9_]*(?:uasset|UAsset|market_cap|marketCap|treasury_usd|treasuryUsd|local_supply|localSupply|omni_supply|omniSupply|leverage_debt|leverageDebt|leverage_interest|leverageInterest|genesis_raised|genesisRaised|preorder_raised|preorderRaised|volume_uasset|volumeUasset|supply|Supply|raised|Raised|volume|Volume|debt|Debt|interest|Interest|balance|Balance|balances|Balances|amount|Amount|amounts|Amounts|Usd|usd))\b/;
const NUMERIC_CONVERSION = /\b(?:Number|parseInt|parseFloat)\s*\(\s*([^)]*)/g;

const IMPORT_RE = /^\s*import\s+(type\s+)?(?:[^'"]*?\s+from\s+)?['"]([^'"]+)['"]/gm;
const DYNAMIC_IMPORT_RE = /\bimport\s*\(\s*['"]([^'"]+)['"]\s*\)/g;

function walkFiles(dir: string, predicate: (file: string) => boolean): string[] {
  if (!existsSync(dir)) return [];
  const out: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) out.push(...walkFiles(path, predicate));
    else if (predicate(path)) out.push(path);
  }
  return out;
}

function sha256(path: string): string {
  return createHash('sha256').update(readFileSync(path)).digest('hex');
}

function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`;
  if (value !== null && typeof value === 'object') {
    const record = value as Record<string, unknown>;
    return `{${Object.keys(record)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${canonicalJson(record[key])}`)
      .join(',')}}`;
  }
  return JSON.stringify(value) ?? 'null';
}

/** Number/parseInt/parseFloat on a money or verse-id expression. */
export function checkNumeric(root: string): string[] {
  const problems: string[] = [];
  for (const file of walkFiles(join(root, 'src'), (path) => path.endsWith('.ts'))) {
    const rel = relative(root, file);
    const lines = readFileSync(file, 'utf8').split('\n');
    lines.forEach((line, index) => {
      const trimmed = line.trimStart();
      if (trimmed.startsWith('//') || trimmed.startsWith('*') || trimmed.startsWith('/*')) return;
      for (const match of line.matchAll(NUMERIC_CONVERSION)) {
        if (MONEY_ARG.test(match[1] ?? '')) {
          problems.push(`${rel}:${index + 1}: ${match[0]} converts a money/verse value`);
        }
      }
    });
  }
  return problems;
}

const CANDLE_STREAM_FILES = [
  'src/candle-stream.ts',
  'src/candles/stream-server.ts',
  'src/candles/ipc.ts',
] as const;
const CANDLE_STREAM_FORBIDDEN_MODULES = new Set(['pg', 'viem']);
const CANDLE_STREAM_FORBIDDEN_BASENAMES = new Set([
  'db.ts',
  'runtime.ts',
  'store.ts',
  'rpc.ts',
  'engine.ts',
  'worker.ts',
  'history.ts',
  'backfill.ts',
  'cutover.ts',
  'registry.ts',
  'tail.ts',
]);

/** The public stream process must not import DB/RPC credential or write paths. */
export function checkCandleStreamBoundary(root: string): string[] {
  const problems: string[] = [];
  for (const relative of CANDLE_STREAM_FILES) {
    const file = join(root, relative);
    if (!existsSync(file)) continue;
    const text = readFileSync(file, 'utf8')
      .replace(/\/\*[\s\S]*?\*\//g, '')
      .split('\n')
      .filter((line) => !line.trimStart().startsWith('//'))
      .join('\n');
    for (const match of text.matchAll(IMPORT_RE)) {
      const specifier = match[2] ?? '';
      const base = specifier.split('/').pop() ?? specifier;
      if (
        CANDLE_STREAM_FORBIDDEN_MODULES.has(specifier) ||
        CANDLE_STREAM_FORBIDDEN_BASENAMES.has(base)
      ) {
        // Type-only imports are erased and cannot carry credentials.
        if (match[1] !== undefined) continue;
        problems.push(`${relative}: stream process imports forbidden module ${specifier}`);
      }
    }
  }
  return problems;
}

export type MigrationCheck = { problems: string[]; updated: boolean };

/** SHA-256 manifest for migrations/*.sql; append-only. */
export function checkMigrations(root: string, update = false): MigrationCheck {
  const dir = join(root, 'migrations');
  const manifestPath = join(dir, '.manifest.json');
  if (!existsSync(dir))
    return { problems: [`migrations directory missing: ${dir}`], updated: false };

  const files = readdirSync(dir)
    .filter((name) => name.endsWith('.sql'))
    .sort();
  const problems: string[] = [];
  const manifestMissing = !existsSync(manifestPath);
  let manifest: { note?: string; files?: Record<string, string> } = {};

  if (!manifestMissing) {
    try {
      const parsed: unknown = JSON.parse(readFileSync(manifestPath, 'utf8'));
      if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
        return { problems: ['migrations/.manifest.json must be a JSON object'], updated: false };
      }
      manifest = parsed as typeof manifest;
    } catch {
      return { problems: ['migrations/.manifest.json is not valid JSON'], updated: false };
    }
    if (
      manifest.files !== undefined &&
      (typeof manifest.files !== 'object' ||
        manifest.files === null ||
        Array.isArray(manifest.files))
    ) {
      return { problems: ['migrations/.manifest.json files must be an object'], updated: false };
    }
  } else if (!update) {
    problems.push('migrations/.manifest.json is missing; run pnpm invariants:update');
  }

  const recorded = manifest.files ?? {};
  const recordedNames = Object.keys(recorded);
  // Existing entries must be a prefix of the sorted files: a new migration may
  // only be appended, never inserted between applied files.
  const prefix = files.slice(0, recordedNames.length);
  if (
    recordedNames.length > files.length ||
    recordedNames.some((name, index) => name !== prefix[index])
  ) {
    problems.push(
      'migrations/.manifest.json order does not match sorted migrations; a file was inserted, removed, or reordered',
    );
  }

  for (const name of recordedNames) {
    if (!files.includes(name)) {
      problems.push(
        `migrations/${name} is recorded but missing; applied migrations cannot be deleted`,
      );
      continue;
    }
    if (recorded[name] !== sha256(join(dir, name))) {
      problems.push(
        `migrations/${name} changed after it was recorded; append a new migration instead`,
      );
    }
  }

  const added = files.filter((name) => recorded[name] === undefined);
  if (update && added.length > 0) {
    // Keep the recorded hashes exactly; only new files are added.
    const next: Record<string, string> = {};
    for (const name of files) next[name] = recorded[name] ?? sha256(join(dir, name));
    writeFileSync(
      manifestPath,
      `${JSON.stringify(
        {
          note: 'SHA-256 of applied migrations. Append new files; run pnpm invariants:update.',
          files: next,
        },
        null,
        2,
      )}\n`,
    );
  } else if (!update && !manifestMissing) {
    for (const name of added) {
      problems.push(`migrations/${name} is not recorded; run pnpm invariants:update`);
    }
  }

  return {
    problems,
    updated: update && problems.length === 0 && (added.length > 0 || manifestMissing),
  };
}

function laneOf(root: string, file: string): Lane | null {
  const rel = relative(join(root, 'src', 'lanes'), file)
    .split(sep)
    .join('/');
  const first = rel.split('/')[0];
  if (first === undefined) return null;
  const lane = first.endsWith('.ts') ? first.slice(0, -3) : first;
  return LANE_SET.has(lane) ? (lane as Lane) : null;
}

function crossLaneTarget(root: string, file: string, specifier: string, lane: Lane): Lane | null {
  if (!specifier.startsWith('.')) return null;
  const base = resolve(dirname(file), specifier);
  const candidates = [base, `${base}.ts`, join(base, 'index.ts')];
  const lanesRoot = join(root, 'src', 'lanes');
  for (const candidate of candidates) {
    const rel = relative(lanesRoot, candidate).split(sep).join('/');
    const first = rel.split('/')[0];
    if (first === undefined) continue;
    const targetLane = first.endsWith('.ts') ? first.slice(0, -3) : first;
    if (LANE_SET.has(targetLane) && targetLane !== lane) return targetLane as Lane;
  }
  return null;
}

/** Lanes may share types, never value imports from another lane. */
export function checkLaneImports(root: string): string[] {
  const problems: string[] = [];
  const lanesRoot = join(root, 'src', 'lanes');
  for (const file of walkFiles(lanesRoot, (path) => path.endsWith('.ts'))) {
    const lane = laneOf(root, file);
    if (lane === null) continue;
    const rel = relative(root, file);
    const text = readFileSync(file, 'utf8')
      .replace(/\/\*[\s\S]*?\*\//g, '')
      .split('\n')
      .filter((line) => !line.trimStart().startsWith('//'))
      .join('\n');
    for (const match of text.matchAll(IMPORT_RE)) {
      if (match[1] !== undefined) continue; // import type
      const target = crossLaneTarget(root, file, match[2]!, lane);
      if (target !== null) {
        problems.push(
          `${rel}: value import from lane ${target} (${match[2]}); use import type for cross-lane types`,
        );
      }
    }
    for (const match of text.matchAll(DYNAMIC_IMPORT_RE)) {
      const target = crossLaneTarget(root, file, match[1]!, lane);
      if (target !== null) {
        problems.push(`${rel}: dynamic import from lane ${target} (${match[1]})`);
      }
    }
  }
  return problems;
}

export type CrossRepoCheck = { skipped: boolean; problems: string[] };

/** chain ids + contract addresses + vendored fixtures vs ../OutrunDapp; skip when absent. */
export function checkCrossRepo(
  root: string,
  frontendRoot = join(root, '..', 'OutrunDapp'),
): CrossRepoCheck {
  if (!existsSync(frontendRoot)) return { skipped: true, problems: [] };
  const problems: string[] = [];
  const backend = JSON.parse(readFileSync(join(root, 'config', 'chains.json'), 'utf8')) as {
    chains: Record<
      string,
      {
        contracts: Record<string, string>;
        treasuryWhitelist: Array<{ symbol: string; address: string }>;
      }
    >;
  };
  const backendIds = Object.keys(backend.chains)
    .map(Number)
    .sort((a, b) => a - b);

  const chainIdsTs = readFileSync(join(frontendRoot, 'lib', 'web3', 'chain-ids.ts'), 'utf8');
  const idsMatch = /TESTNET_CHAIN_IDS\s*=\s*\[([^\]]*)\]/.exec(chainIdsTs);
  if (idsMatch === null) {
    problems.push('frontend lib/web3/chain-ids.ts does not define TESTNET_CHAIN_IDS');
  } else {
    const frontendIds = [...idsMatch[1]!.matchAll(/\d+/g)]
      .map((match) => Number(match[0]))
      .sort((a, b) => a - b);
    if (JSON.stringify(frontendIds) !== JSON.stringify(backendIds)) {
      problems.push(
        `chain ids differ: backend [${backendIds.join(', ')}] vs frontend [${frontendIds.join(', ')}]`,
      );
    }
  }

  for (const [id, entry] of Object.entries(backend.chains)) {
    const deploymentPath = join(frontendRoot, 'deployments', `${id}.json`);
    if (!existsSync(deploymentPath)) {
      problems.push(`frontend deployments/${id}.json is missing`);
      continue;
    }
    const deployment = JSON.parse(readFileSync(deploymentPath, 'utf8')) as {
      chainId?: number;
      contracts: Record<string, string>;
    };
    if (deployment.chainId !== Number(id)) {
      problems.push(`frontend deployments/${id}.json has chainId ${deployment.chainId}`);
    }
    const frontendContracts = new Map(
      Object.entries(deployment.contracts).map(([name, address]) => [name, address.toLowerCase()]),
    );
    for (const [name, address] of Object.entries(entry.contracts)) {
      const frontendAddress = frontendContracts.get(name);
      if (frontendAddress === undefined) {
        problems.push(
          `chain ${id}: contract ${name} is missing from frontend deployments/${id}.json`,
        );
      } else if (frontendAddress !== address.toLowerCase()) {
        problems.push(
          `chain ${id}: contract ${name} address differs (backend ${address}, frontend ${frontendAddress})`,
        );
      }
    }
    const frontendAddresses = new Set(frontendContracts.values());
    for (const asset of entry.treasuryWhitelist) {
      if (!frontendAddresses.has(asset.address.toLowerCase())) {
        problems.push(
          `chain ${id}: treasury asset ${asset.symbol} address ${asset.address} is not in frontend deployments/${id}.json`,
        );
      }
    }
  }

  for (const name of CONTRACT_FILES) {
    const backendPath = join(root, 'contracts', name);
    const frontendPath = join(frontendRoot, 'contracts', 'outrun-backend', name);
    if (!existsSync(backendPath)) {
      problems.push(`backend contracts/${name} is missing`);
      continue;
    }
    if (!existsSync(frontendPath)) {
      problems.push(`frontend contracts/outrun-backend/${name} is missing`);
      continue;
    }
    const backendJson: unknown = JSON.parse(readFileSync(backendPath, 'utf8'));
    const frontendJson: unknown = JSON.parse(readFileSync(frontendPath, 'utf8'));
    if (canonicalJson(backendJson) !== canonicalJson(frontendJson)) {
      problems.push(
        `contracts/${name} differs from frontend contracts/outrun-backend/${name}; re-copy the backend fixture`,
      );
    }
  }

  for (const name of OPTIONAL_CONTRACT_FILES) {
    const backendPath = join(root, 'contracts', name);
    const frontendPath = join(frontendRoot, 'contracts', 'outrun-backend', name);
    if (!existsSync(backendPath)) {
      problems.push(`backend contracts/${name} is missing`);
      continue;
    }
    if (!existsSync(frontendPath)) continue;
    const backendJson: unknown = JSON.parse(readFileSync(backendPath, 'utf8'));
    const frontendJson: unknown = JSON.parse(readFileSync(frontendPath, 'utf8'));
    if (canonicalJson(backendJson) !== canonicalJson(frontendJson)) {
      problems.push(
        `contracts/${name} differs from frontend contracts/outrun-backend/${name}; re-copy the backend fixture`,
      );
    }
  }

  return { skipped: false, problems };
}

function main(): void {
  const root = fileURLToPath(new URL('..', import.meta.url));
  const update = process.argv.includes('--update-migrations');

  if (update) {
    const result = checkMigrations(root, true);
    if (result.problems.length > 0) {
      console.error('invariants: migration manifest update failed');
      for (const problem of result.problems) console.error(` - ${problem}`);
      process.exitCode = 1;
      return;
    }
    console.log(
      result.updated
        ? 'invariants: migration manifest updated'
        : 'invariants: migration manifest already current',
    );
    return;
  }

  const problems = [
    ...checkNumeric(root),
    ...checkMigrations(root, false).problems,
    ...checkLaneImports(root),
    ...checkCandleStreamBoundary(root),
  ];
  const crossRepo = checkCrossRepo(root);
  if (crossRepo.skipped) {
    console.error('invariants: cross-repo check skipped (../OutrunDapp not found)');
  }
  problems.push(...crossRepo.problems);

  if (problems.length > 0) {
    console.error(`invariants FAIL (${problems.length})`);
    for (const problem of problems) console.error(` - ${problem}`);
    process.exitCode = 1;
    return;
  }
  console.log('invariants OK: numeric, migrations, lane imports, cross-repo');
}

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    main();
  } catch (error) {
    console.error(`invariants ERROR: ${error instanceof Error ? error.message : String(error)}`);
    process.exitCode = 1;
  }
}
