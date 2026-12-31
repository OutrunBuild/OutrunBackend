import { chunked } from '../../chunk.ts';
import { canRetryPerRow, queryWithRetry as query } from '../../db.ts';
import {
  DIRTY_MAX_ATTEMPTS,
  requeueDirty,
  requeueDirtyBatch,
  type DirtyRef,
} from '../../ingest/dirty.ts';
import type { VerseRow } from '../../ingest/graph.ts';
import { progressOf, sizeOf, type FundraisingLegs } from '../../metrics/derive.ts';

import type { ExistingVerseRow, RoundContext, SiblingLegRow, VerseOutcome } from './types.ts';
import { errorMessageOf as errorMessage } from '../../redact.ts';

const STRUCTURE_WRITE_BATCH_VERSES = 100;

function dirtyPriceUpsertClauseSql(attemptsParam: number): string {
  return `
    ON CONFLICT (chain_id, verse_id, lane) DO UPDATE
    SET invalidated_at = now(),
        attempts = CASE WHEN dirty.attempts >= $${attemptsParam}::int THEN 0 ELSE dirty.attempts END,
        next_attempt_at = CASE WHEN dirty.attempts >= $${attemptsParam}::int THEN now() ELSE dirty.next_attempt_at END`;
}

// Local-row upsert. Insert arm carries the identity columns (first sight);
// update arm refreshes only what this lane owns — stage tracks the lifecycle,
// the other identity columns keep their first-seen values. progress and
// local_supply coalesce so a missing read never clobbers the last good value,
// and the WHERE guard compares against those post-COALESCE expressions so an
// unchanged replay skips both the write and the atomic dirty(price) upsert.
// Verse-level identity (raise_asset/flash_genesis/landed_chain_ids) and the
// verse-level size live in verse_totals and are written by UPSERT_TOTALS_SQL.
// leverage_debt is the borrowed principal behind the leveraged leg (only the genesis
// market cap reads it); every write carries it, so a NULL value is unknown and is
// healed when its queued re-read lands.
const VERSE_UPSERT_GUARD_SQL = `
  WHERE verse_metrics.stage IS DISTINCT FROM EXCLUDED.stage
     OR verse_metrics.genesis_raised IS DISTINCT FROM EXCLUDED.genesis_raised
     OR verse_metrics.leverage_interest IS DISTINCT FROM EXCLUDED.leverage_interest
     OR verse_metrics.credit_interest IS DISTINCT FROM EXCLUDED.credit_interest
     OR verse_metrics.leverage_debt IS DISTINCT FROM EXCLUDED.leverage_debt
     OR verse_metrics.preorder_raised IS DISTINCT FROM EXCLUDED.preorder_raised
     OR verse_metrics.local_holders IS DISTINCT FROM EXCLUDED.local_holders
     OR verse_metrics.local_supply IS DISTINCT FROM COALESCE(EXCLUDED.local_supply, verse_metrics.local_supply)
     OR verse_metrics.progress_sort IS DISTINCT FROM COALESCE(EXCLUDED.progress_sort, verse_metrics.progress_sort)
     OR verse_metrics.ends_at IS DISTINCT FROM EXCLUDED.ends_at
     OR verse_metrics.unlocks_at IS DISTINCT FROM EXCLUDED.unlocks_at
  RETURNING verse_id`;

const UPSERT_VERSE_SQL = `
  WITH changed AS (
    INSERT INTO verse_metrics (
      verse_id, chain_id, stage, created_at,
      genesis_raised, leverage_interest, credit_interest, leverage_debt, preorder_raised, local_holders, local_supply,
      progress_sort, ends_at, unlocks_at, updated_at)
    VALUES (
      $1::numeric, $2, $3, to_timestamp($4::double precision),
      $5::numeric, $6::numeric, $14::numeric, $13::numeric, $7::numeric, $8, $9::numeric,
      $10::numeric, to_timestamp($11::double precision), to_timestamp($12::double precision), now())
    ON CONFLICT (verse_id, chain_id) DO UPDATE SET
      stage = EXCLUDED.stage,
      genesis_raised = EXCLUDED.genesis_raised,
      leverage_interest = EXCLUDED.leverage_interest,
      credit_interest = EXCLUDED.credit_interest,
      leverage_debt = EXCLUDED.leverage_debt,
      preorder_raised = EXCLUDED.preorder_raised,
      local_holders = EXCLUDED.local_holders,
      local_supply = COALESCE(EXCLUDED.local_supply, verse_metrics.local_supply),
      progress_sort = COALESCE(EXCLUDED.progress_sort, verse_metrics.progress_sort),
      ends_at = EXCLUDED.ends_at,
      unlocks_at = EXCLUDED.unlocks_at,
      updated_at = now()
    ${VERSE_UPSERT_GUARD_SQL}
  ),
  queued AS (
    INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
    SELECT $2::int, changed.verse_id, 'price', 0, now()
    FROM changed
    ORDER BY changed.verse_id ASC
    ${dirtyPriceUpsertClauseSql(15)}
  )
  SELECT verse_id::text AS verse_id FROM changed`;

const UPSERT_VERSES_BATCH_SQL = `
  WITH changed AS (
    INSERT INTO verse_metrics (
      verse_id, chain_id, stage, created_at,
      genesis_raised, leverage_interest, credit_interest, leverage_debt, preorder_raised, local_holders, local_supply,
      progress_sort, ends_at, unlocks_at, updated_at)
    SELECT
      v.verse_id, $2::int, v.stage, to_timestamp(v.created_at),
      v.genesis_raised, v.leverage_interest, v.credit_interest, v.leverage_debt, v.preorder_raised,
      v.local_holders, v.local_supply, v.progress_sort,
      to_timestamp(v.ends_at), to_timestamp(v.unlocks_at), now()
    FROM unnest(
      $1::numeric[], $3::text[], $4::double precision[],
      $5::numeric[], $6::numeric[], $7::numeric[], $8::numeric[], $9::numeric[],
      $10::int[], $11::numeric[], $12::numeric[],
      $13::double precision[], $14::double precision[]
    ) AS v(
      verse_id, stage, created_at,
      genesis_raised, leverage_interest, credit_interest, leverage_debt, preorder_raised,
      local_holders, local_supply, progress_sort, ends_at, unlocks_at
    )
    ORDER BY v.verse_id ASC
    ON CONFLICT (verse_id, chain_id) DO UPDATE SET
      stage = EXCLUDED.stage,
      genesis_raised = EXCLUDED.genesis_raised,
      leverage_interest = EXCLUDED.leverage_interest,
      credit_interest = EXCLUDED.credit_interest,
      leverage_debt = EXCLUDED.leverage_debt,
      preorder_raised = EXCLUDED.preorder_raised,
      local_holders = EXCLUDED.local_holders,
      local_supply = COALESCE(EXCLUDED.local_supply, verse_metrics.local_supply),
      progress_sort = COALESCE(EXCLUDED.progress_sort, verse_metrics.progress_sort),
      ends_at = EXCLUDED.ends_at,
      unlocks_at = EXCLUDED.unlocks_at,
      updated_at = now()
    ${VERSE_UPSERT_GUARD_SQL}
  ),
  queued AS (
    INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
    SELECT $2::int, changed.verse_id, 'price', 0, now()
    FROM changed
    ORDER BY changed.verse_id ASC
    ${dirtyPriceUpsertClauseSql(15)}
  )
  SELECT verse_id::text AS verse_id FROM changed`;

// Verse-level identity + aggregate size + omni aggregates in one atomic upsert
// per verse. The landed set is unioned with the stored value so a concurrent
// chain round cannot drop a chain that just landed. omni_supply keeps the
// stored sum via COALESCE when no landed chain's supply is readable. The WHERE
// guard compares against the effective post-CASE/union/COALESCE values so an
// unchanged replay skips the write. The queued CTE shares the statement
// snapshot with `prior` so dirty(price) is atomically enqueued only on insert
// or when raise_asset / landed_chain_ids changes (the sole verse_totals
// columns the price lane reads); omni_as_of-only refreshes skip dirty(price).
const TOTALS_UPSERT_GUARD_SQL = `
  WHERE verse_totals.raise_asset IS DISTINCT FROM (
      CASE
        WHEN verse_totals.raise_asset IS NULL
          OR verse_totals.raise_asset ~ '^0x[0-9a-fA-F]{40}$'
        THEN EXCLUDED.raise_asset
        ELSE verse_totals.raise_asset
      END
    )
     OR verse_totals.landed_chain_ids IS DISTINCT FROM ARRAY(
      SELECT DISTINCT u FROM unnest(verse_totals.landed_chain_ids || EXCLUDED.landed_chain_ids) AS u
      ORDER BY u
    )
     OR verse_totals.size_uasset IS DISTINCT FROM EXCLUDED.size_uasset
     OR verse_totals.omni_raised IS DISTINCT FROM EXCLUDED.omni_raised
     OR verse_totals.omni_holders IS DISTINCT FROM EXCLUDED.omni_holders
     OR verse_totals.omni_supply IS DISTINCT FROM COALESCE(EXCLUDED.omni_supply, verse_totals.omni_supply)
     OR verse_totals.omni_complete IS DISTINCT FROM EXCLUDED.omni_complete
     OR verse_totals.omni_as_of IS DISTINCT FROM EXCLUDED.omni_as_of
  RETURNING verse_id, raise_asset, landed_chain_ids`;

const UPSERT_TOTALS_WITH_OMNI_SQL = `
  WITH prior AS (
    SELECT verse_id, raise_asset, landed_chain_ids
    FROM verse_totals
    WHERE verse_id = $1::numeric
  ),
  changed AS (
    INSERT INTO verse_totals (
      verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset,
      omni_raised, omni_holders, omni_supply, omni_complete, omni_as_of, updated_at)
    VALUES (
      $1::numeric, $2, $3, $4::int[], $5::numeric,
      $5::numeric, $6, $7::numeric, $8, to_timestamp($9::double precision), now())
    ON CONFLICT (verse_id) DO UPDATE SET
      raise_asset = CASE
        WHEN verse_totals.raise_asset IS NULL
          OR verse_totals.raise_asset ~ '^0x[0-9a-fA-F]{40}$'
        THEN EXCLUDED.raise_asset
        ELSE verse_totals.raise_asset
      END,
      landed_chain_ids = ARRAY(
        SELECT DISTINCT u FROM unnest(verse_totals.landed_chain_ids || EXCLUDED.landed_chain_ids) AS u
        ORDER BY u
      ),
      size_uasset = EXCLUDED.size_uasset,
      omni_raised = EXCLUDED.omni_raised,
      omni_holders = EXCLUDED.omni_holders,
      omni_supply = COALESCE(EXCLUDED.omni_supply, verse_totals.omni_supply),
      omni_complete = EXCLUDED.omni_complete,
      omni_as_of = EXCLUDED.omni_as_of,
      updated_at = now()
    ${TOTALS_UPSERT_GUARD_SQL}
  ),
  queued AS (
    INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
    SELECT $10::int, changed.verse_id, 'price', 0, now()
    FROM changed
    LEFT JOIN prior ON prior.verse_id = changed.verse_id
    WHERE prior.verse_id IS NULL
       OR changed.raise_asset IS DISTINCT FROM prior.raise_asset
       OR changed.landed_chain_ids IS DISTINCT FROM prior.landed_chain_ids
    ORDER BY changed.verse_id ASC
    ${dirtyPriceUpsertClauseSql(11)}
  )
  SELECT verse_id::text AS verse_id FROM changed`;

const UPSERT_TOTALS_BATCH_SQL = `
  WITH prior AS (
    SELECT verse_id, raise_asset, landed_chain_ids
    FROM verse_totals
    WHERE verse_id = ANY($1::numeric[])
  ),
  changed AS (
    INSERT INTO verse_totals (
      verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset,
      omni_raised, omni_holders, omni_supply, omni_complete, omni_as_of, updated_at)
    SELECT
      v.verse_id, v.raise_asset, v.flash_genesis, v.landed_chains::int[], v.size_uasset,
      v.size_uasset, v.omni_holders, v.omni_supply, v.omni_complete, to_timestamp(v.omni_as_of), now()
    FROM unnest(
      $1::numeric[], $2::text[], $3::boolean[], $4::text[], $5::numeric[],
      $6::int[], $7::numeric[], $8::boolean[], $9::double precision[]
    ) AS v(
      verse_id, raise_asset, flash_genesis, landed_chains, size_uasset,
      omni_holders, omni_supply, omni_complete, omni_as_of
    )
    ORDER BY v.verse_id ASC
    ON CONFLICT (verse_id) DO UPDATE SET
      raise_asset = CASE
        WHEN verse_totals.raise_asset IS NULL
          OR verse_totals.raise_asset ~ '^0x[0-9a-fA-F]{40}$'
        THEN EXCLUDED.raise_asset
        ELSE verse_totals.raise_asset
      END,
      landed_chain_ids = ARRAY(
        SELECT DISTINCT u FROM unnest(verse_totals.landed_chain_ids || EXCLUDED.landed_chain_ids) AS u
        ORDER BY u
      ),
      size_uasset = EXCLUDED.size_uasset,
      omni_raised = EXCLUDED.omni_raised,
      omni_holders = EXCLUDED.omni_holders,
      omni_supply = COALESCE(EXCLUDED.omni_supply, verse_totals.omni_supply),
      omni_complete = EXCLUDED.omni_complete,
      omni_as_of = EXCLUDED.omni_as_of,
      updated_at = now()
    ${TOTALS_UPSERT_GUARD_SQL}
  ),
  queued AS (
    INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
    SELECT $10::int, changed.verse_id, 'price', 0, now()
    FROM changed
    LEFT JOIN prior ON prior.verse_id = changed.verse_id
    WHERE prior.verse_id IS NULL
       OR changed.raise_asset IS DISTINCT FROM prior.raise_asset
       OR changed.landed_chain_ids IS DISTINCT FROM prior.landed_chain_ids
    ORDER BY changed.verse_id ASC
    ${dirtyPriceUpsertClauseSql(11)}
  )
  SELECT verse_id::text AS verse_id FROM changed`;

type PreparedVerseWrite = {
  verseId: bigint;
  verseIdStr: string;
  stage: VerseRow['stage'];
  createdAt: string;
  genesisRaised: string;
  leverageInterest: string;
  creditInterest: string;
  leveragedDebt: string;
  preorderRaised: string;
  localHolders: number;
  localSupply: string | null;
  progressSort: string | null;
  endsAt: string;
  unlocksAt: string;
  raiseAsset: string;
  flashGenesis: boolean;
  landedChains: number[];
  verseSize: string;
  omniHolders: number;
  omniSupply: string | null;
  omniComplete: boolean;
  omniAsOf: string | null;
  needsTreasuryDirty: boolean;
};

function prepareVerseWrite(
  ctx: RoundContext,
  chainId: number,
  verse: VerseRow,
  prior: ExistingVerseRow | undefined,
  siblingRows: readonly SiblingLegRow[] | undefined,
  supplies: ReadonlyMap<string, bigint>,
): PreparedVerseWrite {
  const legs: FundraisingLegs = {
    normal: verse.genesisRaised,
    leverage: verse.leverageInterest,
    leverageDebt: verse.leveragedDebt,
    preorder: verse.preorderRaised,
  };
  const size = sizeOf(legs);
  // `raise_asset` is the symbol domain; the Graph hands us an
  // address. An unmapped uAsset is a config gap: keep the run alive but make it
  // visible instead of silently writing a value no filter can match.
  const resolved = ctx.raiseAssetOf(chainId, verse.uAsset);
  if (resolved === null) {
    ctx.log.warn(
      { chainId, uAsset: verse.uAsset },
      'uAsset is not in the treasury whitelist; storing the address as raise_asset',
    );
  }
  const raiseAsset = resolved ?? verse.uAsset.toLowerCase();
  const threshold = ctx.thresholds.get(chainId)?.get(raiseAsset);
  const progress = progressOf(
    legs,
    threshold === undefined ? null : threshold,
    verse.creditInterest,
  );

  // The verse's landed set is derived from verified row presence only — this
  // chain's row (written below) plus every stored sibling row — never from
  // `verse.omnichainIds`, which is the registration REQUEST set: a delivery
  // that failed and is retried past endTime reverts RegistrationExpired
  // forever, so a requested chain may never land, and seeding it here would
  // null the verse's omni sums and market cap permanently. Sibling stored
  // sets stay in the union so a chain whose row landed between this row's
  // insert and its totals write is not dropped. Consequence: a brand-new
  // verse publishes its landed-subset sums as complete on the first round; a
  // sibling that lands later is unioned in and the omni values are
  // overwritten next round — the live lane's landed-set semantics. The NULL
  // and keep-last arms below only guard stored supersets and missing holder
  // counts. Chain ids are uint32 (Number is exact).
  const landed = new Set<number>([chainId]);
  const siblingByChain = new Map(siblingRows?.map((row) => [row.chain_id, row]) ?? []);
  for (const sibling of siblingRows ?? []) {
    landed.add(sibling.chain_id);
    for (const chain of sibling.landed_chain_ids) landed.add(chain);
  }
  const landedChains = [...landed].sort((a, b) => a - b);

  // `complete` = every landed chain was readable (row + holder count). It
  // does not gate the published value — the omni aggregates below always sum
  // the readable chains — it only tells the reconcile omni queue to keep
  // retrying until every chain is readable.
  const missing = landedChains.filter((chain) => {
    if (chain === chainId) return false; // this row is being written with verse.participantCount
    const sibling = siblingByChain.get(chain);
    return sibling === undefined || sibling.local_holders === null;
  });
  const complete = missing.length === 0;

  // Verse-level size = every landed chain's genesis+leverage; the site ranks
  // across chains, so totals holds the sum.
  let verseSize = size;
  for (const chain of landedChains) {
    if (chain === chainId) continue;
    const sibling = siblingByChain.get(chain);
    if (sibling !== undefined) {
      verseSize += BigInt(sibling.genesis_raised) + BigInt(sibling.leverage_interest);
    }
  }

  // omni_supply is the same readable-chain sum as omni_raised/omni_holders
  // below: every landed chain with a stored supply contributes it (0 on a
  // chain that has not locked yet — the memecoin exists from registration,
  // so the read is not stage-bound), a chain without one contributes nothing.
  // With no readable supply at all there is nothing to publish and
  // OMNI_WRITE_SQL's COALESCE keeps the stored sum.
  const supply = supplies.get(verse.verseId.toString());
  const ownSupply = supply ?? (prior?.local_supply != null ? BigInt(prior.local_supply) : null);
  let supplySum: bigint | null = ownSupply;
  for (const chain of landedChains) {
    if (chain === chainId) continue;
    const sibling = siblingByChain.get(chain);
    if (sibling === undefined || sibling.local_supply === null) continue;
    supplySum = (supplySum ?? 0n) + BigInt(sibling.local_supply);
  }

  // omni_raised / omni_holders are always the sum over the readable chains — a
  // landed chain without a row or a holder count contributes nothing; they
  // never null the verse's totals and no stale value is kept. omni_supply keeps
  // the stored sum only when no landed chain's supply is readable.
  let omniHolders = verse.participantCount;
  const contributed: number[] = [chainId];
  for (const chain of landedChains) {
    if (chain === chainId) continue;
    const sibling = siblingByChain.get(chain);
    if (sibling === undefined) continue;
    // A stored sibling row contributes to size_uasset (and possibly supply)
    // even when its holder count is NULL, so it participates in the as-of
    // watermark too.
    contributed.push(chain);
    if (sibling.local_holders === null) continue;
    omniHolders += sibling.local_holders;
  }
  // omni_as_of = min watermark across the landed chains with a stored row
  // whose value entered the published numbers; a contributed chain with no
  // watermark yet makes the as-of unknown rather than silently newer.
  let asOf: bigint | null = null;
  for (const chain of contributed) {
    const ts = ctx.syncTs.get(chain);
    if (ts === undefined) {
      asOf = null;
      break;
    }
    if (asOf === null || ts < asOf) asOf = ts;
  }

  const verseIdStr = verse.verseId.toString();
  const justSealed =
    prior !== undefined &&
    prior.stage !== verse.stage &&
    (verse.stage === 'locked' || verse.stage === 'unlocked');

  return {
    verseId: verse.verseId,
    verseIdStr,
    stage: verse.stage,
    createdAt: verse.registeredAtTimestamp.toString(),
    genesisRaised: verse.genesisRaised.toString(),
    leverageInterest: verse.leverageInterest.toString(),
    creditInterest: verse.creditInterest.toString(),
    leveragedDebt: verse.leveragedDebt.toString(),
    preorderRaised: verse.preorderRaised.toString(),
    localHolders: verse.participantCount,
    localSupply: supply === undefined ? null : supply.toString(),
    progressSort: progress,
    endsAt: verse.endTime.toString(),
    unlocksAt: verse.unlockTime.toString(),
    raiseAsset,
    flashGenesis: verse.flashGenesis,
    landedChains,
    verseSize: verseSize.toString(),
    omniHolders,
    omniSupply: supplySum === null ? null : supplySum.toString(),
    omniComplete: complete,
    omniAsOf: asOf === null ? null : asOf.toString(),
    needsTreasuryDirty: prior === undefined || justSealed,
  };
}

async function writePreparedSingle(
  ctx: RoundContext,
  chainId: number,
  item: PreparedVerseWrite,
): Promise<void> {
  const verseWrite = await query<{ verse_id: string }>(ctx.deps.pool, UPSERT_VERSE_SQL, [
    item.verseIdStr,
    chainId,
    item.stage,
    item.createdAt,
    item.genesisRaised,
    item.leverageInterest,
    item.preorderRaised,
    item.localHolders,
    item.localSupply,
    item.progressSort,
    item.endsAt,
    item.unlocksAt,
    item.leveragedDebt,
    item.creditInterest,
    DIRTY_MAX_ATTEMPTS,
  ]);
  await ctx.pacer.pace(verseWrite.rowCount ?? 0, ctx.deps.signal);

  const totalsWrite = await query<{ verse_id: string }>(
    ctx.deps.pool,
    UPSERT_TOTALS_WITH_OMNI_SQL,
    [
      item.verseIdStr,
      item.raiseAsset,
      item.flashGenesis,
      item.landedChains,
      item.verseSize,
      item.omniHolders,
      item.omniSupply,
      item.omniComplete,
      item.omniAsOf,
      chainId,
      DIRTY_MAX_ATTEMPTS,
    ],
  );
  await ctx.pacer.pace(totalsWrite.rowCount ?? 0, ctx.deps.signal);

  if (item.needsTreasuryDirty) {
    await requeueDirty(ctx.deps.dirty, chainId, item.verseId, 'treasury');
  }
}

async function writePreparedGroup(
  ctx: RoundContext,
  chainId: number,
  group: readonly PreparedVerseWrite[],
): Promise<void> {
  if (group.length === 1) {
    await writePreparedSingle(ctx, chainId, group[0]!);
    return;
  }
  const verseWrite = await query<{ verse_id: string }>(ctx.deps.pool, UPSERT_VERSES_BATCH_SQL, [
    group.map((item) => item.verseIdStr),
    chainId,
    group.map((item) => item.stage),
    group.map((item) => item.createdAt),
    group.map((item) => item.genesisRaised),
    group.map((item) => item.leverageInterest),
    group.map((item) => item.creditInterest),
    group.map((item) => item.leveragedDebt),
    group.map((item) => item.preorderRaised),
    group.map((item) => item.localHolders),
    group.map((item) => item.localSupply),
    group.map((item) => item.progressSort),
    group.map((item) => item.endsAt),
    group.map((item) => item.unlocksAt),
    DIRTY_MAX_ATTEMPTS,
  ]);
  await ctx.pacer.pace(verseWrite.rowCount ?? 0, ctx.deps.signal);

  const totalsWrite = await query<{ verse_id: string }>(ctx.deps.pool, UPSERT_TOTALS_BATCH_SQL, [
    group.map((item) => item.verseIdStr),
    group.map((item) => item.raiseAsset),
    group.map((item) => item.flashGenesis),
    group.map((item) => `{${item.landedChains.join(',')}}`),
    group.map((item) => item.verseSize),
    group.map((item) => item.omniHolders),
    group.map((item) => item.omniSupply),
    group.map((item) => item.omniComplete),
    group.map((item) => item.omniAsOf),
    chainId,
    DIRTY_MAX_ATTEMPTS,
  ]);
  await ctx.pacer.pace(totalsWrite.rowCount ?? 0, ctx.deps.signal);

  const dirtyRefs: DirtyRef[] = [];
  for (const item of group) {
    if (item.needsTreasuryDirty) {
      dirtyRefs.push({ chainId, verseId: item.verseId, lane: 'treasury' });
    }
  }
  await requeueDirtyBatch(ctx.deps.dirty, dirtyRefs);
}

export async function writeVersesBatch(
  ctx: RoundContext,
  chainId: number,
  verses: readonly VerseRow[],
  existing: ReadonlyMap<string, ExistingVerseRow>,
  siblings: ReadonlyMap<string, SiblingLegRow[]>,
  supplies: ReadonlyMap<string, bigint>,
): Promise<VerseOutcome[]> {
  const outcomes: VerseOutcome[] = [];
  const prepared: PreparedVerseWrite[] = [];

  for (const verse of verses) {
    const verseIdStr = verse.verseId.toString();
    try {
      prepared.push(
        prepareVerseWrite(
          ctx,
          chainId,
          verse,
          existing.get(verseIdStr),
          siblings.get(verseIdStr),
          supplies,
        ),
      );
    } catch (error) {
      if (ctx.deps.signal?.aborted) throw error;
      outcomes.push({ verseId: verse.verseId, error: errorMessage(error) });
    }
  }

  for (const rawGroup of chunked(prepared, STRUCTURE_WRITE_BATCH_VERSES)) {
    ctx.deps.signal?.throwIfAborted();
    const seen = new Set<string>();
    const primary: PreparedVerseWrite[] = [];
    const duplicates: PreparedVerseWrite[] = [];
    for (const item of rawGroup) {
      if (seen.has(item.verseIdStr)) {
        duplicates.push(item);
      } else {
        seen.add(item.verseIdStr);
        primary.push(item);
      }
    }

    primary.sort((a, b) => (a.verseId < b.verseId ? -1 : a.verseId > b.verseId ? 1 : 0));
    const subGroups =
      duplicates.length === 0 ? [primary] : [primary, ...duplicates.map((d) => [d])];
    for (const group of subGroups) {
      try {
        await writePreparedGroup(ctx, chainId, group);
        for (const item of group) {
          outcomes.push({ verseId: item.verseId, error: null });
        }
      } catch (error) {
        if (ctx.deps.signal?.aborted) throw error;
        if (group.length === 1 || !canRetryPerRow(error)) {
          const message = errorMessage(error);
          for (const item of group) {
            outcomes.push({ verseId: item.verseId, error: message });
          }
          continue;
        }
        ctx.log.warn(
          { chainId, verses: group.length, error: errorMessage(error) },
          'structure lane batched write failed; retrying verse by verse',
        );
        for (const item of group) {
          try {
            await writePreparedSingle(ctx, chainId, item);
            outcomes.push({ verseId: item.verseId, error: null });
          } catch (inner) {
            if (ctx.deps.signal?.aborted) throw inner;
            outcomes.push({ verseId: item.verseId, error: errorMessage(inner) });
          }
        }
      }
    }
  }

  return outcomes;
}
