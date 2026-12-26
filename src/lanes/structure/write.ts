import { queryWithRetry as query } from '../../db.ts';
import { requeueDirty } from '../../ingest/dirty.ts';
import type { VerseRow } from '../../ingest/graph.ts';
import { progressOf, sizeOf, type FundraisingLegs } from '../../metrics/derive.ts';

import type { ExistingVerseRow, RoundContext, SiblingLegRow } from './types.ts';

// Local-row upsert. Insert arm carries the identity columns (first sight);
// update arm refreshes only what this lane owns — stage tracks the lifecycle,
// the other identity columns keep their first-seen values. progress and
// local_supply coalesce so a missing read never clobbers the last good value,
// which also makes replaying a row a no-op (idempotent restart mid tie group).
// Verse-level identity (raise_asset/flash_genesis/landed_chain_ids) and the
// verse-level size live in verse_totals and are written by UPSERT_TOTALS_SQL.
// leverage_debt is the borrowed principal behind the leveraged leg (only the genesis
// market cap reads it); every write carries it, so a NULL value is unknown and is
// healed when its queued re-read lands.
const UPSERT_VERSE_SQL = `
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
    updated_at = now()`;

// Verse-level identity + aggregate size: one row per verse. The landed set is
// unioned with the stored value so a concurrent chain round cannot drop a
// chain that just landed. size_uasset is the sum of every landed chain's
// genesis+leverage.
const UPSERT_TOTALS_SQL = `
  INSERT INTO verse_totals (
    verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset, updated_at)
  VALUES ($1::numeric, $2, $3, $4::int[], $5::numeric, now())
  ON CONFLICT (verse_id) DO UPDATE SET
    -- First-seen symbol wins; an address-shaped value (or NULL) is healed.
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
    updated_at = now()`;

// Verse-level omni write: omni_raised / omni_holders are the readable-chain
// aggregates, always published — never null, never a kept stale value.
// `complete` is the informational "every landed chain was readable" bit that
// drives the reconcile omni queue. omni_supply follows the readable-chain rule,
// but when no landed chain's supply is readable there is no sum to publish and
// the COALESCE keeps the stored one. Inserts from the existing totals row (created by UPSERT_TOTALS_SQL above), so it never
// fabricates identity values.
const OMNI_WRITE_SQL = `
  INSERT INTO verse_totals (
    verse_id, raise_asset, omni_raised, omni_holders, omni_supply, omni_complete, omni_as_of, updated_at)
  SELECT t.verse_id, t.raise_asset, $2::numeric, $3, $5::numeric, $6,
         to_timestamp($4::double precision), now()
  FROM verse_totals t WHERE t.verse_id = $1::numeric
  ON CONFLICT (verse_id) DO UPDATE SET
    omni_raised = EXCLUDED.omni_raised,
    omni_holders = EXCLUDED.omni_holders,
    omni_supply = COALESCE(EXCLUDED.omni_supply, verse_totals.omni_supply),
    omni_complete = EXCLUDED.omni_complete,
    omni_as_of = EXCLUDED.omni_as_of,
    updated_at = now()`;

export async function writeVerse(
  ctx: RoundContext,
  chainId: number,
  verse: VerseRow,
  prior: ExistingVerseRow | undefined,
  siblingRows: readonly SiblingLegRow[] | undefined,
  supplies: ReadonlyMap<string, bigint>,
): Promise<void> {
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
    if (sibling === undefined || sibling.local_holders === null) continue;
    contributed.push(chain);
    omniHolders += sibling.local_holders;
  }
  // omni_as_of = min watermark across the chains that actually contributed;
  // a contributed chain with no watermark yet makes the as-of unknown rather
  // than silently newer.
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
  // Each payload statement bills the shared pacer its own affected-row count
  // (row versions: one verse_metrics row plus two verse_totals upserts per verse).
  // The dirty / watermark bookkeeping around them is not billed, as in the other lanes.
  const verseWrite = await query(ctx.deps.pool, UPSERT_VERSE_SQL, [
    verseIdStr,
    chainId,
    verse.stage,
    verse.registeredAtTimestamp.toString(),
    verse.genesisRaised.toString(),
    verse.leverageInterest.toString(),
    verse.preorderRaised.toString(),
    verse.participantCount,
    supply === undefined ? null : supply.toString(),
    progress,
    verse.endTime.toString(),
    verse.unlockTime.toString(),
    verse.leveragedDebt.toString(),
    verse.creditInterest.toString(),
  ]);
  await ctx.pacer.pace(verseWrite.rowCount ?? 0, ctx.deps.signal);
  // Identity + verse-level size: one row per verse, independent of chain count.
  const totalsWrite = await query(ctx.deps.pool, UPSERT_TOTALS_SQL, [
    verseIdStr,
    raiseAsset,
    verse.flashGenesis,
    landedChains,
    verseSize.toString(),
  ]);
  await ctx.pacer.pace(totalsWrite.rowCount ?? 0, ctx.deps.signal);

  const omniWrite = await query(ctx.deps.pool, OMNI_WRITE_SQL, [
    verseIdStr,
    verseSize.toString(),
    omniHolders,
    asOf === null ? null : asOf.toString(),
    supplySum === null ? null : supplySum.toString(),
    complete,
  ]);
  await ctx.pacer.pace(omniWrite.rowCount ?? 0, ctx.deps.signal);

  await requeueDirty(ctx.deps.dirty, chainId, verse.verseId, 'price');
  // Treasury balances are event-driven: read them on first
  // sight AND when the verse enters its settled stages, because a verse is
  // first inserted while still in genesis (no governor exists yet, so that read
  // writes the empty/NULL placeholder) and the governor only appears at
  // settlement. ChangeStage updates lastActivityAt, so this row is rescanned
  // exactly when the transition is indexed. Waiting for reconcile would leave
  // a settled verse out of the treasury sort for up to a full coverage cycle.
  const justSealed =
    prior !== undefined &&
    prior.stage !== verse.stage &&
    (verse.stage === 'locked' || verse.stage === 'unlocked');
  if (prior === undefined || justSealed) {
    await requeueDirty(ctx.deps.dirty, chainId, verse.verseId, 'treasury');
  }
}
