-- Up migration
-- landed_chain_ids was seeded from the subgraph's `omnichainIds` — the
-- registration REQUEST set, not landing evidence. A requested chain whose
-- LayerZero delivery failed never gains a verse_metrics row (a retry past
-- endTime reverts RegistrationExpired forever), yet the request id entered
-- this array through the lanes' monotone union and stayed there, permanently
-- nulling omni_raised/omni_holders and market_cap_uasset for the whole verse
-- (both ranking paths filter IS NOT NULL).
-- Re-derive every row from verse_metrics row presence — the only verified
-- landing evidence. Deployment order matters: ship the lane change that
-- stopped seeding request ids first, then run this; the old code would
-- re-poison a rebuilt array on its next round. Also pause the structure and
-- backfill lanes while it runs (a seconds-wide window): a write racing the
-- single-statement snapshot can clobber a freshly written set or re-import a
-- poisoned one, and a verse that goes dormant right after never self-heals —
-- the reconcile landed-divergence probe is the detector for both shapes.
-- Heal-window caveat: the post-migration omni republish drains through
-- dirty(structure), whose rows die after DIRTY_MAX_ATTEMPTS (5) failures and
-- are never auto-revived. A subgraph outage of ~25+ minutes during this
-- window can strand the batch: after such an outage, clear dead rows
-- (attempts >= 5) and let the next reconcile omni scan re-queue them.
-- Verses healed here (omni never complete while every landed-chain sibling
-- row exists) are picked back up by reconcile's OMNI_PENDING channel via
-- dirty(structure), which re-runs the verse write and re-enqueues price.
UPDATE verse_totals t
SET landed_chain_ids = COALESCE(
      (SELECT ARRAY(SELECT m.chain_id FROM verse_metrics m
                    WHERE m.verse_id = t.verse_id ORDER BY m.chain_id)),
      '{}'::int[]),
    updated_at = now();

-- Down migration
-- Irreversible data repair: the removed request-only ids are not recoverable
-- from any stored source (the request list lives only in the subgraph payload
-- the lanes no longer read). Re-running the up statement re-derives the same
-- row-derived array.
