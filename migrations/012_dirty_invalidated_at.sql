-- Up migration
-- Invalidation version for a retry row, independent of attempts/backoff. A
-- consumer that settles a snapshot (a balance read, a page load) may only clear
-- a row whose invalidation is at or before the state it read: an event enqueued
-- while that read was in flight keeps a newer stamp and survives the clear. A
-- key-only DELETE would swallow a governance event whose enqueue landed between
-- the balance read and the clear — the feed cursor is already past it and
-- nothing re-reads a present treasury snapshot.
ALTER TABLE dirty ADD COLUMN invalidated_at timestamptz NOT NULL DEFAULT now();

-- Down migration
ALTER TABLE dirty DROP COLUMN invalidated_at;
