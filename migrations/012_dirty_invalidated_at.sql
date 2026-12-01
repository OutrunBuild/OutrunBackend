-- Up migration
-- Invalidation version for a retry row, independent of attempts/backoff. A
-- consumer that settles a snapshot (a balance read, a page load) may only clear
-- a row whose invalidation predates the state it read: an event enqueued while
-- that read was in flight keeps a newer stamp and survives the clear. Without
-- it, `clearDirty` was a key-only DELETE, so a governance event whose enqueue
-- landed between the balance read and the clear was swallowed — the feed cursor
-- is already past it and nothing re-reads a present treasury snapshot.
ALTER TABLE dirty ADD COLUMN invalidated_at timestamptz NOT NULL DEFAULT now();

-- Down migration
ALTER TABLE dirty DROP COLUMN invalidated_at;
