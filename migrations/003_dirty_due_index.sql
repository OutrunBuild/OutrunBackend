-- Up migration
-- takeDirty filters and orders on (lane, next_attempt_at) while the primary key
-- is (chain_id, verse_id, lane), so the due-row scan could not use the PK. The
-- partial predicate matches the take query exactly (attempts < DIRTY_MAX_ATTEMPTS
-- = 5 in src/ingest/dirty.ts) and keeps exhausted rows out of the index.
CREATE INDEX dirty_due ON dirty (lane, next_attempt_at) WHERE attempts < 5;

-- Down migration
DROP INDEX dirty_due;
