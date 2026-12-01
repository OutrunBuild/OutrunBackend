-- Up migration
-- Backfill's own resumable cursor, deliberately separate from the structure
-- lane's live bookmark (last_activity_ts). Spec §16's deployment order is
-- worker first, then backfill, so by the time the historical load starts the
-- live bookmark is already at the index head; reusing it would make backfill
-- scan only the last ten minutes and still declare itself done, leaving every
-- historical verse without treasury balances. NULL means "never run" → start at 0.
-- Shape: {"lastActivityTs":"<decimal>","verseId":"<decimal>","finished":<bool>}
-- (strings only; the resume rule re-reads the cursor second's rows, so no verse
-- id is needed to address a page — it is kept for operators). `finished` is the
-- walk-completion fact the auto-mode gate derives from: true only after the
-- walk's iterator returned done, absent/false for a partial or interrupted run.
ALTER TABLE sync_state ADD COLUMN backfill_cursor jsonb;

-- Down migration
ALTER TABLE sync_state DROP COLUMN backfill_cursor;
