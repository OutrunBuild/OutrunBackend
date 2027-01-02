-- Up migration
-- Track which bound addresses a queued notification message covers so unbinding
-- an address can immediately scrub pending deliveries (grouped per chat).

ALTER TABLE tg_notify_deliveries
  ADD COLUMN addresses text[];

-- Down migration
ALTER TABLE tg_notify_deliveries
  DROP COLUMN IF EXISTS addresses;
