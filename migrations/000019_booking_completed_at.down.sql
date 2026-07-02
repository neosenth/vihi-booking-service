DROP INDEX IF EXISTS idx_bookings_provider_completed;
ALTER TABLE bookings DROP COLUMN IF EXISTS completed_at;
