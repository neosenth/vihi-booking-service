DROP INDEX IF EXISTS idx_bookings_hold_sweep;
ALTER TABLE bookings DROP COLUMN IF EXISTS hold_expires_at;
