-- Earnings bucketing needs the moment a booking was actually completed, not
-- updated_at (which any later write moves). Backfill served bookings with
-- updated_at as the best available approximation.
ALTER TABLE bookings ADD COLUMN IF NOT EXISTS completed_at TIMESTAMPTZ;

UPDATE bookings
SET completed_at = updated_at
WHERE completed_at IS NULL AND status IN ('completed', 'released');

-- Serves the provider earnings aggregate + transactions list.
CREATE INDEX IF NOT EXISTS idx_bookings_provider_completed
    ON bookings (provider_id, completed_at DESC)
    WHERE status IN ('completed', 'released');
