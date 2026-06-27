-- Slot holds: a pending_payment booking reserves its slot while the client
-- pays. hold_expires_at bounds that reservation so an abandoned checkout frees
-- the slot (NULL once confirmed, or for legacy rows). The partial index drives
-- the background sweeper that hard-deletes expired holds.
ALTER TABLE bookings
  ADD COLUMN IF NOT EXISTS hold_expires_at TIMESTAMPTZ NULL;

CREATE INDEX IF NOT EXISTS idx_bookings_hold_sweep
  ON bookings (hold_expires_at)
  WHERE status = 'pending_payment';
