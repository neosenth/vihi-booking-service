-- Re-key ratings to bookings (Lumé pivot, increment D). Ratings now attach to a
-- booking instead of a gig; gig_id becomes nullable during the transition (gig
-- ratings keep working until the gig engine is removed in increment E).
ALTER TABLE ratings ALTER COLUMN gig_id DROP NOT NULL;
ALTER TABLE ratings ADD COLUMN IF NOT EXISTS booking_id UUID REFERENCES bookings(id) ON DELETE CASCADE;

CREATE INDEX IF NOT EXISTS idx_ratings_booking_id ON ratings (booking_id);
-- One rating per rater per booking (partial: gig ratings keep their own uniqueness).
CREATE UNIQUE INDEX IF NOT EXISTS uq_ratings_booking_rater
    ON ratings (booking_id, rater_id)
    WHERE booking_id IS NOT NULL AND deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_ratings_booking_created
    ON ratings (booking_id, created_at DESC, id DESC)
    WHERE booking_id IS NOT NULL AND deleted_at IS NULL;
