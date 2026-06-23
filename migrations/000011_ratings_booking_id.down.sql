DROP INDEX IF EXISTS idx_ratings_booking_created;
DROP INDEX IF EXISTS uq_ratings_booking_rater;
DROP INDEX IF EXISTS idx_ratings_booking_id;
-- Dev only: booking ratings have a NULL gig_id, so clear them before restoring
-- the NOT NULL constraint.
DELETE FROM ratings WHERE booking_id IS NOT NULL;
ALTER TABLE ratings DROP COLUMN IF EXISTS booking_id;
ALTER TABLE ratings ALTER COLUMN gig_id SET NOT NULL;
