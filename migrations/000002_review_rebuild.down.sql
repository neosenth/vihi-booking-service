DROP TABLE IF EXISTS rating_feedback_votes;
DROP TABLE IF EXISTS review_media;
DROP TABLE IF EXISTS review_media_uploads;

DROP INDEX IF EXISTS idx_ratings_gig_id_active;
DROP INDEX IF EXISTS idx_ratings_rated_user_active;
DROP INDEX IF EXISTS uq_ratings_gig_rater_active;

ALTER TABLE ratings
    DROP COLUMN IF EXISTS updated_at,
    DROP COLUMN IF EXISTS deleted_at,
    DROP COLUMN IF EXISTS deleted_by,
    DROP COLUMN IF EXISTS helpful_count,
    DROP COLUMN IF EXISTS not_helpful_count,
    ADD COLUMN IF NOT EXISTS photo_urls TEXT[] DEFAULT '{}',
    ADD COLUMN IF NOT EXISTS video_urls TEXT[] DEFAULT '{}';

ALTER TABLE ratings
    ADD CONSTRAINT uq_gig_rater UNIQUE (gig_id, rater_id);

CREATE INDEX IF NOT EXISTS idx_ratings_rated_user_created_at
    ON ratings (rated_user_id, created_at DESC);
