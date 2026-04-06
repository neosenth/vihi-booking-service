-- Breaking review rebuild.
-- Existing review rows are intentionally cleared before the new schema is applied.

DELETE FROM ratings;

ALTER TABLE ratings
    DROP CONSTRAINT IF EXISTS uq_gig_rater;

ALTER TABLE ratings
    DROP COLUMN IF EXISTS photo_urls,
    DROP COLUMN IF EXISTS video_urls,
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS deleted_by UUID,
    ADD COLUMN IF NOT EXISTS helpful_count INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS not_helpful_count INT NOT NULL DEFAULT 0;

DROP INDEX IF EXISTS idx_ratings_rated_user_created_at;

CREATE UNIQUE INDEX IF NOT EXISTS uq_ratings_gig_rater_active
    ON ratings (gig_id, rater_id)
    WHERE deleted_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_ratings_gig_id_active
    ON ratings (gig_id, created_at DESC, id DESC)
    WHERE deleted_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_ratings_rated_user_active
    ON ratings (rated_user_id, created_at DESC, id DESC)
    WHERE deleted_at IS NULL;

CREATE TABLE IF NOT EXISTS review_media_uploads (
    confirmed_upload_id UUID PRIMARY KEY,
    owner_user_id UUID NOT NULL,
    media_kind VARCHAR(16) NOT NULL,
    source_url TEXT NOT NULL,
    thumbnail_url TEXT NOT NULL,
    mime_type TEXT NOT NULL,
    width INT NOT NULL DEFAULT 0,
    height INT NOT NULL DEFAULT 0,
    duration_ms BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    consumed_at TIMESTAMPTZ,
    consumed_by_rating_id UUID REFERENCES ratings(id) ON DELETE SET NULL,
    CONSTRAINT review_media_uploads_media_kind_chk CHECK (media_kind IN ('image', 'video'))
);

CREATE INDEX IF NOT EXISTS idx_review_media_uploads_owner
    ON review_media_uploads (owner_user_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_review_media_uploads_consumed
    ON review_media_uploads (consumed_by_rating_id);

CREATE TABLE IF NOT EXISTS review_media (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    rating_id UUID NOT NULL REFERENCES ratings(id) ON DELETE CASCADE,
    kind VARCHAR(16) NOT NULL,
    source_url TEXT NOT NULL,
    thumbnail_url TEXT NOT NULL,
    mime_type TEXT NOT NULL,
    width INT NOT NULL DEFAULT 0,
    height INT NOT NULL DEFAULT 0,
    duration_ms BIGINT NOT NULL DEFAULT 0,
    sort_order INT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT review_media_kind_chk CHECK (kind IN ('image', 'video'))
);

CREATE INDEX IF NOT EXISTS idx_review_media_rating_id
    ON review_media (rating_id, sort_order ASC, created_at ASC, id ASC);

CREATE TABLE IF NOT EXISTS rating_feedback_votes (
    rating_id UUID NOT NULL REFERENCES ratings(id) ON DELETE CASCADE,
    voter_id UUID NOT NULL,
    vote VARCHAR(16) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (rating_id, voter_id),
    CONSTRAINT rating_feedback_votes_vote_chk CHECK (vote IN ('helpful', 'not_helpful'))
);

CREATE INDEX IF NOT EXISTS idx_rating_feedback_votes_voter
    ON rating_feedback_votes (voter_id, updated_at DESC);
