CREATE INDEX IF NOT EXISTS idx_ratings_rated_user_created_at
ON ratings(rated_user_id, created_at DESC);
