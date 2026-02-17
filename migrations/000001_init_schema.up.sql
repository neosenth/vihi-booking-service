-- Migration: 000001_init_schema
-- Description: Create initial tables for vihi-job-service

-- Enable PostGIS extension for location queries
CREATE EXTENSION IF NOT EXISTS postgis;

-- ============================================
-- JOBS
-- ============================================
CREATE TABLE IF NOT EXISTS jobs (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    video_id          UUID NOT NULL,
    poster_id         UUID NOT NULL,

    title             VARCHAR(255) NOT NULL,
    description       TEXT,
    tags              TEXT[] DEFAULT '{}',
    job_type          VARCHAR(20) NOT NULL DEFAULT 'on_site',
    urgency           VARCHAR(20) NOT NULL DEFAULT 'normal',

    budget_min        BIGINT,
    budget_max        BIGINT,
    currency          VARCHAR(10) NOT NULL DEFAULT 'INR',

    location          GEOMETRY(Point, 4326),
    location_lat      DOUBLE PRECISION,
    location_lng      DOUBLE PRECISION,
    location_name     VARCHAR(255),
    service_radius_km DOUBLE PRECISION DEFAULT 50.0,

    deadline          TIMESTAMPTZ,
    job_start_by      TIMESTAMPTZ,
    job_end_by        TIMESTAMPTZ,
    estimated_duration VARCHAR(100),

    status            VARCHAR(20) NOT NULL DEFAULT 'open',
    total_bid_count   INT NOT NULL DEFAULT 0,
    accepted_bid_count INT NOT NULL DEFAULT 0,
    hired_bid_id      UUID,
    hired_user_id     UUID,

    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at      TIMESTAMPTZ,
    cancelled_at      TIMESTAMPTZ
);

-- Indexes for jobs
CREATE INDEX idx_jobs_poster_id ON jobs (poster_id);
CREATE INDEX idx_jobs_video_id ON jobs (video_id);
CREATE INDEX idx_jobs_status ON jobs (status);
CREATE INDEX idx_jobs_status_created ON jobs (status, created_at DESC);
CREATE INDEX idx_jobs_location ON jobs USING GIST (location);
CREATE INDEX idx_jobs_tags ON jobs USING GIN (tags);
CREATE INDEX idx_jobs_created_at ON jobs (created_at DESC);

-- ============================================
-- BIDS
-- ============================================
CREATE TABLE IF NOT EXISTS bids (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id          UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    bidder_id       UUID NOT NULL,

    amount          BIGINT NOT NULL,
    currency        VARCHAR(10) NOT NULL DEFAULT 'INR',
    pitch           TEXT,
    start_date      TIMESTAMPTZ,
    completion_date TIMESTAMPTZ,

    status          VARCHAR(20) NOT NULL DEFAULT 'pending',
    conversation_id UUID,

    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_job_bidder UNIQUE (job_id, bidder_id)
);

-- Indexes for bids
CREATE INDEX idx_bids_job_id ON bids (job_id);
CREATE INDEX idx_bids_bidder_id ON bids (bidder_id);
CREATE INDEX idx_bids_status ON bids (status);
CREATE INDEX idx_bids_job_status ON bids (job_id, status);

-- ============================================
-- BID QUOTAS (keyed by phone number)
-- ============================================
CREATE TABLE IF NOT EXISTS bid_quotas (
    phone_number VARCHAR(20) NOT NULL,
    quota_date   DATE NOT NULL DEFAULT CURRENT_DATE,
    daily_limit  INT NOT NULL DEFAULT 5,
    used_count   INT NOT NULL DEFAULT 0,

    PRIMARY KEY (phone_number, quota_date)
);

-- ============================================
-- RATINGS
-- ============================================
CREATE TABLE IF NOT EXISTS ratings (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id        UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    rater_id      UUID NOT NULL,
    rated_user_id UUID NOT NULL,
    rater_role    VARCHAR(10) NOT NULL,

    score         INT NOT NULL CHECK (score >= 1 AND score <= 5),
    review_text   TEXT,
    photo_urls    TEXT[] DEFAULT '{}',
    video_urls    TEXT[] DEFAULT '{}',

    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_job_rater UNIQUE (job_id, rater_id)
);

-- Indexes for ratings
CREATE INDEX idx_ratings_job_id ON ratings (job_id);
CREATE INDEX idx_ratings_rated_user ON ratings (rated_user_id);

-- ============================================
-- SMART MESSAGES
-- ============================================
CREATE TABLE IF NOT EXISTS smart_messages (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id          UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    conversation_id UUID NOT NULL,
    chat_message_id UUID,
    type            VARCHAR(30) NOT NULL,
    sender_id       UUID NOT NULL,
    payload         JSONB NOT NULL DEFAULT '{}',
    status          VARCHAR(20),

    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indexes for smart_messages
CREATE INDEX idx_smart_messages_job_id ON smart_messages (job_id);
CREATE INDEX idx_smart_messages_conversation_id ON smart_messages (conversation_id);
CREATE INDEX idx_smart_messages_type ON smart_messages (type);

-- ============================================
-- CANCELLATION RECORDS
-- ============================================
CREATE TABLE IF NOT EXISTS cancellation_records (
    id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id    UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    user_id   UUID NOT NULL,
    role      VARCHAR(10) NOT NULL,
    reason    TEXT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indexes for cancellation_records
CREATE INDEX idx_cancellation_records_user_id ON cancellation_records (user_id);
CREATE INDEX idx_cancellation_records_job_id ON cancellation_records (job_id);

-- ============================================
-- TRIGGER: auto-update updated_at
-- ============================================
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ language 'plpgsql';

CREATE TRIGGER update_jobs_updated_at
    BEFORE UPDATE ON jobs
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_bids_updated_at
    BEFORE UPDATE ON bids
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_smart_messages_updated_at
    BEFORE UPDATE ON smart_messages
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();
