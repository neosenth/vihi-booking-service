-- Migration: 000001_init_schema
-- Description: Create reset-ready content-first schema for vihi-job-service

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_user WHERE usename = current_user AND usesuper = true) THEN
        CREATE EXTENSION IF NOT EXISTS postgis;
        CREATE EXTENSION IF NOT EXISTS pgcrypto;
    ELSE
        IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'postgis') THEN
            RAISE NOTICE 'Extension "postgis" not found and user % does not have permissions to create it.', current_user;
        END IF;
        IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pgcrypto') THEN
            RAISE NOTICE 'Extension "pgcrypto" not found and user % does not have permissions to create it.', current_user;
        END IF;
    END IF;
END $$;

-- ============================================
-- JOBS
-- ============================================
CREATE TABLE IF NOT EXISTS jobs (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    content_id        UUID NOT NULL,
    poster_id         UUID NOT NULL,

    title             VARCHAR(255) NOT NULL,
    description       TEXT,
    tags              TEXT[] DEFAULT '{}',
    job_type          VARCHAR(20) NOT NULL DEFAULT 'on_site',
    urgency           VARCHAR(20) NOT NULL DEFAULT 'normal',

    estimated_price   BIGINT,
    accepted_price    BIGINT,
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
CREATE INDEX idx_jobs_content_id ON jobs (content_id);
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
    identity_key VARCHAR(320) NOT NULL,
    quota_date   DATE NOT NULL DEFAULT CURRENT_DATE,
    daily_limit  INT NOT NULL DEFAULT 5,
    used_count   INT NOT NULL DEFAULT 0,
    PRIMARY KEY (identity_key, quota_date),
    CONSTRAINT bid_quotas_identity_key_format_chk
        CHECK (identity_key LIKE 'p:%' OR identity_key LIKE 'e:%')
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
CREATE INDEX idx_ratings_rated_user_created_at ON ratings (rated_user_id, created_at DESC);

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
-- JOB ORDERS
-- ============================================
CREATE TABLE IF NOT EXISTS job_orders (
    id                    UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id                UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    poster_id             UUID NOT NULL,
    worker_id             UUID NOT NULL,
    hired_bid_id          UUID NOT NULL REFERENCES bids(id) ON DELETE RESTRICT,
    estimated_price       BIGINT NOT NULL,
    accepted_price        BIGINT NOT NULL,
    currency              VARCHAR(10) NOT NULL DEFAULT 'INR',
    status                VARCHAR(40) NOT NULL DEFAULT 'active',
    worker_acknowledged_at TIMESTAMPTZ,
    happy_code            VARCHAR(16),
    happy_code_issued_at  TIMESTAMPTZ,
    happy_code_last_sent_at TIMESTAMPTZ,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    closed_at             TIMESTAMPTZ
);

CREATE UNIQUE INDEX uq_job_orders_job_id ON job_orders (job_id);
CREATE INDEX idx_job_orders_poster_id ON job_orders (poster_id);
CREATE INDEX idx_job_orders_worker_id ON job_orders (worker_id);
CREATE INDEX idx_job_orders_status ON job_orders (status);

-- ============================================
-- WORKFLOW INSTANCES
-- ============================================
CREATE TABLE IF NOT EXISTS job_workflow_instances (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    bid_id UUID NOT NULL REFERENCES bids(id) ON DELETE CASCADE,
    conversation_id UUID NOT NULL,
    poster_id UUID NOT NULL,
    worker_id UUID NOT NULL,
    state VARCHAR(64) NOT NULL,
    version BIGINT NOT NULL DEFAULT 1,
    completion_summary TEXT,
    started_at TIMESTAMPTZ,
    completion_requested_at TIMESTAMPTZ,
    happy_code_issued_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    cancelled_at TIMESTAMPTZ,
    cancellation_requested_at TIMESTAMPTZ,
    cancellation_requested_by UUID,
    cancellation_reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_job_workflow_instances_job_id
    ON job_workflow_instances(job_id);
CREATE INDEX idx_job_workflow_instances_bid_id
    ON job_workflow_instances(bid_id);
CREATE INDEX idx_job_workflow_instances_conversation_id
    ON job_workflow_instances(conversation_id, updated_at DESC);
CREATE INDEX idx_job_workflow_instances_worker_id
    ON job_workflow_instances(worker_id);
CREATE INDEX idx_job_workflow_instances_poster_id
    ON job_workflow_instances(poster_id);
CREATE INDEX idx_job_workflow_instances_state
    ON job_workflow_instances(state);

-- ============================================
-- WORKFLOW EVENT LOG
-- ============================================
CREATE TABLE IF NOT EXISTS job_workflow_events (
    id UUID PRIMARY KEY,
    workflow_instance_id UUID REFERENCES job_workflow_instances(id) ON DELETE CASCADE,
    job_id UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    bid_id UUID REFERENCES bids(id) ON DELETE CASCADE,
    conversation_id UUID,
    event_type VARCHAR(80) NOT NULL,
    workflow_version BIGINT NOT NULL,
    workflow_state VARCHAR(64) NOT NULL,
    actor_id UUID NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (workflow_instance_id IS NOT NULL OR workflow_version = 0)
);

CREATE UNIQUE INDEX idx_job_workflow_events_workflow_version_type
    ON job_workflow_events(workflow_instance_id, workflow_version, event_type)
    WHERE workflow_instance_id IS NOT NULL;
CREATE INDEX idx_job_workflow_events_workflow_created
    ON job_workflow_events(workflow_instance_id, created_at DESC);
CREATE INDEX idx_job_workflow_events_job_created
    ON job_workflow_events(job_id, created_at DESC);
CREATE INDEX idx_job_workflow_events_conversation_created
    ON job_workflow_events(conversation_id, created_at DESC);

-- ============================================
-- WORKFLOW OUTBOX
-- ============================================
CREATE TABLE IF NOT EXISTS job_outbox_events (
    id UUID PRIMARY KEY,
    workflow_event_id UUID NOT NULL REFERENCES job_workflow_events(id) ON DELETE CASCADE,
    destination VARCHAR(32) NOT NULL,
    operation VARCHAR(64) NOT NULL,
    idempotency_key VARCHAR(255) NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    status VARCHAR(24) NOT NULL DEFAULT 'pending',
    attempt_count INTEGER NOT NULL DEFAULT 0,
    available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    lease_owner TEXT,
    lease_expires_at TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    dispatched_at TIMESTAMPTZ,
    UNIQUE (destination, idempotency_key)
);

CREATE INDEX idx_job_outbox_events_status_available
    ON job_outbox_events(status, available_at ASC, created_at ASC);
CREATE INDEX idx_job_outbox_events_workflow_event
    ON job_outbox_events(workflow_event_id);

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

CREATE TRIGGER update_job_orders_updated_at
    BEFORE UPDATE ON job_orders
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();
