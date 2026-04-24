-- Migration: 000001_init_schema
-- Description: Create reset-ready content-first schema for vihi-gig-service

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_user WHERE usename = current_user AND usesuper = true) THEN
        CREATE EXTENSION IF NOT EXISTS postgis;
        CREATE EXTENSION IF NOT EXISTS pgcrypto;
    ELSE
        IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'postgis') THEN
            RAISE EXCEPTION 'Extension "postgis" is required before running gig init schema as user %.', current_user;
        END IF;
        IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pgcrypto') THEN
            RAISE EXCEPTION 'Extension "pgcrypto" is required before running gig init schema as user %.', current_user;
        END IF;
    END IF;
END $$;

-- ============================================
-- GIGS
-- ============================================
CREATE TABLE IF NOT EXISTS gigs (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    content_id        UUID NOT NULL,
    client_id         UUID NOT NULL,

    title             VARCHAR(255) NOT NULL,
    description       TEXT,
    title_locale      TEXT NOT NULL DEFAULT '',
    description_locale TEXT NOT NULL DEFAULT '',
    gig_type          VARCHAR(20) NOT NULL DEFAULT 'onsite',
    urgency           VARCHAR(20) NOT NULL DEFAULT 'regular',

    estimated_price   BIGINT,
    accepted_price    BIGINT,
    currency          VARCHAR(10) NOT NULL,

    location          GEOMETRY(Point, 4326),
    location_lat      DOUBLE PRECISION,
    location_lng      DOUBLE PRECISION,
    location_name     VARCHAR(255),
    estimated_duration VARCHAR(100),

    status            VARCHAR(20) NOT NULL DEFAULT 'open',
    total_quote_count   INT NOT NULL DEFAULT 0,
    accepted_quote_count INT NOT NULL DEFAULT 0,
    hired_quote_id      UUID,
    hired_user_id     UUID,

    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at      TIMESTAMPTZ,
    cancelled_at      TIMESTAMPTZ
);

-- Indexes for gigs
CREATE INDEX idx_gigs_client_id ON gigs (client_id);
CREATE INDEX idx_gigs_content_id ON gigs (content_id);
CREATE INDEX idx_gigs_status ON gigs (status);
CREATE INDEX idx_gigs_status_created ON gigs (status, created_at DESC);
CREATE INDEX idx_gigs_location ON gigs USING GIST (location);
CREATE INDEX idx_gigs_created_at ON gigs (created_at DESC);

-- ============================================
-- QUOTES
-- ============================================
CREATE TABLE IF NOT EXISTS quotes (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    gig_id          UUID NOT NULL REFERENCES gigs(id) ON DELETE CASCADE,
    quoter_id       UUID NOT NULL,

    amount          BIGINT NOT NULL,
    currency        VARCHAR(10) NOT NULL DEFAULT 'INR',
    pitch           TEXT,
    start_date      TIMESTAMPTZ,
    completion_date TIMESTAMPTZ,

    status          VARCHAR(20) NOT NULL DEFAULT 'pending',
    conversation_id UUID,

    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_gig_quoter UNIQUE (gig_id, quoter_id)
);

-- Indexes for quotes
CREATE INDEX idx_quotes_gig_id ON quotes (gig_id);
CREATE INDEX idx_quotes_quoter_id ON quotes (quoter_id);
CREATE INDEX idx_quotes_status ON quotes (status);
CREATE INDEX idx_quotes_gig_status ON quotes (gig_id, status);

-- ============================================
-- QUOTE QUOTAS (keyed by phone number)
-- ============================================
CREATE TABLE IF NOT EXISTS quote_quotas (
    identity_key VARCHAR(320) NOT NULL,
    quota_date   DATE NOT NULL DEFAULT CURRENT_DATE,
    daily_limit  INT NOT NULL DEFAULT 5,
    used_count   INT NOT NULL DEFAULT 0,
    PRIMARY KEY (identity_key, quota_date),
    CONSTRAINT quote_quotas_identity_key_format_chk
        CHECK (identity_key LIKE 'p:%' OR identity_key LIKE 'e:%')
);

-- ============================================
-- RATINGS
-- ============================================
CREATE TABLE IF NOT EXISTS ratings (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    gig_id        UUID NOT NULL REFERENCES gigs(id) ON DELETE CASCADE,
    rater_id      UUID NOT NULL,
    rated_user_id UUID NOT NULL,
    rater_role    VARCHAR(10) NOT NULL,

    score         INT NOT NULL CHECK (score >= 1 AND score <= 5),
    review_text   TEXT,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    deleted_at    TIMESTAMPTZ,
    deleted_by    UUID,
    helpful_count INT NOT NULL DEFAULT 0,
    not_helpful_count INT NOT NULL DEFAULT 0,

    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indexes for ratings
CREATE INDEX idx_ratings_gig_id ON ratings (gig_id);
CREATE INDEX idx_ratings_rated_user ON ratings (rated_user_id);
CREATE UNIQUE INDEX uq_ratings_gig_rater_active
    ON ratings (gig_id, rater_id)
    WHERE deleted_at IS NULL;
CREATE INDEX idx_ratings_gig_id_active
    ON ratings (gig_id, created_at DESC, id DESC)
    WHERE deleted_at IS NULL;
CREATE INDEX idx_ratings_rated_user_active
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

CREATE INDEX idx_review_media_uploads_owner
    ON review_media_uploads (owner_user_id, created_at DESC);
CREATE INDEX idx_review_media_uploads_consumed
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

CREATE INDEX idx_review_media_rating_id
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

CREATE INDEX idx_rating_feedback_votes_voter
    ON rating_feedback_votes (voter_id, updated_at DESC);

-- ============================================
-- CANCELLATION RECORDS
-- ============================================
CREATE TABLE IF NOT EXISTS cancellation_records (
    id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    gig_id    UUID NOT NULL REFERENCES gigs(id) ON DELETE CASCADE,
    user_id   UUID NOT NULL,
    role      VARCHAR(10) NOT NULL,
    reason    TEXT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indexes for cancellation_records
CREATE INDEX idx_cancellation_records_user_id ON cancellation_records (user_id);
CREATE INDEX idx_cancellation_records_gig_id ON cancellation_records (gig_id);

-- ============================================
-- GIG ORDERS
-- ============================================
CREATE TABLE IF NOT EXISTS gig_orders (
    id                    UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    gig_id                UUID NOT NULL REFERENCES gigs(id) ON DELETE CASCADE,
    client_id             UUID NOT NULL,
    pro_id             UUID NOT NULL,
    hired_quote_id          UUID NOT NULL REFERENCES quotes(id) ON DELETE RESTRICT,
    estimated_price       BIGINT NOT NULL,
    accepted_price        BIGINT NOT NULL,
    currency              VARCHAR(10) NOT NULL DEFAULT 'INR',
    status                VARCHAR(40) NOT NULL DEFAULT 'active',
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    closed_at             TIMESTAMPTZ
);

CREATE UNIQUE INDEX uq_gig_orders_gig_id ON gig_orders (gig_id);
CREATE INDEX idx_gig_orders_hired_quote_id ON gig_orders (hired_quote_id);
CREATE INDEX idx_gig_orders_client_id ON gig_orders (client_id);
CREATE INDEX idx_gig_orders_pro_id ON gig_orders (pro_id);
CREATE INDEX idx_gig_orders_status ON gig_orders (status);

-- ============================================
-- WORKFLOW INSTANCES
-- ============================================
CREATE TABLE IF NOT EXISTS gig_workflow_instances (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    gig_id UUID NOT NULL REFERENCES gigs(id) ON DELETE CASCADE,
    quote_id UUID NOT NULL REFERENCES quotes(id) ON DELETE CASCADE,
    conversation_id UUID NOT NULL,
    client_id UUID NOT NULL,
    pro_id UUID NOT NULL,
    state VARCHAR(64) NOT NULL,
    version BIGINT NOT NULL DEFAULT 1,
    completion_summary TEXT,
    started_at TIMESTAMPTZ,
    completion_requested_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    client_review_submitted_at TIMESTAMPTZ,
    pro_review_submitted_at TIMESTAMPTZ,
    cancelled_at TIMESTAMPTZ,
    cancellation_requested_at TIMESTAMPTZ,
    cancellation_requested_by UUID,
    cancellation_reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_gig_workflow_instances_gig_id
    ON gig_workflow_instances(gig_id);
CREATE INDEX idx_gig_workflow_instances_quote_id
    ON gig_workflow_instances(quote_id);
CREATE INDEX idx_gig_workflow_instances_conversation_id
    ON gig_workflow_instances(conversation_id, updated_at DESC);
CREATE INDEX idx_gig_workflow_instances_pro_id
    ON gig_workflow_instances(pro_id);
CREATE INDEX idx_gig_workflow_instances_client_id
    ON gig_workflow_instances(client_id);
CREATE INDEX idx_gig_workflow_instances_state
    ON gig_workflow_instances(state);

-- ============================================
-- WORKFLOW EVENT LOG
-- ============================================
CREATE TABLE IF NOT EXISTS gig_workflow_events (
    id UUID PRIMARY KEY,
    workflow_instance_id UUID REFERENCES gig_workflow_instances(id) ON DELETE CASCADE,
    gig_id UUID NOT NULL REFERENCES gigs(id) ON DELETE CASCADE,
    quote_id UUID REFERENCES quotes(id) ON DELETE CASCADE,
    conversation_id UUID,
    event_type VARCHAR(80) NOT NULL,
    workflow_version BIGINT NOT NULL,
    workflow_state VARCHAR(64) NOT NULL,
    actor_id UUID NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (workflow_instance_id IS NOT NULL OR workflow_version = 0)
);

CREATE UNIQUE INDEX idx_gig_workflow_events_workflow_version_type
    ON gig_workflow_events(workflow_instance_id, workflow_version, event_type)
    WHERE workflow_instance_id IS NOT NULL;
CREATE INDEX idx_gig_workflow_events_workflow_created
    ON gig_workflow_events(workflow_instance_id, created_at DESC);
CREATE INDEX idx_gig_workflow_events_gig_created
    ON gig_workflow_events(gig_id, created_at DESC);
CREATE INDEX idx_gig_workflow_events_quote_created
    ON gig_workflow_events(quote_id, created_at DESC)
    WHERE quote_id IS NOT NULL;
CREATE INDEX idx_gig_workflow_events_conversation_created
    ON gig_workflow_events(conversation_id, created_at DESC);

-- ============================================
-- WORKFLOW OUTBOX
-- ============================================
CREATE TABLE IF NOT EXISTS gig_outbox_events (
    id UUID PRIMARY KEY,
    workflow_event_id UUID NOT NULL REFERENCES gig_workflow_events(id) ON DELETE CASCADE,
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

CREATE INDEX idx_gig_outbox_events_status_available
    ON gig_outbox_events(status, available_at ASC, created_at ASC);
CREATE INDEX idx_gig_outbox_events_workflow_event
    ON gig_outbox_events(workflow_event_id);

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

CREATE TRIGGER update_gigs_updated_at
    BEFORE UPDATE ON gigs
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_quotes_updated_at
    BEFORE UPDATE ON quotes
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_gig_orders_updated_at
    BEFORE UPDATE ON gig_orders
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();
