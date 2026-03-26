CREATE TABLE IF NOT EXISTS job_workflow_events (
    id UUID PRIMARY KEY,
    workflow_instance_id UUID NOT NULL REFERENCES job_workflow_instances(id) ON DELETE CASCADE,
    job_id UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    bid_id UUID NOT NULL REFERENCES bids(id) ON DELETE CASCADE,
    conversation_id UUID NOT NULL,
    event_type VARCHAR(80) NOT NULL,
    workflow_version BIGINT NOT NULL,
    workflow_state VARCHAR(64) NOT NULL,
    actor_id UUID NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (workflow_instance_id, workflow_version, event_type)
);

CREATE INDEX IF NOT EXISTS idx_job_workflow_events_workflow_created
    ON job_workflow_events(workflow_instance_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_job_workflow_events_job_created
    ON job_workflow_events(job_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_job_workflow_events_conversation_created
    ON job_workflow_events(conversation_id, created_at DESC);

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

CREATE INDEX IF NOT EXISTS idx_job_outbox_events_status_available
    ON job_outbox_events(status, available_at ASC, created_at ASC);

CREATE INDEX IF NOT EXISTS idx_job_outbox_events_workflow_event
    ON job_outbox_events(workflow_event_id);
