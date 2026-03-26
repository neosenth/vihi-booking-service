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

CREATE INDEX IF NOT EXISTS idx_job_workflow_instances_job_id
    ON job_workflow_instances(job_id);

CREATE INDEX IF NOT EXISTS idx_job_workflow_instances_bid_id
    ON job_workflow_instances(bid_id);

CREATE INDEX IF NOT EXISTS idx_job_workflow_instances_conversation_id
    ON job_workflow_instances(conversation_id, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_job_workflow_instances_worker_id
    ON job_workflow_instances(worker_id);

CREATE INDEX IF NOT EXISTS idx_job_workflow_instances_poster_id
    ON job_workflow_instances(poster_id);

CREATE INDEX IF NOT EXISTS idx_job_workflow_instances_state
    ON job_workflow_instances(state);

ALTER TABLE smart_messages
    ADD COLUMN IF NOT EXISTS workflow_instance_id UUID,
    ADD COLUMN IF NOT EXISTS projection_key VARCHAR(160),
    ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS card_kind VARCHAR(32);

CREATE INDEX IF NOT EXISTS idx_smart_messages_workflow_instance_id
    ON smart_messages(workflow_instance_id)
    WHERE workflow_instance_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_smart_messages_projection_key
    ON smart_messages(projection_key)
    WHERE projection_key IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_smart_messages_projection_shared
    ON smart_messages(conversation_id, projection_key)
    WHERE projection_key IS NOT NULL AND visible_to_user_id IS NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_smart_messages_projection_visible
    ON smart_messages(conversation_id, projection_key, visible_to_user_id)
    WHERE projection_key IS NOT NULL AND visible_to_user_id IS NOT NULL;
