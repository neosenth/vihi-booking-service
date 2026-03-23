ALTER TABLE smart_messages
    ADD COLUMN IF NOT EXISTS lifecycle_key VARCHAR(80),
    ADD COLUMN IF NOT EXISTS visible_to_user_id UUID,
    ADD COLUMN IF NOT EXISTS interaction_state VARCHAR(20);

CREATE INDEX IF NOT EXISTS idx_smart_messages_chat_message_id
    ON smart_messages (chat_message_id);

CREATE INDEX IF NOT EXISTS idx_smart_messages_job_lifecycle_key
    ON smart_messages (job_id, lifecycle_key);

CREATE INDEX IF NOT EXISTS idx_smart_messages_visible_to_user_id
    ON smart_messages (visible_to_user_id);

ALTER TABLE job_orders
    ADD COLUMN IF NOT EXISTS worker_acknowledged_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS happy_code VARCHAR(16),
    ADD COLUMN IF NOT EXISTS happy_code_issued_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS happy_code_last_sent_at TIMESTAMPTZ;
