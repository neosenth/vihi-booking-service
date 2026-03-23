ALTER TABLE job_orders
    DROP COLUMN IF EXISTS happy_code_last_sent_at,
    DROP COLUMN IF EXISTS happy_code_issued_at,
    DROP COLUMN IF EXISTS happy_code,
    DROP COLUMN IF EXISTS worker_acknowledged_at;

DROP INDEX IF EXISTS idx_smart_messages_visible_to_user_id;
DROP INDEX IF EXISTS idx_smart_messages_job_lifecycle_key;
DROP INDEX IF EXISTS idx_smart_messages_chat_message_id;

ALTER TABLE smart_messages
    DROP COLUMN IF EXISTS interaction_state,
    DROP COLUMN IF EXISTS visible_to_user_id,
    DROP COLUMN IF EXISTS lifecycle_key;
