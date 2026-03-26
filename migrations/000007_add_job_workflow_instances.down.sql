DROP INDEX IF EXISTS uq_smart_messages_projection_visible;
DROP INDEX IF EXISTS uq_smart_messages_projection_shared;
DROP INDEX IF EXISTS idx_smart_messages_projection_key;
DROP INDEX IF EXISTS idx_smart_messages_workflow_instance_id;

ALTER TABLE smart_messages
    DROP COLUMN IF EXISTS card_kind,
    DROP COLUMN IF EXISTS version,
    DROP COLUMN IF EXISTS projection_key,
    DROP COLUMN IF EXISTS workflow_instance_id;

DROP INDEX IF EXISTS idx_job_workflow_instances_state;
DROP INDEX IF EXISTS idx_job_workflow_instances_poster_id;
DROP INDEX IF EXISTS idx_job_workflow_instances_worker_id;
DROP INDEX IF EXISTS idx_job_workflow_instances_conversation_id;
DROP INDEX IF EXISTS idx_job_workflow_instances_bid_id;
DROP INDEX IF EXISTS idx_job_workflow_instances_job_id;

DROP TABLE IF EXISTS job_workflow_instances;
