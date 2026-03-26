DROP INDEX IF EXISTS idx_job_outbox_events_workflow_event;
DROP INDEX IF EXISTS idx_job_outbox_events_status_available;
DROP TABLE IF EXISTS job_outbox_events;

DROP INDEX IF EXISTS idx_job_workflow_events_conversation_created;
DROP INDEX IF EXISTS idx_job_workflow_events_job_created;
DROP INDEX IF EXISTS idx_job_workflow_events_workflow_created;
DROP TABLE IF EXISTS job_workflow_events;
