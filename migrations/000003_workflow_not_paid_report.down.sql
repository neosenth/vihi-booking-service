DROP INDEX IF EXISTS idx_gig_workflow_instances_not_paid_client;
ALTER TABLE gig_workflow_instances
    DROP COLUMN IF EXISTS not_paid_reported_at,
    DROP COLUMN IF EXISTS not_paid_reason;
