ALTER TABLE gig_workflow_instances
    DROP COLUMN IF EXISTS completion_code,
    DROP COLUMN IF EXISTS completion_code_attempts,
    DROP COLUMN IF EXISTS completion_code_locked_at;
