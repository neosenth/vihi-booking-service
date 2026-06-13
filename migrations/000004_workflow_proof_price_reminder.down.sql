ALTER TABLE gig_workflow_instances
    DROP COLUMN IF EXISTS completion_proof_urls,
    DROP COLUMN IF EXISTS start_reminder_sent_at,
    DROP COLUMN IF EXISTS proposed_price,
    DROP COLUMN IF EXISTS proposed_price_by,
    DROP COLUMN IF EXISTS proposed_price_at;
