ALTER TABLE gig_workflow_instances
    DROP COLUMN IF EXISTS payment_method,
    DROP COLUMN IF EXISTS completion_code_cooldown_until;

ALTER TABLE gig_orders
    DROP COLUMN IF EXISTS payment_method;
