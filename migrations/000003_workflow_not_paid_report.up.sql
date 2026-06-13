-- No-pay recourse (T4): the pro can report an unpaid completed job after a
-- delay; unresolved reports gate the client from posting new gigs.
ALTER TABLE gig_workflow_instances
    ADD COLUMN IF NOT EXISTS not_paid_reported_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS not_paid_reason TEXT;

CREATE INDEX IF NOT EXISTS idx_gig_workflow_instances_not_paid_client
    ON gig_workflow_instances(client_id)
    WHERE not_paid_reported_at IS NOT NULL AND state = 'completion_requested';
