-- T5: work-proof photos on completion request (dispute evidence).
-- T6b: one-time reminder marker for stale awaiting_pro_start workflows.
-- T7: in-app price-change proposal (both parties confirm).
ALTER TABLE gig_workflow_instances
    ADD COLUMN IF NOT EXISTS completion_proof_urls TEXT[],
    ADD COLUMN IF NOT EXISTS start_reminder_sent_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS proposed_price BIGINT,
    ADD COLUMN IF NOT EXISTS proposed_price_by UUID,
    ADD COLUMN IF NOT EXISTS proposed_price_at TIMESTAMPTZ;
