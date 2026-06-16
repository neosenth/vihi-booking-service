-- Req 8: record how the client paid on completion (UPI / cash; record-only).
-- Req 8: completion code is entered by the pro at "I'm finished"; throttle
-- repeated wrong entries with an escalating cooldown instead of a hard lock.
ALTER TABLE gig_workflow_instances
    ADD COLUMN IF NOT EXISTS payment_method TEXT,
    ADD COLUMN IF NOT EXISTS completion_code_cooldown_until TIMESTAMPTZ;

ALTER TABLE gig_orders
    ADD COLUMN IF NOT EXISTS payment_method TEXT;
