-- Completion OTP (T3): client-held 4-digit code that the pro enters to
-- confirm cash payment and complete the gig. Generated lazily when the pro
-- requests completion; locked after repeated wrong attempts.
ALTER TABLE gig_workflow_instances
    ADD COLUMN IF NOT EXISTS completion_code VARCHAR(8),
    ADD COLUMN IF NOT EXISTS completion_code_attempts INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS completion_code_locked_at TIMESTAMPTZ;
