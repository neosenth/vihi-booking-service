ALTER TABLE job_orders
    ADD COLUMN IF NOT EXISTS worker_acknowledged_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS happy_code VARCHAR(16),
    ADD COLUMN IF NOT EXISTS happy_code_issued_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS happy_code_last_sent_at TIMESTAMPTZ;
