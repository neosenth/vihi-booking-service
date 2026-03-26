ALTER TABLE job_orders
    DROP COLUMN IF EXISTS happy_code_last_sent_at,
    DROP COLUMN IF EXISTS happy_code_issued_at,
    DROP COLUMN IF EXISTS happy_code,
    DROP COLUMN IF EXISTS worker_acknowledged_at;
