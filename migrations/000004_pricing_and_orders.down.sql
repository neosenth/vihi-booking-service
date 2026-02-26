-- Rollback: 000004_pricing_and_orders

DROP TRIGGER IF EXISTS update_job_orders_updated_at ON job_orders;
DROP TABLE IF EXISTS job_orders;

ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS budget_min BIGINT,
    ADD COLUMN IF NOT EXISTS budget_max BIGINT;

-- Best-effort rollback mapping: copy estimated_price into budget_min/budget_max.
UPDATE jobs
SET
    budget_min = COALESCE(budget_min, estimated_price),
    budget_max = COALESCE(budget_max, estimated_price)
WHERE estimated_price IS NOT NULL;

ALTER TABLE jobs
    DROP COLUMN IF EXISTS accepted_price,
    DROP COLUMN IF EXISTS estimated_price;
