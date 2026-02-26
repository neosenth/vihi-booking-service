-- Migration: 000004_pricing_and_orders
-- Description: Replace budget fields with estimated/accepted pricing and add job_orders table

ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS estimated_price BIGINT,
    ADD COLUMN IF NOT EXISTS accepted_price BIGINT;

-- Backfill estimated_price from existing budget values where possible.
UPDATE jobs
SET estimated_price = COALESCE(estimated_price, budget_max, budget_min)
WHERE estimated_price IS NULL;

ALTER TABLE jobs
    DROP COLUMN IF EXISTS budget_min,
    DROP COLUMN IF EXISTS budget_max;

CREATE TABLE IF NOT EXISTS job_orders (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id           UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    poster_id        UUID NOT NULL,
    worker_id        UUID NOT NULL,
    hired_bid_id     UUID NOT NULL REFERENCES bids(id) ON DELETE RESTRICT,
    estimated_price  BIGINT NOT NULL,
    accepted_price   BIGINT NOT NULL,
    currency         VARCHAR(10) NOT NULL DEFAULT 'INR',
    status           VARCHAR(40) NOT NULL DEFAULT 'active',
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    closed_at        TIMESTAMPTZ
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_job_orders_job_id ON job_orders (job_id);
CREATE INDEX IF NOT EXISTS idx_job_orders_poster_id ON job_orders (poster_id);
CREATE INDEX IF NOT EXISTS idx_job_orders_worker_id ON job_orders (worker_id);
CREATE INDEX IF NOT EXISTS idx_job_orders_status ON job_orders (status);

CREATE TRIGGER update_job_orders_updated_at
    BEFORE UPDATE ON job_orders
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();
