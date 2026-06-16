-- Pivot (celebrations escrow): payment-protected booking columns.
-- gig_workflow_instances gains the escrow saga mirror (advance intent ref,
-- escrow status, advance-paid timestamp). The two new workflow states
-- (awaiting_advance_payment, dispute_raised) need no schema change: state is
-- free-text.
ALTER TABLE gig_workflow_instances
    ADD COLUMN IF NOT EXISTS advance_payment_id UUID,
    ADD COLUMN IF NOT EXISTS escrow_status VARCHAR(24),
    ADD COLUMN IF NOT EXISTS advance_paid_at TIMESTAMPTZ;

-- gigs gains the event/catalog/budget intake fields for celebration requests.
ALTER TABLE gigs
    ADD COLUMN IF NOT EXISTS category_id UUID,
    ADD COLUMN IF NOT EXISTS subcategory_id UUID,
    ADD COLUMN IF NOT EXISTS event_type TEXT,
    ADD COLUMN IF NOT EXISTS event_start TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS event_end TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS budget_min BIGINT,
    ADD COLUMN IF NOT EXISTS budget_max BIGINT;

-- Dedupe table for the inbound NATS payment-events consumer: a late/duplicate
-- InternalEvent (same event_id) must neither double-transition nor be dropped.
-- The consumer inserts the event_id first (ON CONFLICT DO NOTHING) and only
-- applies the effect when the insert wins the race.
CREATE TABLE IF NOT EXISTS payment_event_dedupe (
    event_id     TEXT PRIMARY KEY,
    event_type   TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
