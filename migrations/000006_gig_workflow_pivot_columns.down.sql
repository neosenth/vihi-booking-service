DROP TABLE IF EXISTS payment_event_dedupe;

ALTER TABLE gigs
    DROP COLUMN IF EXISTS category_id,
    DROP COLUMN IF EXISTS subcategory_id,
    DROP COLUMN IF EXISTS event_type,
    DROP COLUMN IF EXISTS event_start,
    DROP COLUMN IF EXISTS event_end,
    DROP COLUMN IF EXISTS budget_min,
    DROP COLUMN IF EXISTS budget_max;

ALTER TABLE gig_workflow_instances
    DROP COLUMN IF EXISTS advance_payment_id,
    DROP COLUMN IF EXISTS escrow_status,
    DROP COLUMN IF EXISTS advance_paid_at;
