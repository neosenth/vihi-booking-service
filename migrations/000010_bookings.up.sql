-- Lumé instant-booking aggregate (Phase 2 increment C). Replaces the
-- quote/workflow lifecycle with a simple status machine. Escrow money-truth
-- lives in payment-service; the columns here mirror it (payment_intent_id,
-- payment_state, payout_id, escrow_status). version drives optimistic CAS.
-- The old gigs/quotes/workflow_* tables are dropped later (increment E).
CREATE TABLE IF NOT EXISTS bookings (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    client_id       UUID NOT NULL,
    provider_id     UUID NOT NULL,
    category_id     TEXT NOT NULL DEFAULT '',
    subcategory_id  TEXT NOT NULL DEFAULT '',
    package_id      TEXT NOT NULL DEFAULT '',
    service_title   TEXT NOT NULL DEFAULT '',
    status          TEXT NOT NULL,
    booking_style   TEXT NOT NULL DEFAULT 'INSTANT_SLOT',

    scheduled_start  BIGINT NOT NULL,           -- epoch millis (provider-local slot)
    duration_minutes INT    NOT NULL DEFAULT 0,

    -- Address: id references the client's saved address (user-service); the
    -- label/line/lat/lng are an optional snapshot (resolved later via an
    -- internal user RPC — see TODO in the handler).
    address_id     TEXT NOT NULL DEFAULT '',
    address_label  TEXT NOT NULL DEFAULT '',
    address_line   TEXT NOT NULL DEFAULT '',
    address_lat    DOUBLE PRECISION NOT NULL DEFAULT 0,
    address_lng    DOUBLE PRECISION NOT NULL DEFAULT 0,

    -- Pricing (minor units)
    currency            TEXT   NOT NULL DEFAULT 'INR',
    service_price_minor BIGINT NOT NULL DEFAULT 0,
    addons              JSONB  NOT NULL DEFAULT '[]',
    addons_total_minor  BIGINT NOT NULL DEFAULT 0,
    visit_fee_minor     BIGINT NOT NULL DEFAULT 0,
    discount_minor      BIGINT NOT NULL DEFAULT 0,
    coupon_code         TEXT   NOT NULL DEFAULT '',
    total_minor         BIGINT NOT NULL DEFAULT 0,

    -- Escrow linkage (mirror of payment-service truth)
    payment_state     TEXT NOT NULL DEFAULT 'pending',
    payment_intent_id TEXT NOT NULL DEFAULT '',
    payout_id         TEXT NOT NULL DEFAULT '',
    escrow_status     TEXT NOT NULL DEFAULT '',

    -- Completion code (pro enters the client's code to finish)
    completion_code                TEXT NOT NULL DEFAULT '',
    completion_code_attempts       INT  NOT NULL DEFAULT 0,
    completion_code_cooldown_until TIMESTAMPTZ,

    version    INT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_bookings_client   ON bookings (client_id, scheduled_start DESC);
CREATE INDEX IF NOT EXISTS idx_bookings_provider ON bookings (provider_id, scheduled_start DESC);
CREATE INDEX IF NOT EXISTS idx_bookings_status   ON bookings (status);
CREATE UNIQUE INDEX IF NOT EXISTS uq_bookings_payment_intent
    ON bookings (payment_intent_id) WHERE payment_intent_id <> '';
