-- Migration: 000001_payments_rail
-- Description: The payment / escrow / payout / refund / ledger rail for
-- vihi-payment-service (its own DB, vihi_payment_db). See
-- PIVOT_IMPLEMENTATION_PLAN.md §2.4. The internal lifecycle is the single
-- source of money truth:
--   CREATED -> AUTHORIZED -> HELD -> RELEASED -> PAID_OUT  (or -> REFUNDED / -> FAILED)
-- Money is in minor units (BIGINT). Provider refs are opaque + nullable.
-- Every money op carries an idempotency key. Ledger is append-only double-entry.

-- pgcrypto provides gen_random_uuid() on this fresh DB.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_user WHERE usename = current_user AND usesuper = true) THEN
        CREATE EXTENSION IF NOT EXISTS pgcrypto;
    ELSE
        IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pgcrypto') THEN
            RAISE EXCEPTION 'Extension "pgcrypto" is required before running payment init schema as user %.', current_user;
        END IF;
    END IF;
END $$;

-- update_updated_at_column() — defined here since this is a fresh DB.
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ language 'plpgsql';

-- ============================================
-- PAYMENT_INTENTS
-- The advance-payment intent (amount = service price + platform fee).
-- internal_status is the INTERNAL enum, the source of money truth.
-- ============================================
CREATE TABLE IF NOT EXISTS payment_intents (
    id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    booking_id           UUID NOT NULL,
    gig_id               UUID,
    workflow_instance_id UUID,
    payer_id             UUID NOT NULL,
    payee_id             UUID NOT NULL,

    amount_minor         BIGINT NOT NULL CHECK (amount_minor >= 0),
    platform_fee_minor   BIGINT NOT NULL DEFAULT 0 CHECK (platform_fee_minor >= 0),
    currency             VARCHAR(10) NOT NULL DEFAULT 'INR',

    internal_status      VARCHAR(24) NOT NULL DEFAULT 'created'
        CHECK (internal_status IN ('created','authorized','held','released','paid_out','refunded','failed')),
    payment_type         VARCHAR(16) NOT NULL DEFAULT 'advance'
        CHECK (payment_type IN ('advance','escrow','final','refund','payout')),

    provider             VARCHAR(32) NOT NULL DEFAULT 'mock',
    provider_order_id    TEXT,
    provider_payment_id  TEXT,
    provider_metadata    JSONB,

    idempotency_key      VARCHAR(255) NOT NULL,
    last_error           TEXT,

    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_payment_intents_provider_idem UNIQUE (provider, idempotency_key)
);

CREATE INDEX idx_payment_intents_booking_id ON payment_intents (booking_id);
CREATE INDEX idx_payment_intents_gig_id ON payment_intents (gig_id);
CREATE INDEX idx_payment_intents_payer_id ON payment_intents (payer_id);
CREATE INDEX idx_payment_intents_payee_id ON payment_intents (payee_id);
CREATE INDEX idx_payment_intents_status ON payment_intents (internal_status);
CREATE INDEX idx_payment_intents_created_at ON payment_intents (created_at DESC);

CREATE TRIGGER update_payment_intents_updated_at
    BEFORE UPDATE ON payment_intents
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- ============================================
-- ESCROW_HOLDS
-- The held funds tied to a payment intent.
-- ============================================
CREATE TABLE IF NOT EXISTS escrow_holds (
    id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    payment_intent_id  UUID NOT NULL REFERENCES payment_intents(id) ON DELETE CASCADE,

    amount_minor       BIGINT NOT NULL CHECK (amount_minor >= 0),
    currency           VARCHAR(10) NOT NULL DEFAULT 'INR',

    internal_status    VARCHAR(24) NOT NULL DEFAULT 'held'
        CHECK (internal_status IN ('held','released','refunded')),

    provider_escrow_id TEXT,

    held_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    released_at        TIMESTAMPTZ,

    CONSTRAINT uq_escrow_holds_intent UNIQUE (payment_intent_id)
);

CREATE INDEX idx_escrow_holds_intent ON escrow_holds (payment_intent_id);
CREATE INDEX idx_escrow_holds_status ON escrow_holds (internal_status);

-- ============================================
-- PAYOUTS
-- The split on release: net -> pro, fee -> platform. The provider always
-- receives their full quote (net_minor = gross_minor - platform_fee_minor,
-- where gross = service price + fee held in escrow).
-- ============================================
CREATE TABLE IF NOT EXISTS payouts (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    payment_intent_id   UUID NOT NULL REFERENCES payment_intents(id) ON DELETE CASCADE,
    payee_id            UUID NOT NULL,

    gross_minor         BIGINT NOT NULL CHECK (gross_minor >= 0),
    platform_fee_minor  BIGINT NOT NULL DEFAULT 0 CHECK (platform_fee_minor >= 0),
    net_minor           BIGINT NOT NULL CHECK (net_minor >= 0),
    currency            VARCHAR(10) NOT NULL DEFAULT 'INR',

    internal_status     VARCHAR(24) NOT NULL DEFAULT 'released'
        CHECK (internal_status IN ('released','paid_out','failed')),

    provider_transfer_id TEXT,
    provider_metadata    JSONB,

    idempotency_key     VARCHAR(255) NOT NULL,
    last_error          TEXT,

    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    paid_out_at         TIMESTAMPTZ,

    CONSTRAINT uq_payouts_idem UNIQUE (idempotency_key)
);

CREATE INDEX idx_payouts_intent ON payouts (payment_intent_id);
CREATE INDEX idx_payouts_payee ON payouts (payee_id);
CREATE INDEX idx_payouts_status ON payouts (internal_status);

CREATE TRIGGER update_payouts_updated_at
    BEFORE UPDATE ON payouts
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- ============================================
-- REFUNDS
-- ============================================
CREATE TABLE IF NOT EXISTS refunds (
    id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    payment_intent_id  UUID NOT NULL REFERENCES payment_intents(id) ON DELETE CASCADE,

    amount_minor       BIGINT NOT NULL CHECK (amount_minor >= 0),
    currency           VARCHAR(10) NOT NULL DEFAULT 'INR',

    internal_status    VARCHAR(24) NOT NULL DEFAULT 'refunded'
        CHECK (internal_status IN ('refunded','failed')),

    provider_refund_id TEXT,
    reason             TEXT,

    idempotency_key    VARCHAR(255) NOT NULL,
    last_error         TEXT,

    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_refunds_idem UNIQUE (idempotency_key)
);

CREATE INDEX idx_refunds_intent ON refunds (payment_intent_id);
CREATE INDEX idx_refunds_status ON refunds (internal_status);

-- ============================================
-- LEDGER_ENTRIES (append-only double-entry)
-- Each txn_group sums to zero. Accounts:
--   payer_clearing, escrow, pro_payable, platform_revenue.
-- Platform revenue = SUM(amount_minor)
--   WHERE account='platform_revenue' AND direction='credit'.
-- ============================================
CREATE TABLE IF NOT EXISTS ledger_entries (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    txn_group         UUID NOT NULL,
    payment_intent_id UUID NOT NULL REFERENCES payment_intents(id) ON DELETE CASCADE,

    account           VARCHAR(40) NOT NULL
        CHECK (account IN ('payer_clearing','escrow','pro_payable','platform_revenue')),
    direction         VARCHAR(8) NOT NULL CHECK (direction IN ('debit','credit')),
    amount_minor      BIGINT NOT NULL CHECK (amount_minor >= 0),
    currency          VARCHAR(10) NOT NULL DEFAULT 'INR',
    entry_type        VARCHAR(40) NOT NULL,

    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_ledger_entries_txn_group ON ledger_entries (txn_group);
CREATE INDEX idx_ledger_entries_intent ON ledger_entries (payment_intent_id);
CREATE INDEX idx_ledger_entries_account ON ledger_entries (account, direction);

-- ============================================
-- PROVIDER_PAYOUT_ACCOUNTS
-- A pro's payout destination (one per user).
-- ============================================
CREATE TABLE IF NOT EXISTS provider_payout_accounts (
    id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id              UUID NOT NULL UNIQUE,

    internal_status      VARCHAR(24) NOT NULL DEFAULT 'onboarding'
        CHECK (internal_status IN ('none','onboarding','active','suspended')),

    provider             VARCHAR(32) NOT NULL DEFAULT 'mock',
    provider_account_ref TEXT,

    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_provider_payout_accounts_status ON provider_payout_accounts (internal_status);

CREATE TRIGGER update_provider_payout_accounts_updated_at
    BEFORE UPDATE ON provider_payout_accounts
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- ============================================
-- DISPUTES (payment-side record)
-- ============================================
CREATE TABLE IF NOT EXISTS disputes (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    payment_intent_id UUID NOT NULL REFERENCES payment_intents(id) ON DELETE CASCADE,
    gig_id            UUID,
    booking_id        UUID NOT NULL,
    raised_by         UUID NOT NULL,

    status            VARCHAR(24) NOT NULL DEFAULT 'open'
        CHECK (status IN ('open','resolved_refund','resolved_release','closed')),
    reason            TEXT,
    evidence_urls     TEXT[] NOT NULL DEFAULT '{}',

    resolved_by       UUID,
    resolved_at       TIMESTAMPTZ,

    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_disputes_intent ON disputes (payment_intent_id);
CREATE INDEX idx_disputes_booking_id ON disputes (booking_id);
CREATE INDEX idx_disputes_status ON disputes (status);

CREATE TRIGGER update_disputes_updated_at
    BEFORE UPDATE ON disputes
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();
