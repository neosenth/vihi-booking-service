-- Server-authoritative, per-user cart. The client login wall fires at
-- add-to-cart, so only authenticated users ever hold lines. HOLD-FREE: a cart
-- line reserves nothing — slots are only held at checkout inside CreateBooking
-- — so an abandoned cart freezes no inventory (it just accrues cheap rows).
-- The display columns are a denormalized snapshot the client already holds;
-- they are display-only — checkout re-resolves price/title from the live
-- storefront. cart_line_id is a STABLE identity independent of the slot, so a
-- re-pick moves the slot in place (UpdateCartItemSlot) rather than add+remove.
CREATE TABLE IF NOT EXISTS cart_items (
    cart_line_id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id             UUID NOT NULL,
    provider_id         TEXT NOT NULL,
    provider_name       TEXT NOT NULL DEFAULT '',
    provider_avatar_url TEXT NOT NULL DEFAULT '',
    package_id          TEXT NOT NULL,
    subcategory_id      TEXT NOT NULL DEFAULT '',
    title               TEXT NOT NULL DEFAULT '',
    price_minor         BIGINT NOT NULL DEFAULT 0,
    duration_minutes    INTEGER NOT NULL DEFAULT 0,
    scheduled_start     BIGINT NOT NULL,
    slot_label          TEXT NOT NULL DEFAULT '',
    -- Forward-looking: the client does not send add-ons yet; checkout stores
    -- them empty. Kept so AddCartItem can carry them additively later.
    addon_ids           JSONB NOT NULL DEFAULT '[]',
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    -- Dedupe genuine identical re-adds (same pro+package+slot) so AddCartItem is
    -- idempotent. A re-pick mutates scheduled_start in place via the stable
    -- cart_line_id, so it does not churn this key into add+remove.
    CONSTRAINT uq_cart_user_slot UNIQUE (user_id, provider_id, package_id, scheduled_start)
);

CREATE INDEX IF NOT EXISTS idx_cart_items_user ON cart_items (user_id);
