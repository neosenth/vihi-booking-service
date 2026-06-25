-- Backend-controlled home-screen merchandising banners.
--
-- A slotted CMS: `placement` is a free-form slot key ("HERO", "PROMO", ...) so
-- new home slots are seed rows, not code. The public ListHomeBanners RPC returns
-- only active, in-window banners ordered by (placement, sort_order); the app
-- paints image_url over a gradient fallback and routes cta_deeplink.

CREATE TABLE IF NOT EXISTS home_banners (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    placement    TEXT NOT NULL,
    title        TEXT NOT NULL DEFAULT '',
    subtitle     TEXT NOT NULL DEFAULT '',
    badge        TEXT NOT NULL DEFAULT '',
    image_url    TEXT NOT NULL DEFAULT '',
    cta_label    TEXT NOT NULL DEFAULT '',
    cta_deeplink TEXT NOT NULL DEFAULT '',
    price_hint   TEXT NOT NULL DEFAULT '',
    sort_order   INT  NOT NULL DEFAULT 0,
    active       BOOLEAN NOT NULL DEFAULT TRUE,
    starts_at    TIMESTAMPTZ NULL,
    ends_at      TIMESTAMPTZ NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_home_banners_placement_active_sort
    ON home_banners (placement, active, sort_order);

-- Seed the two banners the Flutter home screen previously hardcoded, so the
-- backend reproduces the current look on day one. image_url is filled later via
-- the admin upload flow (curated imagery); until then the app shows the gradient
-- fallback, exactly as before.
INSERT INTO home_banners (placement, title, subtitle, badge, cta_label, cta_deeplink, price_hint, sort_order, active) VALUES
    ('HERO',  'Watch pros at work, then book the look.', '', 'TRENDING ON TAKES', 'Explore Takes', 'takes', '', 1, TRUE),
    ('PROMO', 'Spa + Botox · save 25%', 'Two services, one visit.', 'MONSOON COMBO', '', 'discover', 'From ₹2,999', 1, TRUE);
