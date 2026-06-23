-- Lumé beauty pivot: vertical-neutral booking_style seam + beauty taxonomy reseed.
--
-- Adds booking_style/icon/image_url/tagline to the (category-agnostic) tree and
-- replaces the celebrations Makeup/Decor seed with the launch beauty taxonomy
-- (§7). The catalog is DB-only today (no Go consumer yet), so this is a safe
-- additive change + fresh reseed. Dev only; no data migration.

ALTER TABLE service_categories
    ADD COLUMN IF NOT EXISTS booking_style TEXT NOT NULL DEFAULT 'INSTANT_SLOT',
    ADD COLUMN IF NOT EXISTS icon          TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS image_url     TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS tagline       TEXT NOT NULL DEFAULT '';

-- Fresh start (dev only). CASCADE clears the vestigial service_packages rows
-- that FK this table (service packages are owned by user-service now).
TRUNCATE TABLE service_categories CASCADE;

-- Top-level categories.
INSERT INTO service_categories (slug, name, icon, tagline, sort_order, booking_style, active) VALUES
    ('hair',   'Hair',   'scissors', '120+ pros',        1, 'INSTANT_SLOT', TRUE),
    ('salon',  'Salon',  'sparkle',  'Waxing · Facials', 2, 'INSTANT_SLOT', TRUE),
    ('spa',    'Spa',    'droplet',  'At-home calm',     3, 'INSTANT_SLOT', TRUE),
    ('makeup', 'Makeup', 'brush',    'Bridal · Party',   4, 'INSTANT_SLOT', TRUE);

-- Subcategories (the bookable "service"); parent resolved by slug. Slugs are
-- namespaced (e.g. hair-spa) so they never collide with a top-level slug.
INSERT INTO service_categories (slug, parent_id, name, sort_order, booking_style, active)
SELECT s.slug, p.id, s.name, s.sort_order, 'INSTANT_SLOT', TRUE
FROM (VALUES
    ('hair-cut',        'hair',   'Cut & Style',   1),
    ('hair-blowdry',    'hair',   'Blow-dry',      2),
    ('hair-botox',      'hair',   'Hair Botox',    3),
    ('hair-spa',        'hair',   'Hair Spa',      4),
    ('hair-colour',     'hair',   'Colour',        5),
    ('hair-curls',      'hair',   'Curls & Waves', 6),
    ('salon-threading', 'salon',  'Threading',     1),
    ('salon-waxing',    'salon',  'Waxing',        2),
    ('salon-facial',    'salon',  'Facial',        3),
    ('salon-cleanup',   'salon',  'Clean-up',      4),
    ('salon-manipedi',  'salon',  'Mani · Pedi',   5),
    ('spa-massage',     'spa',    'Body Massage',  1),
    ('spa-polish',      'spa',    'Body Polish',   2),
    ('spa-aroma',       'spa',    'Aromatherapy',  3),
    ('makeup-party',    'makeup', 'Party Makeup',  1),
    ('makeup-bridal',   'makeup', 'Bridal Makeup', 2),
    ('makeup-hd',       'makeup', 'HD Makeup',     3),
    ('makeup-engage',   'makeup', 'Engagement',    4)
) AS s(slug, parent_slug, name, sort_order)
JOIN service_categories p ON p.slug = s.parent_slug AND p.parent_id IS NULL;
