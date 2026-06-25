-- Seed icon + tagline on the 18 subcategories (000008 left them empty).
--
-- Subcategories inherit their parent's icon token (scissors/sparkle/droplet/
-- brush), so the client's iconForToken() resolves a glyph instead of the spa
-- fallback. Taglines are short, human descriptors. Category image_url is NOT set
-- here — curated imagery is uploaded via the admin flow (the canonical, audited
-- write path); the app shows the gradient fallback until then.

-- Inherit the parent category's icon for every subcategory.
UPDATE service_categories sub
SET icon = p.icon
FROM service_categories p
WHERE sub.parent_id = p.id
  AND p.parent_id IS NULL
  AND (sub.icon IS NULL OR sub.icon = '');

-- Per-subcategory taglines.
UPDATE service_categories AS sub
SET tagline = v.tagline
FROM (VALUES
    ('hair-cut',        'Sharp, on-trend cuts'),
    ('hair-blowdry',    'Salon-finish at home'),
    ('hair-botox',      'Smooth & frizz-free'),
    ('hair-spa',        'Deep nourishment'),
    ('hair-colour',     'Global & highlights'),
    ('hair-curls',      'Bouncy, lasting waves'),
    ('salon-threading', 'Crisp, clean brows'),
    ('salon-waxing',    'Smooth, gentle waxing'),
    ('salon-facial',    'Glow-up facials'),
    ('salon-cleanup',   'Quick skin refresh'),
    ('salon-manipedi',  'Pampered hands & feet'),
    ('spa-massage',     'Unwind & de-stress'),
    ('spa-polish',      'Radiant, even skin'),
    ('spa-aroma',       'Calming aromatherapy'),
    ('makeup-party',    'Camera-ready looks'),
    ('makeup-bridal',   'Your big-day glam'),
    ('makeup-hd',       'Flawless HD finish'),
    ('makeup-engage',   'Soft, romantic glam')
) AS v(slug, tagline)
WHERE sub.slug = v.slug
  AND (sub.tagline IS NULL OR sub.tagline = '');
