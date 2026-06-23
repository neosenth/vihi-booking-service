-- Revert the beauty taxonomy reseed + booking_style seam.
TRUNCATE TABLE service_categories CASCADE;

ALTER TABLE service_categories
    DROP COLUMN IF EXISTS booking_style,
    DROP COLUMN IF EXISTS icon,
    DROP COLUMN IF EXISTS image_url,
    DROP COLUMN IF EXISTS tagline;

INSERT INTO service_categories (slug, name, sort_order, active) VALUES
    ('makeup', 'Makeup', 1, TRUE),
    ('decor',  'Decor',  2, TRUE)
ON CONFLICT (slug) DO NOTHING;
