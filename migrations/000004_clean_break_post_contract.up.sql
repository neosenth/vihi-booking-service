ALTER TABLE gigs
  DROP COLUMN IF EXISTS tags,
  DROP COLUMN IF EXISTS service_radius_km,
  DROP COLUMN IF EXISTS deadline,
  DROP COLUMN IF EXISTS gig_start_by,
  DROP COLUMN IF EXISTS gig_end_by;

DROP INDEX IF EXISTS idx_gigs_tags;

UPDATE gigs
SET gig_type = 'onsite'
WHERE gig_type = 'on_site';

UPDATE gigs
SET urgency = 'regular'
WHERE urgency = 'normal';

ALTER TABLE gigs
  ALTER COLUMN gig_type SET DEFAULT 'onsite',
  ALTER COLUMN urgency SET DEFAULT 'regular';
