ALTER TABLE gigs
  ADD COLUMN IF NOT EXISTS tags TEXT[] DEFAULT '{}',
  ADD COLUMN IF NOT EXISTS service_radius_km DOUBLE PRECISION DEFAULT 50.0,
  ADD COLUMN IF NOT EXISTS deadline TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS gig_start_by TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS gig_end_by TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_gigs_tags ON gigs USING GIN (tags);

UPDATE gigs
SET gig_type = 'on_site'
WHERE gig_type = 'onsite';

UPDATE gigs
SET urgency = 'normal'
WHERE urgency = 'regular';

ALTER TABLE gigs
  ALTER COLUMN gig_type SET DEFAULT 'on_site',
  ALTER COLUMN urgency SET DEFAULT 'normal';
