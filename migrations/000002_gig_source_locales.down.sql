ALTER TABLE gigs
  DROP COLUMN IF EXISTS description_locale,
  DROP COLUMN IF EXISTS title_locale;
