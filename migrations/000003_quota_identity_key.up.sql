-- Migrate bid quota key from phone_number to canonical identity_key.
-- identity_key format:
--   p:<phone>
--   e:<lowercase_email>

ALTER TABLE bid_quotas
  RENAME COLUMN phone_number TO identity_key;

ALTER TABLE bid_quotas
  ALTER COLUMN identity_key TYPE VARCHAR(320);

UPDATE bid_quotas
SET identity_key = 'p:' || identity_key
WHERE identity_key NOT LIKE 'p:%'
  AND identity_key NOT LIKE 'e:%';

ALTER TABLE bid_quotas
  ADD CONSTRAINT bid_quotas_identity_key_format_chk
  CHECK (identity_key LIKE 'p:%' OR identity_key LIKE 'e:%');
