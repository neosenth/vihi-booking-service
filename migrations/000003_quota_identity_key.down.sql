ALTER TABLE bid_quotas
  DROP CONSTRAINT IF EXISTS bid_quotas_identity_key_format_chk;

UPDATE bid_quotas
SET identity_key = SUBSTRING(identity_key FROM 3)
WHERE identity_key LIKE 'p:%' OR identity_key LIKE 'e:%';

ALTER TABLE bid_quotas
  ALTER COLUMN identity_key TYPE VARCHAR(20);

ALTER TABLE bid_quotas
  RENAME COLUMN identity_key TO phone_number;
