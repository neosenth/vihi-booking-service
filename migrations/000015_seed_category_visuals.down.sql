-- Revert the subcategory icon + tagline seed (restore the empty defaults).
UPDATE service_categories sub
SET icon = '', tagline = ''
FROM service_categories p
WHERE sub.parent_id = p.id
  AND p.parent_id IS NULL;
