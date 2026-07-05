-- Rollback: 000002_rename_gig_id_to_service_id

ALTER TABLE disputes RENAME COLUMN service_id TO gig_id;

ALTER INDEX idx_payment_intents_service_id RENAME TO idx_payment_intents_gig_id;
ALTER TABLE payment_intents RENAME COLUMN service_id TO gig_id;
