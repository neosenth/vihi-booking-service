-- Rename gig_id -> service_id on the payment tables to match the gig-free
-- proto (gen-go v0.0.195: payment.proto field 3 gig_id -> service_id) and the
-- Lumé booking pivot. Dev data is disposable; no backfill needed.

ALTER TABLE payment_intents RENAME COLUMN gig_id TO service_id;
ALTER INDEX idx_payment_intents_gig_id RENAME TO idx_payment_intents_service_id;

ALTER TABLE disputes RENAME COLUMN gig_id TO service_id;
