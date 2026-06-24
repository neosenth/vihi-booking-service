-- Drop the dead gig/quote/workflow/order/escrow-saga engine. The gig.v1 half of
-- this service is gone (proto deleted, handlers/repos/services removed); only the
-- booking.v1 catalog + booking + rating surface remains.
--
-- FK-safe order: first sever ratings.gig_id (a rating may FK gigs), then drop the
-- gig-side tables. CASCADE clears dependent indexes/constraints. The booking,
-- catalog, rating and review tables are KEPT.

-- ratings keep their booking_id linkage; the legacy gig_id column + its FK go.
ALTER TABLE ratings DROP COLUMN IF EXISTS gig_id CASCADE;

DROP TABLE IF EXISTS gig_workflow_events CASCADE;
DROP TABLE IF EXISTS gig_workflow_instances CASCADE;
DROP TABLE IF EXISTS gig_orders CASCADE;
DROP TABLE IF EXISTS quote_quotas CASCADE;
DROP TABLE IF EXISTS quotes CASCADE;
DROP TABLE IF EXISTS cancellation_records CASCADE;
DROP TABLE IF EXISTS gig_outbox_events CASCADE;
DROP TABLE IF EXISTS payment_event_dedupe CASCADE;
DROP TABLE IF EXISTS gigs CASCADE;
