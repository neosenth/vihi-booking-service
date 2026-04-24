-- Rollback: 000001_init_schema

DROP TRIGGER IF EXISTS update_quotes_updated_at ON quotes;
DROP TRIGGER IF EXISTS update_gigs_updated_at ON gigs;
DROP TRIGGER IF EXISTS update_gig_orders_updated_at ON gig_orders;
DROP FUNCTION IF EXISTS update_updated_at_column();

DROP TABLE IF EXISTS gig_outbox_events;
DROP TABLE IF EXISTS gig_workflow_events;
DROP TABLE IF EXISTS gig_workflow_instances;
DROP TABLE IF EXISTS gig_orders;
DROP TABLE IF EXISTS cancellation_records;
DROP TABLE IF EXISTS rating_feedback_votes;
DROP TABLE IF EXISTS review_media;
DROP TABLE IF EXISTS review_media_uploads;
DROP TABLE IF EXISTS ratings;
DROP TABLE IF EXISTS quote_quotas;
DROP TABLE IF EXISTS quotes;
DROP TABLE IF EXISTS gigs;

-- Extensions are intentionally retained because they can be shared/operator-managed.
