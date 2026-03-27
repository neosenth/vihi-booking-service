-- Rollback: 000001_init_schema

DROP TRIGGER IF EXISTS update_bids_updated_at ON bids;
DROP TRIGGER IF EXISTS update_jobs_updated_at ON jobs;
DROP TRIGGER IF EXISTS update_job_orders_updated_at ON job_orders;
DROP FUNCTION IF EXISTS update_updated_at_column();

DROP TABLE IF EXISTS job_outbox_events;
DROP TABLE IF EXISTS job_workflow_events;
DROP TABLE IF EXISTS job_workflow_instances;
DROP TABLE IF EXISTS job_orders;
DROP TABLE IF EXISTS cancellation_records;
DROP TABLE IF EXISTS ratings;
DROP TABLE IF EXISTS bid_quotas;
DROP TABLE IF EXISTS bids;
DROP TABLE IF EXISTS jobs;

DROP EXTENSION IF EXISTS postgis;
