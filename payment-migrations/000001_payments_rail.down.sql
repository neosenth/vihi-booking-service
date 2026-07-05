-- Rollback: 000001_payments_rail

DROP TRIGGER IF EXISTS update_disputes_updated_at ON disputes;
DROP TRIGGER IF EXISTS update_provider_payout_accounts_updated_at ON provider_payout_accounts;
DROP TRIGGER IF EXISTS update_payouts_updated_at ON payouts;
DROP TRIGGER IF EXISTS update_payment_intents_updated_at ON payment_intents;

DROP TABLE IF EXISTS disputes;
DROP TABLE IF EXISTS provider_payout_accounts;
DROP TABLE IF EXISTS ledger_entries;
DROP TABLE IF EXISTS refunds;
DROP TABLE IF EXISTS payouts;
DROP TABLE IF EXISTS escrow_holds;
DROP TABLE IF EXISTS payment_intents;

-- update_updated_at_column() is owned by this migration on the fresh payment DB.
DROP FUNCTION IF EXISTS update_updated_at_column();
