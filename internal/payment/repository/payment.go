package repository

import (
	"context"
	"database/sql"
	"fmt"

	"git.xsenth.com/neosenth/vihi-booking-service/internal/payment/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// Repository is the data-access layer for the payment rail. It exposes a *sqlx.DB
// for transaction control plus typed accessors with *Tx variants.
type Repository struct {
	db *sqlx.DB
}

// NewRepository constructs a Repository.
func NewRepository(db *sqlx.DB) *Repository {
	return &Repository{db: db}
}

// DB returns the underlying pool (for BeginTxx in the service layer).
func (r *Repository) DB() *sqlx.DB { return r.db }

// WithTx runs fn inside a single transaction, committing on success and rolling
// back on error or panic.
func (r *Repository) WithTx(ctx context.Context, fn func(tx *sqlx.Tx) error) error {
	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback()
			panic(p)
		}
	}()
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}
	return nil
}

// ----------------------------------------------------------------------------
// payment_intents
// ----------------------------------------------------------------------------

const paymentIntentColumns = `
	id, booking_id, service_id, workflow_instance_id, payer_id, payee_id,
	amount_minor, platform_fee_minor, currency, internal_status, payment_type,
	provider, provider_order_id, provider_payment_id, provider_metadata,
	idempotency_key, last_error, created_at, updated_at`

// UpsertIntentTx inserts a payment intent, or — on an idempotency-key hit —
// returns the existing row unchanged (idempotent create). The (provider,
// idempotency_key) UNIQUE constraint backs the dedup.
func (r *Repository) UpsertIntentTx(ctx context.Context, tx *sqlx.Tx, in *models.PaymentIntent) (*models.PaymentIntent, error) {
	return upsertIntent(ctx, tx, in)
}

func upsertIntent(ctx context.Context, exec dbExecutor, in *models.PaymentIntent) (*models.PaymentIntent, error) {
	const q = `
		INSERT INTO payment_intents (
			booking_id, service_id, workflow_instance_id, payer_id, payee_id,
			amount_minor, platform_fee_minor, currency, internal_status, payment_type,
			provider, provider_order_id, provider_payment_id, provider_metadata, idempotency_key
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15
		)
		ON CONFLICT (provider, idempotency_key) DO UPDATE SET idempotency_key = payment_intents.idempotency_key
		RETURNING ` + paymentIntentColumns
	out := &models.PaymentIntent{}
	if err := exec.QueryRowxContext(ctx, q,
		in.BookingID, in.ServiceID, in.WorkflowInstanceID, in.PayerID, in.PayeeID,
		in.AmountMinor, in.PlatformFeeMinor, in.Currency, in.InternalStatus, in.PaymentType,
		in.Provider, in.ProviderOrderID, in.ProviderPaymentID, nullableJSON(in.ProviderMetadata), in.IdempotencyKey,
	).StructScan(out); err != nil {
		return nil, fmt.Errorf("upsert payment intent: %w", err)
	}
	return out, nil
}

// GetIntentByID returns a single intent, or (nil, nil) if not found.
func (r *Repository) GetIntentByID(ctx context.Context, id uuid.UUID) (*models.PaymentIntent, error) {
	return getIntentByID(ctx, r.db, id)
}

// GetIntentByIDTx is the transactional variant of GetIntentByID.
func (r *Repository) GetIntentByIDTx(ctx context.Context, tx *sqlx.Tx, id uuid.UUID) (*models.PaymentIntent, error) {
	return getIntentByID(ctx, tx, id)
}

func getIntentByID(ctx context.Context, exec dbExecutor, id uuid.UUID) (*models.PaymentIntent, error) {
	const q = `SELECT ` + paymentIntentColumns + ` FROM payment_intents WHERE id = $1`
	out := &models.PaymentIntent{}
	if err := exec.GetContext(ctx, out, q, id); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get payment intent by id: %w", err)
	}
	return out, nil
}

// GetLatestIntentByBooking returns the most recent intent for a booking, or
// (nil, nil) if none.
func (r *Repository) GetLatestIntentByBooking(ctx context.Context, bookingID uuid.UUID) (*models.PaymentIntent, error) {
	return getLatestIntentByBooking(ctx, r.db, bookingID)
}

// GetLatestIntentByBookingTx is the transactional variant.
func (r *Repository) GetLatestIntentByBookingTx(ctx context.Context, tx *sqlx.Tx, bookingID uuid.UUID) (*models.PaymentIntent, error) {
	return getLatestIntentByBooking(ctx, tx, bookingID)
}

func getLatestIntentByBooking(ctx context.Context, exec dbExecutor, bookingID uuid.UUID) (*models.PaymentIntent, error) {
	const q = `SELECT ` + paymentIntentColumns + `
		FROM payment_intents WHERE booking_id = $1 ORDER BY created_at DESC LIMIT 1`
	out := &models.PaymentIntent{}
	if err := exec.GetContext(ctx, out, q, bookingID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get latest intent by booking: %w", err)
	}
	return out, nil
}

// ListIntentsByBooking returns all intents for a booking, newest first.
func (r *Repository) ListIntentsByBooking(ctx context.Context, bookingID uuid.UUID) ([]*models.PaymentIntent, error) {
	const q = `SELECT ` + paymentIntentColumns + `
		FROM payment_intents WHERE booking_id = $1 ORDER BY created_at DESC`
	var out []*models.PaymentIntent
	if err := r.db.SelectContext(ctx, &out, q, bookingID); err != nil {
		return nil, fmt.Errorf("list intents by booking: %w", err)
	}
	return out, nil
}

// UpdateIntentStatusTx transitions an intent's internal_status and (optionally)
// fills in provider refs / last_error. Empty refs are left untouched.
func (r *Repository) UpdateIntentStatusTx(ctx context.Context, tx *sqlx.Tx, id uuid.UUID, status, providerOrderID, providerPaymentID, lastErr string) error {
	return updateIntentStatus(ctx, tx, id, status, providerOrderID, providerPaymentID, lastErr)
}

// UpdateIntentStatus is the non-transactional variant.
func (r *Repository) UpdateIntentStatus(ctx context.Context, id uuid.UUID, status, providerOrderID, providerPaymentID, lastErr string) error {
	return updateIntentStatus(ctx, r.db, id, status, providerOrderID, providerPaymentID, lastErr)
}

func updateIntentStatus(ctx context.Context, exec dbExecutor, id uuid.UUID, status, providerOrderID, providerPaymentID, lastErr string) error {
	const q = `
		UPDATE payment_intents
		SET internal_status = $2,
		    provider_order_id = COALESCE(NULLIF($3, ''), provider_order_id),
		    provider_payment_id = COALESCE(NULLIF($4, ''), provider_payment_id),
		    last_error = NULLIF($5, ''),
		    updated_at = NOW()
		WHERE id = $1`
	res, err := exec.ExecContext(ctx, q, id, status, providerOrderID, providerPaymentID, lastErr)
	if err != nil {
		return fmt.Errorf("update intent status: %w", err)
	}
	if rowsAffected(res) == 0 {
		return fmt.Errorf("update intent status: intent %s not found", id)
	}
	return nil
}

// ----------------------------------------------------------------------------
// escrow_holds
// ----------------------------------------------------------------------------

const escrowColumns = `id, payment_intent_id, amount_minor, currency, internal_status, provider_escrow_id, held_at, released_at`

// UpsertEscrowHeldTx records a held escrow for an intent (idempotent on the
// per-intent UNIQUE constraint).
func (r *Repository) UpsertEscrowHeldTx(ctx context.Context, tx *sqlx.Tx, h *models.EscrowHold) (*models.EscrowHold, error) {
	const q = `
		INSERT INTO escrow_holds (payment_intent_id, amount_minor, currency, internal_status, provider_escrow_id)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (payment_intent_id) DO UPDATE SET
			internal_status = EXCLUDED.internal_status,
			provider_escrow_id = COALESCE(EXCLUDED.provider_escrow_id, escrow_holds.provider_escrow_id)
		RETURNING ` + escrowColumns
	out := &models.EscrowHold{}
	if err := tx.QueryRowxContext(ctx, q,
		h.PaymentIntentID, h.AmountMinor, h.Currency, h.InternalStatus, h.ProviderEscrowID,
	).StructScan(out); err != nil {
		return nil, fmt.Errorf("upsert escrow hold: %w", err)
	}
	return out, nil
}

// MarkEscrowReleasedTx flips an escrow hold to released.
func (r *Repository) MarkEscrowReleasedTx(ctx context.Context, tx *sqlx.Tx, intentID uuid.UUID) error {
	return markEscrowStatus(ctx, tx, intentID, models.EscrowStatusReleased)
}

// MarkEscrowRefundedTx flips an escrow hold to refunded.
func (r *Repository) MarkEscrowRefundedTx(ctx context.Context, tx *sqlx.Tx, intentID uuid.UUID) error {
	return markEscrowStatus(ctx, tx, intentID, models.EscrowStatusRefunded)
}

func markEscrowStatus(ctx context.Context, exec dbExecutor, intentID uuid.UUID, status string) error {
	const q = `
		UPDATE escrow_holds
		SET internal_status = $2::text,
		    released_at = CASE WHEN $2::text IN ('released','refunded') THEN COALESCE(released_at, NOW()) ELSE released_at END
		WHERE payment_intent_id = $1`
	if _, err := exec.ExecContext(ctx, q, intentID, status); err != nil {
		return fmt.Errorf("mark escrow %s: %w", status, err)
	}
	return nil
}

// GetEscrowByIntent returns the escrow hold for an intent, or (nil, nil).
func (r *Repository) GetEscrowByIntent(ctx context.Context, intentID uuid.UUID) (*models.EscrowHold, error) {
	const q = `SELECT ` + escrowColumns + ` FROM escrow_holds WHERE payment_intent_id = $1`
	out := &models.EscrowHold{}
	if err := r.db.GetContext(ctx, out, q, intentID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get escrow by intent: %w", err)
	}
	return out, nil
}

// ----------------------------------------------------------------------------
// payouts
// ----------------------------------------------------------------------------

const payoutColumns = `
	id, payment_intent_id, payee_id, gross_minor, platform_fee_minor, net_minor,
	currency, internal_status, provider_transfer_id, provider_metadata,
	idempotency_key, last_error, created_at, updated_at, paid_out_at`

// UpsertPayoutTx inserts a payout, idempotent on idempotency_key.
func (r *Repository) UpsertPayoutTx(ctx context.Context, tx *sqlx.Tx, p *models.Payout) (*models.Payout, error) {
	const q = `
		INSERT INTO payouts (
			payment_intent_id, payee_id, gross_minor, platform_fee_minor, net_minor,
			currency, internal_status, provider_transfer_id, provider_metadata, idempotency_key
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (idempotency_key) DO UPDATE SET idempotency_key = payouts.idempotency_key
		RETURNING ` + payoutColumns
	out := &models.Payout{}
	if err := tx.QueryRowxContext(ctx, q,
		p.PaymentIntentID, p.PayeeID, p.GrossMinor, p.PlatformFeeMinor, p.NetMinor,
		p.Currency, p.InternalStatus, p.ProviderTransferID, nullableJSON(p.ProviderMetadata), p.IdempotencyKey,
	).StructScan(out); err != nil {
		return nil, fmt.Errorf("upsert payout: %w", err)
	}
	return out, nil
}

// GetPayoutByID returns a payout, or (nil, nil).
func (r *Repository) GetPayoutByID(ctx context.Context, id uuid.UUID) (*models.Payout, error) {
	return getPayoutByID(ctx, r.db, id)
}

// GetPayoutByIDTx is the transactional variant.
func (r *Repository) GetPayoutByIDTx(ctx context.Context, tx *sqlx.Tx, id uuid.UUID) (*models.Payout, error) {
	return getPayoutByID(ctx, tx, id)
}

func getPayoutByID(ctx context.Context, exec dbExecutor, id uuid.UUID) (*models.Payout, error) {
	const q = `SELECT ` + payoutColumns + ` FROM payouts WHERE id = $1`
	out := &models.Payout{}
	if err := exec.GetContext(ctx, out, q, id); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get payout by id: %w", err)
	}
	return out, nil
}

// ListPayoutsByIntent returns all payouts for an intent, newest first.
func (r *Repository) ListPayoutsByIntent(ctx context.Context, intentID uuid.UUID) ([]*models.Payout, error) {
	const q = `SELECT ` + payoutColumns + ` FROM payouts WHERE payment_intent_id = $1 ORDER BY created_at DESC`
	var out []*models.Payout
	if err := r.db.SelectContext(ctx, &out, q, intentID); err != nil {
		return nil, fmt.Errorf("list payouts by intent: %w", err)
	}
	return out, nil
}

// MarkPayoutStatusTx transitions a payout's status and optional refs.
func (r *Repository) MarkPayoutStatusTx(ctx context.Context, tx *sqlx.Tx, id uuid.UUID, status, providerTransferID, lastErr string, paidOut bool) error {
	return markPayoutStatus(ctx, tx, id, status, providerTransferID, lastErr, paidOut)
}

// MarkPayoutStatus is the non-transactional variant.
func (r *Repository) MarkPayoutStatus(ctx context.Context, id uuid.UUID, status, providerTransferID, lastErr string, paidOut bool) error {
	return markPayoutStatus(ctx, r.db, id, status, providerTransferID, lastErr, paidOut)
}

func markPayoutStatus(ctx context.Context, exec dbExecutor, id uuid.UUID, status, providerTransferID, lastErr string, paidOut bool) error {
	const q = `
		UPDATE payouts
		SET internal_status = $2,
		    provider_transfer_id = COALESCE(NULLIF($3, ''), provider_transfer_id),
		    last_error = NULLIF($4, ''),
		    paid_out_at = CASE WHEN $5 THEN COALESCE(paid_out_at, NOW()) ELSE paid_out_at END,
		    updated_at = NOW()
		WHERE id = $1`
	res, err := exec.ExecContext(ctx, q, id, status, providerTransferID, lastErr, paidOut)
	if err != nil {
		return fmt.Errorf("mark payout status: %w", err)
	}
	if rowsAffected(res) == 0 {
		return fmt.Errorf("mark payout status: payout %s not found", id)
	}
	return nil
}

// ----------------------------------------------------------------------------
// refunds
// ----------------------------------------------------------------------------

const refundColumns = `id, payment_intent_id, amount_minor, currency, internal_status, provider_refund_id, reason, idempotency_key, last_error, created_at`

// UpsertRefundTx inserts a refund, idempotent on idempotency_key.
func (r *Repository) UpsertRefundTx(ctx context.Context, tx *sqlx.Tx, rf *models.Refund) (*models.Refund, error) {
	const q = `
		INSERT INTO refunds (payment_intent_id, amount_minor, currency, internal_status, provider_refund_id, reason, idempotency_key)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (idempotency_key) DO UPDATE SET idempotency_key = refunds.idempotency_key
		RETURNING ` + refundColumns
	out := &models.Refund{}
	if err := tx.QueryRowxContext(ctx, q,
		rf.PaymentIntentID, rf.AmountMinor, rf.Currency, rf.InternalStatus, rf.ProviderRefundID, rf.Reason, rf.IdempotencyKey,
	).StructScan(out); err != nil {
		return nil, fmt.Errorf("upsert refund: %w", err)
	}
	return out, nil
}

// ListRefundsByIntent returns all refunds for an intent, newest first.
func (r *Repository) ListRefundsByIntent(ctx context.Context, intentID uuid.UUID) ([]*models.Refund, error) {
	const q = `SELECT ` + refundColumns + ` FROM refunds WHERE payment_intent_id = $1 ORDER BY created_at DESC`
	var out []*models.Refund
	if err := r.db.SelectContext(ctx, &out, q, intentID); err != nil {
		return nil, fmt.Errorf("list refunds by intent: %w", err)
	}
	return out, nil
}

// ----------------------------------------------------------------------------
// ledger_entries (append-only double-entry)
// ----------------------------------------------------------------------------

const ledgerColumns = `id, txn_group, payment_intent_id, account, direction, amount_minor, currency, entry_type, created_at`

// WriteLedgerTx appends a set of ledger rows under one txn_group. It REJECTS an
// unbalanced group (sum of credits != sum of debits) so a money invariant
// violation can never be persisted (PIVOT_IMPLEMENTATION_PLAN.md §2.7 / §2.9).
func (r *Repository) WriteLedgerTx(ctx context.Context, tx *sqlx.Tx, entries []*models.LedgerEntry) error {
	if len(entries) == 0 {
		return nil
	}
	var debit, credit int64
	for _, e := range entries {
		switch e.Direction {
		case models.DirectionDebit:
			debit += e.AmountMinor
		case models.DirectionCredit:
			credit += e.AmountMinor
		default:
			return fmt.Errorf("write ledger: invalid direction %q", e.Direction)
		}
	}
	if debit != credit {
		return fmt.Errorf("write ledger: unbalanced txn_group (debit=%d credit=%d)", debit, credit)
	}
	const q = `
		INSERT INTO ledger_entries (txn_group, payment_intent_id, account, direction, amount_minor, currency, entry_type)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`
	for _, e := range entries {
		if _, err := tx.ExecContext(ctx, q,
			e.TxnGroup, e.PaymentIntentID, e.Account, e.Direction, e.AmountMinor, e.Currency, e.EntryType,
		); err != nil {
			return fmt.Errorf("write ledger entry: %w", err)
		}
	}
	return nil
}

// ListLedgerByIntent returns all ledger rows for an intent, oldest first.
func (r *Repository) ListLedgerByIntent(ctx context.Context, intentID uuid.UUID) ([]*models.LedgerEntry, error) {
	const q = `SELECT ` + ledgerColumns + ` FROM ledger_entries WHERE payment_intent_id = $1 ORDER BY created_at ASC`
	var out []*models.LedgerEntry
	if err := r.db.SelectContext(ctx, &out, q, intentID); err != nil {
		return nil, fmt.Errorf("list ledger by intent: %w", err)
	}
	return out, nil
}

// PlatformRevenueMinor returns the total platform revenue across all intents
// (SUM of platform_revenue credits).
func (r *Repository) PlatformRevenueMinor(ctx context.Context) (int64, error) {
	const q = `SELECT COALESCE(SUM(amount_minor), 0) FROM ledger_entries WHERE account = $1 AND direction = $2`
	var total int64
	if err := r.db.GetContext(ctx, &total, q, models.AccountPlatformRevenue, models.DirectionCredit); err != nil {
		return 0, fmt.Errorf("platform revenue: %w", err)
	}
	return total, nil
}

// ----------------------------------------------------------------------------
// provider_payout_accounts
// ----------------------------------------------------------------------------

const payoutAccountColumns = `id, user_id, internal_status, provider, provider_account_ref, created_at, updated_at`

// UpsertPayoutAccount creates or updates a user's payout account (one per user).
func (r *Repository) UpsertPayoutAccount(ctx context.Context, a *models.ProviderPayoutAccount) (*models.ProviderPayoutAccount, error) {
	const q = `
		INSERT INTO provider_payout_accounts (user_id, internal_status, provider, provider_account_ref)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (user_id) DO UPDATE SET
			internal_status = EXCLUDED.internal_status,
			provider = EXCLUDED.provider,
			provider_account_ref = COALESCE(EXCLUDED.provider_account_ref, provider_payout_accounts.provider_account_ref)
		RETURNING ` + payoutAccountColumns
	out := &models.ProviderPayoutAccount{}
	if err := r.db.QueryRowxContext(ctx, q,
		a.UserID, a.InternalStatus, a.Provider, a.ProviderAccountRef,
	).StructScan(out); err != nil {
		return nil, fmt.Errorf("upsert payout account: %w", err)
	}
	return out, nil
}

// GetPayoutStatusesByUsers returns the internal_status of each user's payout
// account, keyed by user id. Users without an account row are absent (the
// caller treats absent as "none").
func (r *Repository) GetPayoutStatusesByUsers(ctx context.Context, userIDs []uuid.UUID) (map[string]string, error) {
	out := make(map[string]string, len(userIDs))
	if len(userIDs) == 0 {
		return out, nil
	}
	q, args, err := sqlx.In(`SELECT user_id::text AS user_id, internal_status FROM provider_payout_accounts WHERE user_id IN (?)`, userIDs)
	if err != nil {
		return nil, fmt.Errorf("build payout-status query: %w", err)
	}
	q = r.db.Rebind(q)
	type statusRow struct {
		UserID string `db:"user_id"`
		Status string `db:"internal_status"`
	}
	var rows []statusRow
	if err := r.db.SelectContext(ctx, &rows, q, args...); err != nil {
		return nil, fmt.Errorf("get payout statuses: %w", err)
	}
	for _, rr := range rows {
		out[rr.UserID] = rr.Status
	}
	return out, nil
}

// GetPayoutAccount returns a user's payout account, or (nil, nil).
func (r *Repository) GetPayoutAccount(ctx context.Context, userID uuid.UUID) (*models.ProviderPayoutAccount, error) {
	const q = `SELECT ` + payoutAccountColumns + ` FROM provider_payout_accounts WHERE user_id = $1`
	out := &models.ProviderPayoutAccount{}
	if err := r.db.GetContext(ctx, out, q, userID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get payout account: %w", err)
	}
	return out, nil
}

// SetPayoutAccountStatus updates a payout account's status (e.g. suspend).
func (r *Repository) SetPayoutAccountStatus(ctx context.Context, userID uuid.UUID, status string) (*models.ProviderPayoutAccount, error) {
	const q = `
		UPDATE provider_payout_accounts SET internal_status = $2, updated_at = NOW()
		WHERE user_id = $1
		RETURNING ` + payoutAccountColumns
	out := &models.ProviderPayoutAccount{}
	if err := r.db.QueryRowxContext(ctx, q, userID, status).StructScan(out); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("set payout account status: %w", err)
	}
	return out, nil
}

// ----------------------------------------------------------------------------
// disputes
// ----------------------------------------------------------------------------

const disputeColumns = `id, payment_intent_id, service_id, booking_id, raised_by, status, reason, evidence_urls, resolved_by, resolved_at, created_at, updated_at`

// CreateDisputeTx inserts a dispute.
func (r *Repository) CreateDisputeTx(ctx context.Context, tx *sqlx.Tx, d *models.Dispute) (*models.Dispute, error) {
	const q = `
		INSERT INTO disputes (payment_intent_id, service_id, booking_id, raised_by, status, reason, evidence_urls)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING ` + disputeColumns
	out := &models.Dispute{}
	if err := tx.QueryRowxContext(ctx, q,
		d.PaymentIntentID, d.ServiceID, d.BookingID, d.RaisedBy, d.Status, d.Reason, d.EvidenceURLs,
	).StructScan(out); err != nil {
		return nil, fmt.Errorf("create dispute: %w", err)
	}
	return out, nil
}

// GetDisputeByID returns a dispute, or (nil, nil).
func (r *Repository) GetDisputeByID(ctx context.Context, id uuid.UUID) (*models.Dispute, error) {
	return getDisputeByID(ctx, r.db, id)
}

// GetDisputeByIDTx is the transactional variant.
func (r *Repository) GetDisputeByIDTx(ctx context.Context, tx *sqlx.Tx, id uuid.UUID) (*models.Dispute, error) {
	return getDisputeByID(ctx, tx, id)
}

func getDisputeByID(ctx context.Context, exec dbExecutor, id uuid.UUID) (*models.Dispute, error) {
	const q = `SELECT ` + disputeColumns + ` FROM disputes WHERE id = $1`
	out := &models.Dispute{}
	if err := exec.GetContext(ctx, out, q, id); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get dispute by id: %w", err)
	}
	return out, nil
}

// ResolveDisputeTx sets a dispute's terminal status + resolver.
func (r *Repository) ResolveDisputeTx(ctx context.Context, tx *sqlx.Tx, id uuid.UUID, status string, resolvedBy uuid.UUID) error {
	const q = `
		UPDATE disputes
		SET status = $2, resolved_by = $3, resolved_at = NOW(), updated_at = NOW()
		WHERE id = $1`
	res, err := tx.ExecContext(ctx, q, id, status, resolvedBy)
	if err != nil {
		return fmt.Errorf("resolve dispute: %w", err)
	}
	if rowsAffected(res) == 0 {
		return fmt.Errorf("resolve dispute: dispute %s not found", id)
	}
	return nil
}

// ListDisputes returns disputes filtered by status (empty = all), paginated.
func (r *Repository) ListDisputes(ctx context.Context, status string, page, pageSize int) ([]*models.Dispute, int64, error) {
	args := []interface{}{}
	where := ""
	if status != "" {
		where = ` WHERE status = $1`
		args = append(args, status)
	}
	var total int64
	if err := r.db.GetContext(ctx, &total, `SELECT COUNT(*) FROM disputes`+where, args...); err != nil {
		return nil, 0, fmt.Errorf("count disputes: %w", err)
	}
	dataQ := `SELECT ` + disputeColumns + ` FROM disputes` + where +
		fmt.Sprintf(` ORDER BY created_at DESC LIMIT $%d OFFSET $%d`, len(args)+1, len(args)+2)
	args = append(args, pageSize, (page-1)*pageSize)
	var out []*models.Dispute
	if err := r.db.SelectContext(ctx, &out, dataQ, args...); err != nil {
		return nil, 0, fmt.Errorf("list disputes: %w", err)
	}
	return out, total, nil
}

// ----------------------------------------------------------------------------
// review reads (admin)
// ----------------------------------------------------------------------------

// ListIntentsForReview returns intents matching a free-text query (booking/
// service/payer/payee id substring) and optional status, paginated.
func (r *Repository) ListIntentsForReview(ctx context.Context, query, status string, page, pageSize int) ([]*models.PaymentIntent, int64, error) {
	args := []interface{}{}
	conds := []string{}
	if status != "" {
		args = append(args, status)
		conds = append(conds, fmt.Sprintf("internal_status = $%d", len(args)))
	}
	if query != "" {
		args = append(args, "%"+query+"%")
		n := len(args)
		conds = append(conds, fmt.Sprintf(
			"(booking_id::text ILIKE $%d OR service_id::text ILIKE $%d OR payer_id::text ILIKE $%d OR payee_id::text ILIKE $%d OR id::text ILIKE $%d)",
			n, n, n, n, n))
	}
	where := ""
	if len(conds) > 0 {
		where = " WHERE " + join(conds, " AND ")
	}
	var total int64
	if err := r.db.GetContext(ctx, &total, `SELECT COUNT(*) FROM payment_intents`+where, args...); err != nil {
		return nil, 0, fmt.Errorf("count intents for review: %w", err)
	}
	dataQ := `SELECT ` + paymentIntentColumns + ` FROM payment_intents` + where +
		fmt.Sprintf(` ORDER BY created_at DESC LIMIT $%d OFFSET $%d`, len(args)+1, len(args)+2)
	args = append(args, pageSize, (page-1)*pageSize)
	var out []*models.PaymentIntent
	if err := r.db.SelectContext(ctx, &out, dataQ, args...); err != nil {
		return nil, 0, fmt.Errorf("list intents for review: %w", err)
	}
	return out, total, nil
}

func join(parts []string, sep string) string {
	out := ""
	for i, p := range parts {
		if i > 0 {
			out += sep
		}
		out += p
	}
	return out
}

// nullableJSON returns nil for empty JSON bytes so the column is stored as NULL.
func nullableJSON(b []byte) interface{} {
	if len(b) == 0 {
		return nil
	}
	return b
}
