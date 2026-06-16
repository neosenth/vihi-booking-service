package repository

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// workflowColumns is the canonical, ordered gig_workflow_instances column list,
// shared by every SELECT and RETURNING clause so the ~16 statement sites can
// never drift out of sync (a partial edit would silently drop a column). The
// three escrow columns (advance_payment_id, escrow_status, advance_paid_at) live
// just before created_at/updated_at.
const workflowColumns = `id, gig_id, quote_id, conversation_id, client_id, pro_id, state, version,
	completion_summary, started_at, completion_requested_at, completed_at,
	client_review_submitted_at, pro_review_submitted_at,
	cancelled_at, cancellation_requested_at, cancellation_requested_by,
	cancellation_reason, completion_code, completion_code_attempts,
	completion_code_locked_at, not_paid_reported_at, not_paid_reason,
	completion_proof_urls, start_reminder_sent_at, proposed_price, proposed_price_by,
	proposed_price_at, payment_method, completion_code_cooldown_until,
	advance_payment_id, escrow_status, advance_paid_at, created_at, updated_at`

// activeHiredStates enumerates the non-terminal hired states a gig can be in
// once a pro is engaged. Includes the two pivot states so an in-escrow or
// disputed booking is still resolvable as the active workflow.
const activeHiredStates = `'awaiting_advance_payment',
	'awaiting_pro_start',
	'awaiting_start_approval',
	'in_progress',
	'completion_requested',
	'dispute_raised',
	'cancellation_requested_by_client',
	'cancellation_requested_by_pro'`

type WorkflowRepository struct {
	db *sqlx.DB
}

func NewWorkflowRepository(db *sqlx.DB) *WorkflowRepository {
	return &WorkflowRepository{db: db}
}

func (r *WorkflowRepository) Create(ctx context.Context, wf *models.GigWorkflowInstance) (*models.GigWorkflowInstance, error) {
	return r.create(ctx, r.db, wf)
}

func (r *WorkflowRepository) CreateTx(ctx context.Context, tx *sqlx.Tx, wf *models.GigWorkflowInstance) (*models.GigWorkflowInstance, error) {
	return r.create(ctx, tx, wf)
}

func (r *WorkflowRepository) create(ctx context.Context, exec dbExecutor, wf *models.GigWorkflowInstance) (*models.GigWorkflowInstance, error) {
	q := `
		INSERT INTO gig_workflow_instances (
			gig_id, quote_id, conversation_id, client_id, pro_id, state, version,
			completion_summary, started_at, completion_requested_at, completed_at,
			client_review_submitted_at, pro_review_submitted_at,
			cancelled_at, cancellation_requested_at, cancellation_requested_by, cancellation_reason,
			completion_code, completion_code_attempts, completion_code_locked_at,
			not_paid_reported_at, not_paid_reason,
			completion_proof_urls, start_reminder_sent_at, proposed_price, proposed_price_by,
			proposed_price_at, payment_method, completion_code_cooldown_until,
			advance_payment_id, escrow_status, advance_paid_at
		) VALUES (
			$1, $2, $3, $4, $5, $6, COALESCE(NULLIF($7, 0), 1),
			$8, $9, $10, $11,
			$12, $13, $14, $15, $16, $17,
			$18, $19, $20, $21, $22,
			$23, $24, $25, $26, $27, $28, $29,
			$30, $31, $32
		)
		RETURNING ` + workflowColumns
	out := &models.GigWorkflowInstance{}
	if err := exec.QueryRowxContext(
		ctx,
		q,
		wf.GigID,
		wf.QuoteID,
		wf.ConversationID,
		wf.ClientID,
		wf.ProID,
		wf.State,
		wf.Version,
		wf.CompletionSummary,
		wf.StartedAt,
		wf.CompletionRequestedAt,
		wf.CompletedAt,
		wf.ClientReviewSubmittedAt,
		wf.ProReviewSubmittedAt,
		wf.CancelledAt,
		wf.CancellationRequestedAt,
		wf.CancellationRequestedBy,
		wf.CancellationReason,
		wf.CompletionCode,
		wf.CompletionCodeAttempts,
		wf.CompletionCodeLockedAt,
		wf.NotPaidReportedAt,
		wf.NotPaidReason,
		wf.CompletionProofUrls,
		wf.StartReminderSentAt,
		wf.ProposedPrice,
		wf.ProposedPriceBy,
		wf.ProposedPriceAt,
		wf.PaymentMethod,
		wf.CompletionCodeCooldownUntil,
		wf.AdvancePaymentID,
		wf.EscrowStatus,
		wf.AdvancePaidAt,
	).StructScan(out); err != nil {
		return nil, fmt.Errorf("create workflow instance: %w", err)
	}
	return out, nil
}

func (r *WorkflowRepository) GetByID(ctx context.Context, id uuid.UUID) (*models.GigWorkflowInstance, error) {
	q := `
		SELECT ` + workflowColumns + `
		FROM gig_workflow_instances
		WHERE id = $1
	`
	out := &models.GigWorkflowInstance{}
	if err := r.db.GetContext(ctx, out, q, id); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get workflow instance by id: %w", err)
	}
	return out, nil
}

func (r *WorkflowRepository) GetLatestByGigID(ctx context.Context, gigID uuid.UUID) (*models.GigWorkflowInstance, error) {
	q := `
		SELECT ` + workflowColumns + `
		FROM gig_workflow_instances
		WHERE gig_id = $1
		ORDER BY updated_at DESC, created_at DESC
		LIMIT 1
	`
	out := &models.GigWorkflowInstance{}
	if err := r.db.GetContext(ctx, out, q, gigID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get latest workflow by gig id: %w", err)
	}
	return out, nil
}

func (r *WorkflowRepository) GetLatestActiveByQuoteID(ctx context.Context, quoteID uuid.UUID) (*models.GigWorkflowInstance, error) {
	q := `
		SELECT ` + workflowColumns + `
		FROM gig_workflow_instances
		WHERE quote_id = $1
		  AND state NOT IN ('completed', 'cancelled_by_client', 'cancelled_by_pro', 'superseded')
		ORDER BY created_at DESC
		LIMIT 1
	`
	out := &models.GigWorkflowInstance{}
	if err := r.db.GetContext(ctx, out, q, quoteID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get workflow by quote id: %w", err)
	}
	return out, nil
}

func (r *WorkflowRepository) GetLatestByQuoteID(ctx context.Context, quoteID uuid.UUID) (*models.GigWorkflowInstance, error) {
	q := `
		SELECT ` + workflowColumns + `
		FROM gig_workflow_instances
		WHERE quote_id = $1
		ORDER BY created_at DESC
		LIMIT 1
	`
	out := &models.GigWorkflowInstance{}
	if err := r.db.GetContext(ctx, out, q, quoteID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get latest workflow by quote id: %w", err)
	}
	return out, nil
}

func (r *WorkflowRepository) GetActiveHiredByGigID(ctx context.Context, gigID uuid.UUID) (*models.GigWorkflowInstance, error) {
	q := `
		SELECT ` + workflowColumns + `
		FROM gig_workflow_instances
		WHERE gig_id = $1
		  AND state IN (` + activeHiredStates + `)
		ORDER BY created_at DESC
		LIMIT 1
	`
	out := &models.GigWorkflowInstance{}
	if err := r.db.GetContext(ctx, out, q, gigID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get active hired workflow by gig id: %w", err)
	}
	return out, nil
}

func (r *WorkflowRepository) ListActiveByConversation(ctx context.Context, conversationID uuid.UUID) ([]*models.GigWorkflowInstance, error) {
	q := `
		SELECT ` + workflowColumns + `
		FROM gig_workflow_instances
		WHERE conversation_id = $1
		  AND state NOT IN ('completed', 'cancelled_by_client', 'cancelled_by_pro', 'superseded')
		ORDER BY updated_at DESC, created_at DESC
	`
	var out []*models.GigWorkflowInstance
	if err := r.db.SelectContext(ctx, &out, q, conversationID); err != nil {
		return nil, fmt.Errorf("list workflows by conversation: %w", err)
	}
	return out, nil
}

func (r *WorkflowRepository) ListActiveByGigID(ctx context.Context, gigID uuid.UUID) ([]*models.GigWorkflowInstance, error) {
	q := `
		SELECT ` + workflowColumns + `
		FROM gig_workflow_instances
		WHERE gig_id = $1
		  AND state NOT IN ('completed', 'cancelled_by_client', 'cancelled_by_pro', 'superseded')
		ORDER BY updated_at DESC, created_at DESC
	`
	var out []*models.GigWorkflowInstance
	if err := r.db.SelectContext(ctx, &out, q, gigID); err != nil {
		return nil, fmt.Errorf("list workflows by gig: %w", err)
	}
	return out, nil
}

// ListStaleAwaitingProStart returns hired workflows whose pro has not
// requested a start before the cutoff and that have not been reminded yet.
func (r *WorkflowRepository) ListStaleAwaitingProStart(ctx context.Context, cutoff time.Time, limit int) ([]*models.GigWorkflowInstance, error) {
	q := `
		SELECT ` + workflowColumns + `
		FROM gig_workflow_instances
		WHERE state = 'awaiting_pro_start'
		  AND start_reminder_sent_at IS NULL
		  AND updated_at < $1
		ORDER BY updated_at ASC
		LIMIT $2
	`
	var out []*models.GigWorkflowInstance
	if err := r.db.SelectContext(ctx, &out, q, cutoff, limit); err != nil {
		return nil, fmt.Errorf("list stale awaiting-pro-start workflows: %w", err)
	}
	return out, nil
}

// ListStaleAwaitingHire returns workflows that were accepted but never hired
// before the cutoff, oldest first, for the expiry sweep.
func (r *WorkflowRepository) ListStaleAwaitingHire(ctx context.Context, cutoff time.Time, limit int) ([]*models.GigWorkflowInstance, error) {
	q := `
		SELECT ` + workflowColumns + `
		FROM gig_workflow_instances
		WHERE state = 'awaiting_hire'
		  AND created_at < $1
		ORDER BY created_at ASC
		LIMIT $2
	`
	var out []*models.GigWorkflowInstance
	if err := r.db.SelectContext(ctx, &out, q, cutoff, limit); err != nil {
		return nil, fmt.Errorf("list stale awaiting-hire workflows: %w", err)
	}
	return out, nil
}

func (r *WorkflowRepository) UpdateState(ctx context.Context, id uuid.UUID, expectedVersion int64, next *models.GigWorkflowInstance) (*models.GigWorkflowInstance, error) {
	return r.updateState(ctx, r.db, id, expectedVersion, next)
}

func (r *WorkflowRepository) UpdateStateTx(ctx context.Context, tx *sqlx.Tx, id uuid.UUID, expectedVersion int64, next *models.GigWorkflowInstance) (*models.GigWorkflowInstance, error) {
	return r.updateState(ctx, tx, id, expectedVersion, next)
}

func (r *WorkflowRepository) updateState(ctx context.Context, exec dbExecutor, id uuid.UUID, expectedVersion int64, next *models.GigWorkflowInstance) (*models.GigWorkflowInstance, error) {
	q := `
		UPDATE gig_workflow_instances
		SET state = $2,
		    version = version + 1,
		    completion_summary = $3,
		    started_at = $4,
		    completion_requested_at = $5,
		    completed_at = $6,
		    client_review_submitted_at = $7,
		    pro_review_submitted_at = $8,
		    cancelled_at = $9,
		    cancellation_requested_at = $10,
		    cancellation_requested_by = $11,
		    cancellation_reason = $12,
		    completion_code = $14,
		    completion_code_attempts = $15,
		    completion_code_locked_at = $16,
		    not_paid_reported_at = $17,
		    not_paid_reason = $18,
		    completion_proof_urls = $19,
		    start_reminder_sent_at = $20,
		    proposed_price = $21,
		    proposed_price_by = $22,
		    proposed_price_at = $23,
		    payment_method = $24,
		    completion_code_cooldown_until = $25,
		    advance_payment_id = $26,
		    escrow_status = $27,
		    advance_paid_at = $28,
		    updated_at = NOW()
		WHERE id = $1 AND version = $13
		RETURNING ` + workflowColumns
	out := &models.GigWorkflowInstance{}
	if err := exec.QueryRowxContext(
		ctx,
		q,
		id,
		next.State,
		next.CompletionSummary,
		next.StartedAt,
		next.CompletionRequestedAt,
		next.CompletedAt,
		next.ClientReviewSubmittedAt,
		next.ProReviewSubmittedAt,
		next.CancelledAt,
		next.CancellationRequestedAt,
		next.CancellationRequestedBy,
		next.CancellationReason,
		expectedVersion,
		next.CompletionCode,
		next.CompletionCodeAttempts,
		next.CompletionCodeLockedAt,
		next.NotPaidReportedAt,
		next.NotPaidReason,
		next.CompletionProofUrls,
		next.StartReminderSentAt,
		next.ProposedPrice,
		next.ProposedPriceBy,
		next.ProposedPriceAt,
		next.PaymentMethod,
		next.CompletionCodeCooldownUntil,
		next.AdvancePaymentID,
		next.EscrowStatus,
		next.AdvancePaidAt,
	).StructScan(out); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("update workflow state: %w", err)
	}
	return out, nil
}

// RecordCompletionCodeAttempt increments the failed-attempt counter and, when
// cooldownSeconds > 0, sets an escalating cooldown before the next entry is
// allowed (0 clears any cooldown). It intentionally does not bump the workflow
// version: a failed guess must not invalidate client snapshots.
func (r *WorkflowRepository) RecordCompletionCodeAttempt(
	ctx context.Context, id uuid.UUID, cooldownSeconds int,
) (*models.GigWorkflowInstance, error) {
	q := `
		UPDATE gig_workflow_instances
		SET completion_code_attempts = completion_code_attempts + 1,
		    completion_code_cooldown_until = CASE
		        WHEN $2 > 0 THEN NOW() + make_interval(secs => $2)
		        ELSE NULL
		    END,
		    updated_at = NOW()
		WHERE id = $1
		RETURNING ` + workflowColumns
	out := &models.GigWorkflowInstance{}
	if err := r.db.QueryRowxContext(ctx, q, id, cooldownSeconds).StructScan(out); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("record completion code attempt: %w", err)
	}
	return out, nil
}

// UpdatePaymentDispatchResult records the synchronous payment-rail ack onto the
// workflow's escrow mirror WITHOUT bumping the version: a money ack must not
// invalidate client snapshots, and the authoritative state transition arrives
// separately via the NATS payment-events consumer. advance_payment_id is set
// only when newly known; escrow_status is set only when non-empty.
func (r *WorkflowRepository) UpdatePaymentDispatchResult(
	ctx context.Context, id uuid.UUID, advancePaymentID uuid.NullUUID, escrowStatus string,
) error {
	const q = `
		UPDATE gig_workflow_instances
		SET advance_payment_id = COALESCE($2, advance_payment_id),
		    escrow_status = COALESCE(NULLIF($3, ''), escrow_status),
		    updated_at = NOW()
		WHERE id = $1
	`
	if _, err := r.db.ExecContext(ctx, q, id, advancePaymentID, escrowStatus); err != nil {
		return fmt.Errorf("update payment dispatch result: %w", err)
	}
	return nil
}

// CountUnresolvedNotPaidByClient counts workflows where the pro reported a
// missing payment and the gig is still awaiting the client (used to gate new
// gig posts). A flag resolves itself when the workflow leaves
// completion_requested (payment, OTP completion, or support cancellation).
func (r *WorkflowRepository) CountUnresolvedNotPaidByClient(ctx context.Context, clientID uuid.UUID) (int64, error) {
	const q = `
		SELECT COUNT(*)
		FROM gig_workflow_instances
		WHERE client_id = $1
		  AND not_paid_reported_at IS NOT NULL
		  AND state = 'completion_requested'
	`
	var count int64
	if err := r.db.GetContext(ctx, &count, q, clientID); err != nil {
		return 0, fmt.Errorf("count unresolved not-paid workflows: %w", err)
	}
	return count, nil
}

// ClaimPaymentEventTx records a payment-event EventID in the dedupe table within
// the caller's tx. It returns true when this call is the first to process the
// event (the row was inserted), false when the event was already processed (the
// insert hit the unique conflict). The claim shares the tx with the effect so a
// rolled-back effect also releases the claim — at-least-once with exactly-once
// application.
func (r *WorkflowRepository) ClaimPaymentEventTx(ctx context.Context, tx *sqlx.Tx, eventID, eventType string) (bool, error) {
	const q = `
		INSERT INTO payment_event_dedupe (event_id, event_type)
		VALUES ($1, $2)
		ON CONFLICT (event_id) DO NOTHING
	`
	res, err := tx.ExecContext(ctx, q, eventID, eventType)
	if err != nil {
		return false, fmt.Errorf("claim payment event: %w", err)
	}
	return rowsAffected(res) > 0, nil
}

// FinalizeEscrowStatusTx stamps escrow_status (informational money state) within
// the caller's tx WITHOUT bumping the version: a finalization must not invalidate
// client snapshots or break optimistic CAS on a concurrent participant action.
func (r *WorkflowRepository) FinalizeEscrowStatusTx(ctx context.Context, tx *sqlx.Tx, id uuid.UUID, status string) error {
	const q = `
		UPDATE gig_workflow_instances
		SET escrow_status = $2,
		    updated_at = NOW()
		WHERE id = $1
	`
	if _, err := tx.ExecContext(ctx, q, id, status); err != nil {
		return fmt.Errorf("finalize escrow status: %w", err)
	}
	return nil
}

// CancelAllNonTerminal terminates every non-terminal workflow (the escrow
// cutover sweep, §4.3): there is no record-only fallback, so in-flight bookings
// must be cancelled before escrow goes live. Returns the count cancelled. Staff
// reason is stamped on each row. Idempotent: re-running affects nothing because
// the rows are already terminal.
func (r *WorkflowRepository) CancelAllNonTerminal(ctx context.Context, reason string) (int64, error) {
	const q = `
		UPDATE gig_workflow_instances
		SET state = 'cancelled_by_client',
		    version = version + 1,
		    cancelled_at = COALESCE(cancelled_at, NOW()),
		    cancellation_reason = $1,
		    updated_at = NOW()
		WHERE state NOT IN ('completed', 'cancelled_by_client', 'cancelled_by_pro', 'superseded')
	`
	result, err := r.db.ExecContext(ctx, q, reason)
	if err != nil {
		return 0, fmt.Errorf("cancel all non-terminal workflows: %w", err)
	}
	return rowsAffected(result), nil
}

func (r *WorkflowRepository) SupersedeOtherAcceptedByGig(ctx context.Context, gigID, keepID uuid.UUID) error {
	_, err := r.SupersedeOtherAcceptedByGigTx(ctx, nil, gigID, keepID)
	return err
}

func (r *WorkflowRepository) SupersedeOtherAcceptedByGigTx(ctx context.Context, tx *sqlx.Tx, gigID, keepID uuid.UUID) ([]*models.GigWorkflowInstance, error) {
	exec := dbExecutor(r.db)
	if tx != nil {
		exec = tx
	}
	q := `
		UPDATE gig_workflow_instances
		SET state = 'superseded',
		    version = version + 1,
		    cancelled_at = NOW(),
		    updated_at = NOW()
		WHERE gig_id = $1
		  AND id <> $2
		  AND state = 'awaiting_hire'
		RETURNING ` + workflowColumns
	var out []*models.GigWorkflowInstance
	if err := exec.SelectContext(ctx, &out, q, gigID, keepID); err != nil {
		return nil, fmt.Errorf("supersede other accepted workflows: %w", err)
	}
	return out, nil
}

func (r *WorkflowRepository) ActiveByConversationAndViewer(conversationID uuid.UUID, viewerID uuid.UUID, workflows []*models.GigWorkflowInstance) []*models.GigWorkflowInstance {
	out := make([]*models.GigWorkflowInstance, 0, len(workflows))
	viewer := strings.TrimSpace(viewerID.String())
	for _, wf := range workflows {
		if wf == nil || wf.ConversationID != conversationID {
			continue
		}
		if viewer == wf.ClientID.String() || viewer == wf.ProID.String() {
			out = append(out, wf)
		}
	}
	return out
}

func nullTime(t time.Time) sql.NullTime {
	if t.IsZero() {
		return sql.NullTime{}
	}
	return sql.NullTime{Time: t, Valid: true}
}
