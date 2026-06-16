package service

import (
	"context"
	"database/sql"
	"errors"
	"regexp"
	"testing"
	"time"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/config"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-gig-service/pkg/errutil"
	sqlmock "github.com/DATA-DOG/go-sqlmock"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// pivotTestIDs bundles the identities shared across an escrow-saga test scenario.
type pivotTestIDs struct {
	workflowID     uuid.UUID
	gigID          uuid.UUID
	quoteID        uuid.UUID
	conversationID uuid.UUID
	clientID       uuid.UUID
	proID          uuid.UUID
	contentID      uuid.UUID
}

func newPivotTestIDs() pivotTestIDs {
	return pivotTestIDs{
		workflowID:     uuid.New(),
		gigID:          uuid.New(),
		quoteID:        uuid.New(),
		conversationID: uuid.New(),
		clientID:       uuid.New(),
		proID:          uuid.New(),
		contentID:      uuid.New(),
	}
}

// newSqlmockGigService wires real repositories backed by a sqlmock DB into a
// GigService, mirroring how the repository package's sqlmock tests construct
// repos. paymentClient/contentClient are left nil so the escrow-saga code paths
// run without external calls (CreateAdvanceIntent is gated on paymentClient !=
// nil; thumbnail lookup is gated on contentClient != nil).
func newSqlmockGigService(t *testing.T) (*GigService, sqlmock.Sqlmock, func()) {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	xdb := sqlx.NewDb(db, "sqlmock")
	svc := &GigService{
		gigRepo:           repository.NewGigRepository(xdb),
		orderRepo:         repository.NewOrderRepository(xdb),
		workflowRepo:      repository.NewWorkflowRepository(xdb),
		workflowEventRepo: repository.NewWorkflowEventRepository(xdb),
		outboxRepo:        repository.NewWorkflowOutboxRepository(xdb),
		quoteRepo:         repository.NewQuoteRepository(xdb),
		cfg: &config.Config{
			PaymentService: config.PaymentServiceConfig{
				PlatformFeeBPS: 1000,
				Currency:       "INR",
			},
		},
	}
	return svc, mock, func() { _ = db.Close() }
}

// workflowColumnNames is the gig_workflow_instances column order returned by the
// repository's RETURNING/SELECT (must match repository.workflowColumns).
var workflowColumnNames = []string{
	"id", "gig_id", "quote_id", "conversation_id", "client_id", "pro_id", "state", "version",
	"completion_summary", "started_at", "completion_requested_at", "completed_at",
	"client_review_submitted_at", "pro_review_submitted_at",
	"cancelled_at", "cancellation_requested_at", "cancellation_requested_by",
	"cancellation_reason", "completion_code", "completion_code_attempts",
	"completion_code_locked_at", "not_paid_reported_at", "not_paid_reason",
	"completion_proof_urls", "start_reminder_sent_at", "proposed_price", "proposed_price_by",
	"proposed_price_at", "payment_method", "completion_code_cooldown_until",
	"advance_payment_id", "escrow_status", "advance_paid_at", "created_at", "updated_at",
}

func workflowRow(wf *models.GigWorkflowInstance) *sqlmock.Rows {
	now := time.Unix(1_700_000_000, 0).UTC()
	return sqlmock.NewRows(workflowColumnNames).AddRow(
		wf.ID, wf.GigID, wf.QuoteID, wf.ConversationID, wf.ClientID, wf.ProID, wf.State, wf.Version,
		wf.CompletionSummary, wf.StartedAt, wf.CompletionRequestedAt, wf.CompletedAt,
		wf.ClientReviewSubmittedAt, wf.ProReviewSubmittedAt,
		wf.CancelledAt, wf.CancellationRequestedAt, wf.CancellationRequestedBy,
		wf.CancellationReason, wf.CompletionCode, wf.CompletionCodeAttempts,
		wf.CompletionCodeLockedAt, wf.NotPaidReportedAt, wf.NotPaidReason,
		wf.CompletionProofUrls, wf.StartReminderSentAt, wf.ProposedPrice, wf.ProposedPriceBy,
		wf.ProposedPriceAt, wf.PaymentMethod, wf.CompletionCodeCooldownUntil,
		wf.AdvancePaymentID, wf.EscrowStatus, wf.AdvancePaidAt, now, now,
	)
}

// gigSelectColumns from repository/gig.go, in order.
var gigColumnNames = []string{
	"id", "content_id", "client_id", "title", "description", "title_locale", "description_locale", "gig_type", "urgency",
	"estimated_price", "accepted_price", "currency",
	"location_lat", "location_lng", "location_name", "estimated_duration",
	"status", "total_quote_count", "accepted_quote_count", "hired_quote_id", "hired_user_id",
	"created_at", "updated_at", "completed_at", "cancelled_at",
}

func gigRow(ids pivotTestIDs) *sqlmock.Rows {
	now := time.Unix(1_700_000_000, 0).UTC()
	return sqlmock.NewRows(gigColumnNames).AddRow(
		ids.gigID, ids.contentID, ids.clientID, "Birthday décor", sql.NullString{}, "", "",
		"", "", // gig_type, urgency
		sql.NullInt64{Int64: 1000, Valid: true}, sql.NullInt64{}, "INR",
		sql.NullFloat64{}, sql.NullFloat64{}, sql.NullString{}, sql.NullString{},
		"hired", 1, 1, ids.quoteID, ids.proID,
		now, now, sql.NullTime{}, sql.NullTime{},
	)
}

var quoteColumnNames = []string{
	"id", "gig_id", "quoter_id", "amount", "currency", "pitch", "start_date", "completion_date",
	"status", "conversation_id", "created_at", "updated_at",
}

func quoteRow(ids pivotTestIDs, amount int64) *sqlmock.Rows {
	now := time.Unix(1_700_000_000, 0).UTC()
	return sqlmock.NewRows(quoteColumnNames).AddRow(
		ids.quoteID, ids.gigID, ids.proID, amount, "INR", sql.NullString{}, sql.NullTime{}, sql.NullTime{},
		"accepted", ids.conversationID, now, now,
	)
}

var orderColumnNames = []string{
	"id", "gig_id", "client_id", "pro_id", "hired_quote_id",
	"estimated_price", "accepted_price", "currency", "status",
	"created_at", "updated_at", "closed_at", "payment_method",
}

func orderRow(ids pivotTestIDs, orderID uuid.UUID) *sqlmock.Rows {
	now := time.Unix(1_700_000_000, 0).UTC()
	return sqlmock.NewRows(orderColumnNames).AddRow(
		orderID, ids.gigID, ids.clientID, ids.proID, ids.quoteID,
		int64(1000), int64(0), "INR", "active",
		now, now, sql.NullTime{}, sql.NullString{},
	)
}

func baseWorkflow(ids pivotTestIDs, state string, version int64) *models.GigWorkflowInstance {
	return &models.GigWorkflowInstance{
		ID:             ids.workflowID,
		GigID:          ids.gigID,
		QuoteID:        ids.quoteID,
		ConversationID: ids.conversationID,
		ClientID:       ids.clientID,
		ProID:          ids.proID,
		State:          state,
		Version:        version,
	}
}

// --- Invariant #1: payment-events consumer (ApplyEscrowEvent) ---------------

// EscrowHeld while in awaiting_advance_payment transitions the workflow to
// awaiting_pro_start exactly once, stamping escrow_status=held + advance_paid_at,
// and enqueues the re-render projection. Asserted end-to-end through the real
// repositories via sqlmock.
func TestApplyEscrowEvent_EscrowHeld_TransitionsOnce(t *testing.T) {
	svc, mock, cleanup := newSqlmockGigService(t)
	defer cleanup()
	ids := newPivotTestIDs()

	before := baseWorkflow(ids, models.WorkflowStateAwaitingAdvancePayment, 3)
	before.EscrowStatus = makeNullString(models.EscrowStatusPending)
	after := *before
	after.State = models.WorkflowStateAwaitingProStart
	after.Version = 4
	after.EscrowStatus = makeNullString(models.EscrowStatusHeld)
	after.AdvancePaidAt = sql.NullTime{Time: time.Now().UTC(), Valid: true}

	mock.ExpectBegin()
	// Dedupe claim wins (first delivery): rowsAffected = 1.
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO payment_event_dedupe")).
		WithArgs("evt-held-1", PaymentEventEscrowHeld).
		WillReturnResult(sqlmock.NewResult(0, 1))
	// Load the workflow (state == awaiting_advance_payment).
	mock.ExpectQuery(regexp.QuoteMeta("FROM gig_workflow_instances")).
		WithArgs(ids.workflowID).
		WillReturnRows(workflowRow(before))
	// loadGigQuoteForWorkflow: gig then quote.
	mock.ExpectQuery(regexp.QuoteMeta("FROM gigs WHERE id = $1")).
		WithArgs(ids.gigID).
		WillReturnRows(gigRow(ids))
	mock.ExpectQuery(regexp.QuoteMeta("FROM quotes WHERE id = $1")).
		WithArgs(ids.quoteID).
		WillReturnRows(quoteRow(ids, 1000))
	// Version-CAS transition to awaiting_pro_start (WHERE version = 3).
	mock.ExpectQuery(regexp.QuoteMeta("UPDATE gig_workflow_instances")).
		WillReturnRows(workflowRow(&after))
	// Projection: one workflow event + one chat outbox row (no GigEvent here).
	mock.ExpectQuery(regexp.QuoteMeta("INSERT INTO gig_workflow_events")).
		WillReturnRows(workflowEventReturnRow(ids))
	mock.ExpectQuery(regexp.QuoteMeta("INSERT INTO gig_outbox_events")).
		WillReturnRows(outboxReturnRow())
	mock.ExpectCommit()

	applied, err := svc.ApplyEscrowEvent(context.Background(), EscrowEvent{
		Type:               PaymentEventEscrowHeld,
		EventID:            "evt-held-1",
		WorkflowInstanceID: ids.workflowID.String(),
		PaymentIntentID:    uuid.New().String(),
	})
	if err != nil {
		t.Fatalf("ApplyEscrowEvent error = %v", err)
	}
	if !applied {
		t.Fatal("expected the first EscrowHeld to be applied")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet SQL expectations: %v", err)
	}
}

// A DUPLICATE EscrowHeld (same EventID already in the dedupe table) is a safe
// no-op: the claim loses, no workflow load/transition occurs, the tx commits, and
// applied=false (so the consumer Acks rather than redelivering forever). No
// double transition.
func TestApplyEscrowEvent_DuplicateEventID_IsNoOp(t *testing.T) {
	svc, mock, cleanup := newSqlmockGigService(t)
	defer cleanup()
	ids := newPivotTestIDs()

	mock.ExpectBegin()
	// Claim loses: ON CONFLICT DO NOTHING -> rowsAffected = 0.
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO payment_event_dedupe")).
		WithArgs("evt-held-1", PaymentEventEscrowHeld).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectCommit()
	// No GetByID / UPDATE expected: a duplicate must not touch the workflow.

	applied, err := svc.ApplyEscrowEvent(context.Background(), EscrowEvent{
		Type:               PaymentEventEscrowHeld,
		EventID:            "evt-held-1",
		WorkflowInstanceID: ids.workflowID.String(),
	})
	if err != nil {
		t.Fatalf("ApplyEscrowEvent (duplicate) error = %v", err)
	}
	if applied {
		t.Fatal("a duplicate EscrowHeld must be a no-op (applied=false)")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet SQL expectations: %v", err)
	}
}

// A LATE EscrowHeld (the EventID is new — e.g. a redelivery whose original claim
// rolled back, or an out-of-order delivery — but the workflow has already
// advanced past awaiting_advance_payment) must NOT transition again and must NOT
// error: the state guard makes it a safe no-op that still commits the claim.
func TestApplyEscrowEvent_LateEscrowHeld_StateGuardNoOp(t *testing.T) {
	svc, mock, cleanup := newSqlmockGigService(t)
	defer cleanup()
	ids := newPivotTestIDs()

	// Workflow already advanced (e.g. work in progress): the held event arrives late.
	current := baseWorkflow(ids, models.WorkflowStateInProgress, 6)
	current.EscrowStatus = makeNullString(models.EscrowStatusHeld)

	mock.ExpectBegin()
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO payment_event_dedupe")).
		WithArgs("evt-held-late", PaymentEventEscrowHeld).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(regexp.QuoteMeta("FROM gig_workflow_instances")).
		WithArgs(ids.workflowID).
		WillReturnRows(workflowRow(current))
	// No gig/quote load and no UPDATE: the EscrowHeld arm is skipped because
	// state != awaiting_advance_payment. The claim is committed so it is not
	// redelivered forever.
	mock.ExpectCommit()

	applied, err := svc.ApplyEscrowEvent(context.Background(), EscrowEvent{
		Type:               PaymentEventEscrowHeld,
		EventID:            "evt-held-late",
		WorkflowInstanceID: ids.workflowID.String(),
	})
	if err != nil {
		t.Fatalf("ApplyEscrowEvent (late) error = %v", err)
	}
	if applied {
		t.Fatal("a late EscrowHeld (state already advanced) must not re-transition")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet SQL expectations: %v", err)
	}
}

// PaymentFailed leaves the state at awaiting_advance_payment and stamps
// escrow_status=failed via FinalizeEscrowStatusTx — which must NOT bump the
// version (a money finalization must not invalidate client snapshots / break CAS).
func TestApplyEscrowEvent_PaymentFailed_StaysAwaitingAdvanceNoVersionBump(t *testing.T) {
	svc, mock, cleanup := newSqlmockGigService(t)
	defer cleanup()
	ids := newPivotTestIDs()

	current := baseWorkflow(ids, models.WorkflowStateAwaitingAdvancePayment, 3)
	current.EscrowStatus = makeNullString(models.EscrowStatusPending)

	mock.ExpectBegin()
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO payment_event_dedupe")).
		WithArgs("evt-failed-1", PaymentEventPaymentFailed).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(regexp.QuoteMeta("FROM gig_workflow_instances")).
		WithArgs(ids.workflowID).
		WillReturnRows(workflowRow(current))
	// finalize escrow_status = failed. The regex pins the FINALIZE statement shape
	// (SET escrow_status ... no "version = version + 1"); the CAS UpdateState
	// statement begins "SET state = ..." and would not match.
	mock.ExpectExec(`UPDATE gig_workflow_instances\s+SET escrow_status`).
		WithArgs(ids.workflowID, models.EscrowStatusFailed).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	applied, err := svc.ApplyEscrowEvent(context.Background(), EscrowEvent{
		Type:               PaymentEventPaymentFailed,
		EventID:            "evt-failed-1",
		WorkflowInstanceID: ids.workflowID.String(),
	})
	if err != nil {
		t.Fatalf("ApplyEscrowEvent (failed) error = %v", err)
	}
	if !applied {
		t.Fatal("PaymentFailed must apply the failed escrow_status")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet SQL expectations: %v", err)
	}
}

// PayoutCompleted and RefundCompleted finalize the escrow_status mirror
// (paid_out / refunded) without bumping the version. Table-driven over both.
func TestApplyEscrowEvent_FinalizationEvents(t *testing.T) {
	cases := []struct {
		name      string
		eventType string
		startState string
		startEscrow string
		wantStatus string
	}{
		{"payout completed", PaymentEventPayoutCompleted, models.WorkflowStateCompleted, models.EscrowStatusReleased, models.EscrowStatusPaidOut},
		{"refund completed", PaymentEventRefundCompleted, models.WorkflowStateCancelledByClient, models.EscrowStatusHeld, models.EscrowStatusRefunded},
		{"escrow released", PaymentEventEscrowReleased, models.WorkflowStateCompleted, models.EscrowStatusHeld, models.EscrowStatusReleased},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, mock, cleanup := newSqlmockGigService(t)
			defer cleanup()
			ids := newPivotTestIDs()

			current := baseWorkflow(ids, tc.startState, 9)
			current.EscrowStatus = makeNullString(tc.startEscrow)

			mock.ExpectBegin()
			mock.ExpectExec(regexp.QuoteMeta("INSERT INTO payment_event_dedupe")).
				WithArgs("evt-final", tc.eventType).
				WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectQuery(regexp.QuoteMeta("FROM gig_workflow_instances")).
				WithArgs(ids.workflowID).
				WillReturnRows(workflowRow(current))
			// FINALIZE shape only (no version bump): SET escrow_status ...
			mock.ExpectExec(`UPDATE gig_workflow_instances\s+SET escrow_status`).
				WithArgs(ids.workflowID, tc.wantStatus).
				WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectCommit()

			applied, err := svc.ApplyEscrowEvent(context.Background(), EscrowEvent{
				Type:               tc.eventType,
				EventID:            "evt-final",
				WorkflowInstanceID: ids.workflowID.String(),
			})
			if err != nil {
				t.Fatalf("ApplyEscrowEvent(%s) error = %v", tc.eventType, err)
			}
			if !applied {
				t.Fatalf("%s must finalize escrow_status -> %s", tc.eventType, tc.wantStatus)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("unmet SQL expectations: %v", err)
			}
		})
	}
}

// A finalization event whose target status already matches is a no-op (no UPDATE,
// applied=false) — idempotent redelivery safety on the finalization arm.
func TestApplyEscrowEvent_AlreadyFinalized_NoOp(t *testing.T) {
	svc, mock, cleanup := newSqlmockGigService(t)
	defer cleanup()
	ids := newPivotTestIDs()

	current := baseWorkflow(ids, models.WorkflowStateCompleted, 9)
	current.EscrowStatus = makeNullString(models.EscrowStatusPaidOut)

	mock.ExpectBegin()
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO payment_event_dedupe")).
		WithArgs("evt-final-dup", PaymentEventPayoutCompleted).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(regexp.QuoteMeta("FROM gig_workflow_instances")).
		WithArgs(ids.workflowID).
		WillReturnRows(workflowRow(current))
	// No UPDATE: escrow_status already == paid_out.
	mock.ExpectCommit()

	applied, err := svc.ApplyEscrowEvent(context.Background(), EscrowEvent{
		Type:               PaymentEventPayoutCompleted,
		EventID:            "evt-final-dup",
		WorkflowInstanceID: ids.workflowID.String(),
	})
	if err != nil {
		t.Fatalf("ApplyEscrowEvent error = %v", err)
	}
	if applied {
		t.Fatal("a no-change finalization must be a no-op")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet SQL expectations: %v", err)
	}
}

// A missing EventID is rejected (the consumer would drop it before calling, but
// the apply layer guards too).
func TestApplyEscrowEvent_MissingEventID_Rejected(t *testing.T) {
	svc, _, cleanup := newSqlmockGigService(t)
	defer cleanup()
	_, err := svc.ApplyEscrowEvent(context.Background(), EscrowEvent{
		Type:               PaymentEventEscrowHeld,
		WorkflowInstanceID: uuid.New().String(),
	})
	if !errors.Is(err, errutil.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for a missing event_id, got %v", err)
	}
}

// --- shared INSERT ... RETURNING rows for the projection writes -------------

func workflowEventReturnRow(ids pivotTestIDs) *sqlmock.Rows {
	now := time.Unix(1_700_000_000, 0).UTC()
	return sqlmock.NewRows([]string{
		"id", "workflow_instance_id", "gig_id", "quote_id", "conversation_id", "event_type",
		"workflow_version", "workflow_state", "actor_id", "payload", "created_at",
	}).AddRow(
		uuid.New(), uuid.NullUUID{UUID: ids.workflowID, Valid: true}, ids.gigID,
		uuid.NullUUID{UUID: ids.quoteID, Valid: true}, uuid.NullUUID{UUID: ids.conversationID, Valid: true},
		"workflow.escrow_held", int64(4), models.WorkflowStateAwaitingProStart, ids.clientID,
		models.JSONB("{}"), now,
	)
}

func outboxReturnRow() *sqlmock.Rows {
	now := time.Unix(1_700_000_000, 0).UTC()
	return sqlmock.NewRows([]string{
		"id", "workflow_event_id", "destination", "operation", "idempotency_key", "payload",
		"status", "attempt_count", "available_at", "lease_owner", "lease_expires_at", "last_error",
		"created_at", "updated_at", "dispatched_at",
	}).AddRow(
		uuid.New(), uuid.New(), models.WorkflowOutboxDestinationChat, models.WorkflowOutboxOperationApplyWorkflowEvent,
		"idem", models.JSONB("{}"), models.WorkflowOutboxStatusPending, 0, now,
		sql.NullString{}, sql.NullTime{}, sql.NullString{}, now, now, sql.NullTime{},
	)
}
