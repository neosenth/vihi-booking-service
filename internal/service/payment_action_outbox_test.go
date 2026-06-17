package service

import (
	"context"
	"regexp"
	"testing"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	sqlmock "github.com/DATA-DOG/go-sqlmock"
	"github.com/google/uuid"
)

// --- Invariant #2: PAY_ADVANCE enqueues a payment outbox row, no sync transition

// §2.9 #4 / §4.1: PAY_ADVANCE must NOT synchronously transition the workflow.
// After handling it the state is still awaiting_advance_payment (escrow_status is
// stamped 'pending'), and a "payment" outbox row (operation
// payment_create_intent) is enqueued in the same tx. The real transition to
// awaiting_pro_start only happens later via the EscrowHeld consumer.
//
// paymentClient is nil so CreateAdvanceIntent is skipped — the invariant under
// test is the local DB effect (no transition + outbox row), independent of the
// rail RPC.
func TestPayAdvance_NoSyncTransition_EnqueuesPaymentOutbox(t *testing.T) {
	svc, mock, cleanup := newSqlmockGigService(t)
	defer cleanup()
	ids := newPivotTestIDs()
	orderID := uuid.New()

	wf := baseWorkflow(ids, models.WorkflowStateAwaitingAdvancePayment, 4)
	// After the pay-advance tx: SAME state, escrow_status=pending, version+1.
	after := *wf
	after.Version = 5
	after.EscrowStatus = makeNullString(models.EscrowStatusPending)

	// requireActiveHiredWorkflowAction -> loadWorkflowContext: workflow, gig, quote, order.
	mock.ExpectQuery(regexp.QuoteMeta("FROM gig_workflow_instances")).
		WithArgs(ids.workflowID).
		WillReturnRows(workflowRow(wf))
	mock.ExpectQuery(regexp.QuoteMeta("FROM gigs WHERE id = $1")).
		WithArgs(ids.gigID).
		WillReturnRows(gigRow(ids))
	mock.ExpectQuery(regexp.QuoteMeta("FROM quotes WHERE id = $1")).
		WithArgs(ids.quoteID).
		WillReturnRows(quoteRow(ids, 1000))
	mock.ExpectQuery(regexp.QuoteMeta("FROM gig_orders WHERE gig_id = $1")).
		WithArgs(ids.gigID).
		WillReturnRows(orderRow(ids, orderID))
	// GetActiveHiredByGigID (the active-hired guard).
	mock.ExpectQuery(regexp.QuoteMeta("state IN (")).
		WithArgs(ids.gigID).
		WillReturnRows(workflowRow(wf))

	mock.ExpectBegin()
	// UpdateStateTx: state arg ($2) is STILL awaiting_advance_payment (no transition),
	// CAS on version ($13 = 4).
	mock.ExpectQuery(regexp.QuoteMeta("UPDATE gig_workflow_instances")).
		WithArgs(
			ids.workflowID,                          // $1 id
			models.WorkflowStateAwaitingAdvancePayment, // $2 state (UNCHANGED)
			sqlmock.AnyArg(),                        // $3 completion_summary
			sqlmock.AnyArg(),                        // $4 started_at
			sqlmock.AnyArg(),                        // $5 completion_requested_at
			sqlmock.AnyArg(),                        // $6 completed_at
			sqlmock.AnyArg(),                        // $7 client_review_submitted_at
			sqlmock.AnyArg(),                        // $8 pro_review_submitted_at
			sqlmock.AnyArg(),                        // $9 cancelled_at
			sqlmock.AnyArg(),                        // $10 cancellation_requested_at
			sqlmock.AnyArg(),                        // $11 cancellation_requested_by
			sqlmock.AnyArg(),                        // $12 cancellation_reason
			int64(4),                                // $13 expectedVersion (CAS)
			sqlmock.AnyArg(),                        // $14 completion_code
			sqlmock.AnyArg(),                        // $15 completion_code_attempts
			sqlmock.AnyArg(),                        // $16 completion_code_locked_at
			sqlmock.AnyArg(),                        // $17 not_paid_reported_at
			sqlmock.AnyArg(),                        // $18 not_paid_reason
			sqlmock.AnyArg(),                        // $19 completion_proof_urls
			sqlmock.AnyArg(),                        // $20 start_reminder_sent_at
			sqlmock.AnyArg(),                        // $21 proposed_price
			sqlmock.AnyArg(),                        // $22 proposed_price_by
			sqlmock.AnyArg(),                        // $23 proposed_price_at
			sqlmock.AnyArg(),                        // $24 payment_method
			sqlmock.AnyArg(),                        // $25 completion_code_cooldown_until
			sqlmock.AnyArg(),                        // $26 advance_payment_id
			models.EscrowStatusPending,              // $27 escrow_status (stamped pending)
			sqlmock.AnyArg(),                        // $28 advance_paid_at
		).
		WillReturnRows(workflowRow(&after))
	// Payment-saga outbox: workflow event + outbox row with destination='payment'.
	mock.ExpectQuery(regexp.QuoteMeta("INSERT INTO gig_workflow_events")).
		WillReturnRows(workflowEventReturnRow(ids))
	mock.ExpectQuery(regexp.QuoteMeta("INSERT INTO gig_outbox_events")).
		WithArgs(
			sqlmock.AnyArg(), // id
			sqlmock.AnyArg(), // workflow_event_id
			models.WorkflowOutboxDestinationPayment,        // destination = "payment"
			models.WorkflowOutboxOperationPaymentCreateIntent, // operation
			sqlmock.AnyArg(), // idempotency_key
			sqlmock.AnyArg(), // payload
			sqlmock.AnyArg(), // status
			sqlmock.AnyArg(), // attempt_count
			sqlmock.AnyArg(), // available_at
			sqlmock.AnyArg(), // lease_owner
			sqlmock.AnyArg(), // lease_expires_at
			sqlmock.AnyArg(), // last_error
		).
		WillReturnRows(paymentOutboxReturnRow())
	mock.ExpectCommit()
	// payAdvanceForWorkflowAction reloads the order after commit.
	mock.ExpectQuery(regexp.QuoteMeta("FROM gig_orders WHERE gig_id = $1")).
		WithArgs(ids.gigID).
		WillReturnRows(orderRow(ids, orderID))

	snapshot, _, _, _, _, payResult, err := svc.ExecuteWorkflowAction(
		context.Background(),
		ids.clientID, ids.workflowID, ids.gigID, ids.quoteID,
		gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_PAY_ADVANCE,
		4, "", false, "", nil, 0,
		gigv1.PaymentMethod_PAYMENT_METHOD_UNSPECIFIED,
		"",
	)
	if err != nil {
		t.Fatalf("PAY_ADVANCE ExecuteWorkflowAction error = %v", err)
	}
	if payResult == nil {
		t.Fatal("expected a payment result for PAY_ADVANCE")
	}
	// The returned snapshot must still be in awaiting_advance_payment (NO sync
	// transition to awaiting_pro_start).
	if snapshot == nil || snapshot.GetRibbonItem() == nil {
		t.Fatal("expected a workflow snapshot with a ribbon item")
	}
	if got := snapshot.GetRibbonItem().GetWorkflowState(); got != gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_AWAITING_ADVANCE_PAYMENT {
		t.Fatalf("PAY_ADVANCE must not transition synchronously; got state %v", got)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet SQL expectations: %v", err)
	}
}

// --- Invariant #4: ACCEPT_COMPLETION releases escrow, no record-only payment_method

// §4.1: ACCEPT_COMPLETION always releases the held escrow to the pro — it enqueues
// a payment outbox row (operation payment_release, destination 'payment') in the
// same tx as the completed-state write, and the record-only payment_method write
// is removed (the order is completed with an empty payment_method, and no escrow
// release should depend on the proto PaymentMethod arg).
func TestAcceptCompletion_ReleasesEscrow_NoRecordOnlyPaymentMethod(t *testing.T) {
	svc, mock, cleanup := newSqlmockGigService(t)
	defer cleanup()
	ids := newPivotTestIDs()
	orderID := uuid.New()

	wf := baseWorkflow(ids, models.WorkflowStateCompletionRequested, 7)
	wf.EscrowStatus = makeNullString(models.EscrowStatusHeld)
	completed := *wf
	completed.State = models.WorkflowStateCompleted
	completed.Version = 8

	// requireActiveHiredWorkflowAction -> loadWorkflowContext: workflow, gig, quote, order.
	mock.ExpectQuery(regexp.QuoteMeta("FROM gig_workflow_instances")).
		WithArgs(ids.workflowID).
		WillReturnRows(workflowRow(wf))
	mock.ExpectQuery(regexp.QuoteMeta("FROM gigs WHERE id = $1")).
		WithArgs(ids.gigID).
		WillReturnRows(gigRow(ids))
	mock.ExpectQuery(regexp.QuoteMeta("FROM quotes WHERE id = $1")).
		WithArgs(ids.quoteID).
		WillReturnRows(quoteRow(ids, 1000))
	mock.ExpectQuery(regexp.QuoteMeta("FROM gig_orders WHERE gig_id = $1")).
		WithArgs(ids.gigID).
		WillReturnRows(orderRow(ids, orderID))
	mock.ExpectQuery(regexp.QuoteMeta("state IN (")).
		WithArgs(ids.gigID).
		WillReturnRows(workflowRow(wf))

	// completeGigAndEmitForWorkflowAction:
	mock.ExpectBegin()
	// MarkCompletedTx (gigs)
	mock.ExpectExec(regexp.QuoteMeta("UPDATE gigs")).
		WillReturnResult(sqlmock.NewResult(0, 1))
	// CompleteByGigIDTx (gig_orders) — record-only payment_method removed, so the
	// order is completed with an EMPTY payment_method ($4 = "") even though the
	// caller passed proto CASH. Args: gig_id, completed, active, payment_method.
	mock.ExpectExec(regexp.QuoteMeta("UPDATE gig_orders")).
		WithArgs(ids.gigID, models.OrderStatusCompleted, models.OrderStatusActive, "").
		WillReturnResult(sqlmock.NewResult(0, 1))
	// UpdateStateTx -> completed (state arg $2 = completed, CAS version $13 = 7).
	mock.ExpectQuery(regexp.QuoteMeta("UPDATE gig_workflow_instances")).
		WillReturnRows(workflowRow(&completed))
	// Reload order for the booking id used on the release payload.
	mock.ExpectQuery(regexp.QuoteMeta("FROM gig_orders WHERE gig_id = $1")).
		WithArgs(ids.gigID).
		WillReturnRows(orderRow(ids, orderID))
	// ReleaseEscrow payment-saga outbox: workflow event + outbox row (destination
	// 'payment', operation payment_release).
	mock.ExpectQuery(regexp.QuoteMeta("INSERT INTO gig_workflow_events")).
		WillReturnRows(workflowEventReturnRow(ids))
	mock.ExpectQuery(regexp.QuoteMeta("INSERT INTO gig_outbox_events")).
		WithArgs(
			sqlmock.AnyArg(),
			sqlmock.AnyArg(),
			models.WorkflowOutboxDestinationPayment,   // destination = "payment"
			models.WorkflowOutboxOperationPaymentRelease, // operation
			sqlmock.AnyArg(),
			sqlmock.AnyArg(),
			sqlmock.AnyArg(),
			sqlmock.AnyArg(),
			sqlmock.AnyArg(),
			sqlmock.AnyArg(),
			sqlmock.AnyArg(),
			sqlmock.AnyArg(),
		).
		WillReturnRows(paymentOutboxReturnRow())
	// Completion projection: workflow event + chat outbox + a NATS gig-event outbox
	// (completeGigAndEmitForWorkflowAction attaches a GigEvent).
	mock.ExpectQuery(regexp.QuoteMeta("INSERT INTO gig_workflow_events")).
		WillReturnRows(workflowEventReturnRow(ids))
	mock.ExpectQuery(regexp.QuoteMeta("INSERT INTO gig_outbox_events")).
		WillReturnRows(outboxReturnRow())
	mock.ExpectQuery(regexp.QuoteMeta("INSERT INTO gig_outbox_events")).
		WillReturnRows(outboxReturnRow())
	mock.ExpectCommit()

	// After completeGig, ExecuteWorkflowAction reloads the full workflow context
	// for the returned snapshot.
	mock.ExpectQuery(regexp.QuoteMeta("FROM gig_workflow_instances")).
		WithArgs(ids.workflowID).
		WillReturnRows(workflowRow(&completed))
	mock.ExpectQuery(regexp.QuoteMeta("FROM gigs WHERE id = $1")).
		WithArgs(ids.gigID).
		WillReturnRows(gigRow(ids))
	mock.ExpectQuery(regexp.QuoteMeta("FROM quotes WHERE id = $1")).
		WithArgs(ids.quoteID).
		WillReturnRows(quoteRow(ids, 1000))
	mock.ExpectQuery(regexp.QuoteMeta("FROM gig_orders WHERE gig_id = $1")).
		WithArgs(ids.gigID).
		WillReturnRows(orderRow(ids, orderID))

	// Pass CASH as the proto payment method to prove it is ignored (no record-only
	// branch): the order is still completed with an empty payment_method and escrow
	// is released regardless.
	_, _, _, _, _, _, err := svc.ExecuteWorkflowAction(
		context.Background(),
		ids.clientID, ids.workflowID, ids.gigID, ids.quoteID,
		gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_ACCEPT_COMPLETION,
		7, "", false, "", nil, 0,
		gigv1.PaymentMethod_PAYMENT_METHOD_CASH,
		"",
	)
	if err != nil {
		t.Fatalf("ACCEPT_COMPLETION ExecuteWorkflowAction error = %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet SQL expectations: %v", err)
	}
}

// --- Phase 2: PAY_ADVANCE w/ checkout_return_token confirms (no sync transition)

// §2.8/§4.1: when the client returns from the hosted checkout, the controller
// re-submits PAY_ADVANCE WITH a checkout_return_token. That second leg must NOT
// transition synchronously either — it enqueues a payment_confirm saga row (the
// gig->payment ConfirmEscrow leg) in the same tx, bumps the version (CAS), and
// leaves the state at awaiting_advance_payment. EscrowHeld -> awaiting_pro_start
// still arrives only via the NATS consumer.
func TestPayAdvance_Confirm_EnqueuesConfirmOutbox_NoSyncTransition(t *testing.T) {
	svc, mock, cleanup := newSqlmockGigService(t)
	defer cleanup()
	ids := newPivotTestIDs()
	orderID := uuid.New()
	advanceID := uuid.New()

	wf := baseWorkflow(ids, models.WorkflowStateAwaitingAdvancePayment, 5)
	// Phase 1 already ran: escrow pending + the advance intent ref recorded.
	wf.EscrowStatus = makeNullString(models.EscrowStatusPending)
	wf.AdvancePaymentID = uuid.NullUUID{UUID: advanceID, Valid: true}
	after := *wf
	after.Version = 6

	mock.ExpectQuery(regexp.QuoteMeta("FROM gig_workflow_instances")).
		WithArgs(ids.workflowID).
		WillReturnRows(workflowRow(wf))
	mock.ExpectQuery(regexp.QuoteMeta("FROM gigs WHERE id = $1")).
		WithArgs(ids.gigID).
		WillReturnRows(gigRow(ids))
	mock.ExpectQuery(regexp.QuoteMeta("FROM quotes WHERE id = $1")).
		WithArgs(ids.quoteID).
		WillReturnRows(quoteRow(ids, 1000))
	mock.ExpectQuery(regexp.QuoteMeta("FROM gig_orders WHERE gig_id = $1")).
		WithArgs(ids.gigID).
		WillReturnRows(orderRow(ids, orderID))
	mock.ExpectQuery(regexp.QuoteMeta("state IN (")).
		WithArgs(ids.gigID).
		WillReturnRows(workflowRow(wf))

	mock.ExpectBegin()
	// UpdateStateTx: state UNCHANGED, escrow still pending, CAS on version 5.
	mock.ExpectQuery(regexp.QuoteMeta("UPDATE gig_workflow_instances")).
		WithArgs(
			ids.workflowID,                             // $1 id
			models.WorkflowStateAwaitingAdvancePayment, // $2 state (UNCHANGED)
			sqlmock.AnyArg(),                           // $3 completion_summary
			sqlmock.AnyArg(),                           // $4 started_at
			sqlmock.AnyArg(),                           // $5 completion_requested_at
			sqlmock.AnyArg(),                           // $6 completed_at
			sqlmock.AnyArg(),                           // $7 client_review_submitted_at
			sqlmock.AnyArg(),                           // $8 pro_review_submitted_at
			sqlmock.AnyArg(),                           // $9 cancelled_at
			sqlmock.AnyArg(),                           // $10 cancellation_requested_at
			sqlmock.AnyArg(),                           // $11 cancellation_requested_by
			sqlmock.AnyArg(),                           // $12 cancellation_reason
			int64(5),                                   // $13 expectedVersion (CAS)
			sqlmock.AnyArg(),                           // $14 completion_code
			sqlmock.AnyArg(),                           // $15 completion_code_attempts
			sqlmock.AnyArg(),                           // $16 completion_code_locked_at
			sqlmock.AnyArg(),                           // $17 not_paid_reported_at
			sqlmock.AnyArg(),                           // $18 not_paid_reason
			sqlmock.AnyArg(),                           // $19 completion_proof_urls
			sqlmock.AnyArg(),                           // $20 start_reminder_sent_at
			sqlmock.AnyArg(),                           // $21 proposed_price
			sqlmock.AnyArg(),                           // $22 proposed_price_by
			sqlmock.AnyArg(),                           // $23 proposed_price_at
			sqlmock.AnyArg(),                           // $24 payment_method
			sqlmock.AnyArg(),                           // $25 completion_code_cooldown_until
			advanceID,                                  // $26 advance_payment_id (unchanged)
			models.EscrowStatusPending,                 // $27 escrow_status (still pending)
			sqlmock.AnyArg(),                           // $28 advance_paid_at
		).
		WillReturnRows(workflowRow(&after))
	// payment_confirm saga: workflow event + outbox row (destination 'payment').
	mock.ExpectQuery(regexp.QuoteMeta("INSERT INTO gig_workflow_events")).
		WillReturnRows(workflowEventReturnRow(ids))
	mock.ExpectQuery(regexp.QuoteMeta("INSERT INTO gig_outbox_events")).
		WithArgs(
			sqlmock.AnyArg(), // id
			sqlmock.AnyArg(), // workflow_event_id
			models.WorkflowOutboxDestinationPayment,  // destination = "payment"
			models.WorkflowOutboxOperationPaymentConfirm, // operation
			sqlmock.AnyArg(), // idempotency_key
			sqlmock.AnyArg(), // payload
			sqlmock.AnyArg(), // status
			sqlmock.AnyArg(), // attempt_count
			sqlmock.AnyArg(), // available_at
			sqlmock.AnyArg(), // lease_owner
			sqlmock.AnyArg(), // lease_expires_at
			sqlmock.AnyArg(), // last_error
		).
		WillReturnRows(paymentOutboxReturnRow())
	mock.ExpectCommit()
	mock.ExpectQuery(regexp.QuoteMeta("FROM gig_orders WHERE gig_id = $1")).
		WithArgs(ids.gigID).
		WillReturnRows(orderRow(ids, orderID))

	snapshot, _, _, _, _, payResult, err := svc.ExecuteWorkflowAction(
		context.Background(),
		ids.clientID, ids.workflowID, ids.gigID, ids.quoteID,
		gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_PAY_ADVANCE,
		5, "", false, "", nil, 0,
		gigv1.PaymentMethod_PAYMENT_METHOD_UNSPECIFIED,
		"mock-return-token",
	)
	if err != nil {
		t.Fatalf("PAY_ADVANCE confirm ExecuteWorkflowAction error = %v", err)
	}
	if payResult == nil || payResult.PaymentIntentID != advanceID.String() {
		t.Fatalf("expected payment result carrying the advance intent ref %s; got %+v", advanceID, payResult)
	}
	if snapshot == nil || snapshot.GetRibbonItem() == nil {
		t.Fatal("expected a workflow snapshot with a ribbon item")
	}
	if got := snapshot.GetRibbonItem().GetWorkflowState(); got != gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_AWAITING_ADVANCE_PAYMENT {
		t.Fatalf("PAY_ADVANCE confirm must not transition synchronously; got state %v", got)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet SQL expectations: %v", err)
	}
}

func paymentOutboxReturnRow() *sqlmock.Rows {
	return outboxReturnRow()
}
