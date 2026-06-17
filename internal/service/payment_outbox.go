package service

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// paymentOutboxPayload is the self-contained instruction the payment-saga
// dispatcher (dispatchPaymentOutboxEvent) decodes to call the
// InternalPaymentService. All amounts are minor units; refs are opaque. It is
// the gig->payment leg of the saga: enqueued in the SAME tx as the workflow
// write, dispatched at-least-once with the outbox idempotency key as the money
// idempotency key.
type paymentOutboxPayload struct {
	Operation          string `json:"operation"`
	IdempotencyKey     string `json:"idempotency_key"`
	WorkflowInstanceID string `json:"workflow_instance_id"`
	GigID              string `json:"gig_id"`
	BookingID          string `json:"booking_id"` // gig_orders.id
	PayerID            string `json:"payer_id"`
	PayeeID            string `json:"payee_id"`
	ServiceAmountMinor int64  `json:"service_amount_minor"`
	PlatformFeeMinor   int64  `json:"platform_fee_minor"`
	RefundAmountMinor  int64  `json:"refund_amount_minor"` // 0 = full refund
	Currency           string `json:"currency"`
	Reason             string `json:"reason"`
	// Confirm leg (payment_confirm): the opaque advance intent ref to capture +
	// the hosted-checkout return token the client came back with. The mock ignores
	// the token; a real PSP verifies it server-side before capturing the hold.
	PaymentIntentID     string `json:"payment_intent_id"`
	CheckoutReturnToken string `json:"checkout_return_token"`
}

// enqueuePaymentOutboxTx writes one payment-saga outbox row in the caller's tx.
// It mirrors the price-proposal / lifecycle outbox pattern: a workflow event row
// anchors the outbox row so replay/repair tooling treats it uniformly. The
// idempotency key (workflow.ID + version + operation) is also the money
// idempotency key — repeated dispatch of the same instruction is a no-op on the
// payment side.
func (s *GigService) enqueuePaymentOutboxTx(
	ctx context.Context,
	tx *sqlx.Tx,
	workflow *models.GigWorkflowInstance,
	actorID uuid.UUID,
	operation string,
	payload paymentOutboxPayload,
) error {
	if tx == nil || s.workflowEventRepo == nil || s.outboxRepo == nil {
		return nil
	}
	if workflow == nil {
		return fmt.Errorf("payment outbox requires a workflow")
	}
	operation = strings.TrimSpace(operation)
	if operation == "" {
		return fmt.Errorf("payment outbox operation is required")
	}
	// Idempotency key doubles as the money idempotency key: stable per
	// (workflow, version, operation) so an at-least-once dispatch never moves
	// money twice.
	idemKey := fmt.Sprintf("payment:%s:v%d:%s", workflow.ID, workflow.Version, operation)
	payload.Operation = operation
	payload.IdempotencyKey = idemKey
	payload.WorkflowInstanceID = workflow.ID.String()
	if strings.TrimSpace(payload.GigID) == "" {
		payload.GigID = workflow.GigID.String()
	}
	if strings.TrimSpace(payload.PayerID) == "" {
		payload.PayerID = workflow.ClientID.String()
	}
	if strings.TrimSpace(payload.PayeeID) == "" {
		payload.PayeeID = workflow.ProID.String()
	}
	if strings.TrimSpace(payload.Currency) == "" && s.cfg != nil {
		payload.Currency = s.cfg.PaymentService.Currency
	}

	eventPayload, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal payment outbox payload: %w", err)
	}
	event, err := s.workflowEventRepo.CreateTx(ctx, tx, &models.GigWorkflowEvent{
		WorkflowInstanceID: uuid.NullUUID{UUID: workflow.ID, Valid: true},
		GigID:              workflow.GigID,
		QuoteID:            uuid.NullUUID{UUID: workflow.QuoteID, Valid: true},
		ConversationID:     uuid.NullUUID{UUID: workflow.ConversationID, Valid: true},
		EventType:          "workflow.payment_" + operation,
		WorkflowVersion:    workflow.Version,
		WorkflowState:      workflow.State,
		ActorID:            actorID,
		Payload:            models.JSONB(eventPayload),
	})
	if err != nil {
		return err
	}
	if _, err := s.outboxRepo.EnqueueTx(ctx, tx, &models.GigOutboxEvent{
		WorkflowEventID: event.ID,
		Destination:     models.WorkflowOutboxDestinationPayment,
		Operation:       operation,
		IdempotencyKey:  idemKey,
		Payload:         models.JSONB(eventPayload),
	}); err != nil {
		return err
	}
	return nil
}

// workflowHasHeldEscrow reports whether the workflow's escrow mirror indicates
// funds are currently in escrow (pending, held, or released-but-not-yet-paid-out
// — i.e. money that must be refunded on a cancel before reaching a terminal
// cancelled state). paid_out/refunded/failed are excluded: nothing to refund.
func workflowHasHeldEscrow(workflow *models.GigWorkflowInstance) bool {
	if workflow == nil || !workflow.EscrowStatus.Valid {
		return false
	}
	switch workflow.EscrowStatus.String {
	case models.EscrowStatusPending, models.EscrowStatusHeld, models.EscrowStatusReleased:
		return true
	default:
		return false
	}
}
