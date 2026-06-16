package service

import (
	"context"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"git.xsenth.com/neosenth/vihi-gig-service/pkg/errutil"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// Payment InternalEvent types (the payment->gig leg of the saga). Mirror the
// provider-agnostic event names published by payment-service on the
// vihi.payment.events subject (§2.5).
const (
	PaymentEventEscrowHeld      = "EscrowHeld"
	PaymentEventEscrowReleased  = "EscrowReleased"
	PaymentEventPayoutCompleted = "PayoutCompleted"
	PaymentEventRefundCompleted = "RefundCompleted"
	PaymentEventPaymentFailed   = "PaymentFailed"
)

// EscrowEvent is the gig-side, transport-agnostic view of a payment-service
// InternalEvent. The consumer decodes the NATS payload into this and calls
// ApplyEscrowEvent; keeping the apply logic here (not in the consumer) makes it
// unit-testable without NATS.
type EscrowEvent struct {
	Type               string
	EventID            string
	WorkflowInstanceID string
	PaymentIntentID    string
	ProviderRef        string
	NewStatus          string
	FailureReason      string
}

// ApplyEscrowEvent applies one payment InternalEvent to the workflow, exactly
// once (EventID dedupe) and safely under concurrency (optimistic version CAS). A
// late/duplicate event is neither double-applied (dedupe + state guard) nor
// dropped (claimed in the same tx as the effect, so a rolled-back effect frees
// the claim). Returns (applied, error): applied=false means a no-op (duplicate
// or stale event), which the consumer should still Ack.
func (s *GigService) ApplyEscrowEvent(ctx context.Context, evt EscrowEvent) (bool, error) {
	if s.workflowRepo == nil {
		return false, errutil.ErrUnavailable
	}
	eventID := strings.TrimSpace(evt.EventID)
	if eventID == "" {
		return false, errutil.WrapError(errutil.ErrInvalidInput, "payment event missing event_id")
	}
	workflowID, err := uuid.Parse(strings.TrimSpace(evt.WorkflowInstanceID))
	if err != nil || workflowID == uuid.Nil {
		return false, errutil.WrapError(errutil.ErrInvalidInput, "payment event missing workflow_instance_id")
	}

	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return false, errutil.WrapError(errutil.ErrInternal, "begin payment event tx")
	}
	defer tx.Rollback()

	// Dedupe first: only the winner of the unique insert applies the effect.
	claimed, err := s.workflowRepo.ClaimPaymentEventTx(ctx, tx, eventID, evt.Type)
	if err != nil {
		return false, errutil.WrapError(errutil.ErrInternal, "claim payment event")
	}
	if !claimed {
		// Already processed: commit the (empty) tx so we do not retry forever.
		if err := tx.Commit(); err != nil {
			return false, errutil.WrapError(errutil.ErrInternal, "commit duplicate payment event")
		}
		return false, nil
	}

	workflow, err := s.workflowRepo.GetByID(ctx, workflowID)
	if err != nil {
		return false, errutil.WrapError(errutil.ErrInternal, "load workflow for payment event")
	}
	if workflow == nil {
		// Unknown workflow: claim it as processed so a perpetually-undeliverable
		// event does not block the stream; commit the dedupe row only.
		if err := tx.Commit(); err != nil {
			return false, errutil.WrapError(errutil.ErrInternal, "commit orphan payment event")
		}
		return false, nil
	}

	applied := false
	switch evt.Type {
	case PaymentEventEscrowHeld:
		// The advance is confirmed held: advance awaiting_advance_payment ->
		// awaiting_pro_start and re-render the ribbon. The state guard makes a
		// duplicate held (after the transition) a no-op.
		if workflow.State == models.WorkflowStateAwaitingAdvancePayment {
			gig, quote, loadErr := s.loadGigQuoteForWorkflow(ctx, workflow)
			if loadErr != nil {
				return false, loadErr
			}
			next := *workflow
			next.State = models.WorkflowStateAwaitingProStart
			next.EscrowStatus = makeNullString(models.EscrowStatusHeld)
			next.AdvancePaidAt = makeNullTime(time.Now().UTC())
			if id := parseOptionalUUID(evt.PaymentIntentID); id.Valid {
				next.AdvancePaymentID = id
			}
			updated, updErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, workflow.Version, &next)
			if updErr != nil {
				return false, errutil.WrapError(errutil.ErrInternal, "apply escrow held state")
			}
			if updated == nil {
				// Version moved under us; the claim is rolled back with the tx so a
				// redelivery reprocesses cleanly.
				return false, errutil.ErrWorkflowVersionConflict
			}
			milestone := workflowMilestoneCard(updated, gig, quote, "Advance paid", "The advance is secured in escrow. The pro can start the work.")
			if milestone != nil {
				milestone.WorkflowEventType = workflowEventTypeEscrowHeld
			}
			if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
				EventType: workflowEventTypeEscrowHeld,
				ActorID:   updated.ClientID,
				Workflow:  updated,
				Gig:       gig,
				Quote:     quote,
				Milestone: milestone,
			}); err != nil {
				return false, errutil.WrapError(errutil.ErrInternal, "enqueue escrow held projection")
			}
			applied = true
		}
	case PaymentEventEscrowReleased:
		applied, err = s.finalizeEscrowStatusTx(ctx, tx, workflow, models.EscrowStatusReleased)
		if err != nil {
			return false, err
		}
	case PaymentEventPayoutCompleted:
		applied, err = s.finalizeEscrowStatusTx(ctx, tx, workflow, models.EscrowStatusPaidOut)
		if err != nil {
			return false, err
		}
	case PaymentEventRefundCompleted:
		applied, err = s.finalizeEscrowStatusTx(ctx, tx, workflow, models.EscrowStatusRefunded)
		if err != nil {
			return false, err
		}
	case PaymentEventPaymentFailed:
		// The advance attempt failed: stay in awaiting_advance_payment, surface a
		// retry by flipping escrow_status to failed.
		applied, err = s.finalizeEscrowStatusTx(ctx, tx, workflow, models.EscrowStatusFailed)
		if err != nil {
			return false, err
		}
	default:
		// Unknown event type: claimed (so it is not redelivered forever) but no
		// effect.
	}

	if err := tx.Commit(); err != nil {
		return false, errutil.WrapError(errutil.ErrInternal, "commit payment event")
	}
	return applied, nil
}

// finalizeEscrowStatusTx stamps the escrow_status mirror without bumping the
// version (a money finalization is informational; it must not invalidate client
// snapshots or break optimistic CAS on concurrent participant actions). No-op
// when the status is already at the target.
func (s *GigService) finalizeEscrowStatusTx(ctx context.Context, tx *sqlx.Tx, workflow *models.GigWorkflowInstance, status string) (bool, error) {
	if workflow.EscrowStatus.Valid && workflow.EscrowStatus.String == status {
		return false, nil
	}
	if err := s.workflowRepo.FinalizeEscrowStatusTx(ctx, tx, workflow.ID, status); err != nil {
		return false, errutil.WrapError(errutil.ErrInternal, "finalize escrow status")
	}
	return true, nil
}

func (s *GigService) loadGigQuoteForWorkflow(ctx context.Context, workflow *models.GigWorkflowInstance) (*models.Gig, *models.Quote, error) {
	gig, err := s.gigRepo.GetByID(ctx, workflow.GigID)
	if err != nil || gig == nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "load gig for payment event")
	}
	quote, err := s.quoteRepo.GetByID(ctx, workflow.QuoteID)
	if err != nil || quote == nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "load quote for payment event")
	}
	return gig, quote, nil
}

func parseOptionalUUID(raw string) uuid.NullUUID {
	if id, err := uuid.Parse(strings.TrimSpace(raw)); err == nil && id != uuid.Nil {
		return uuid.NullUUID{UUID: id, Valid: true}
	}
	return uuid.NullUUID{}
}
