package service

import (
	"context"
	"time"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"git.xsenth.com/neosenth/vihi-gig-service/pkg/errutil"
	"github.com/google/uuid"
)

// CancelInFlightGigsForStaff terminates every non-terminal workflow as the
// pre-cutover sweep (§4.3). Invoked by admin-service before escrow goes live;
// there is no record-only fallback, so in-flight bookings must be cleared.
// Returns the number of workflows cancelled.
func (s *GigService) CancelInFlightGigsForStaff(ctx context.Context, reason string) (int64, error) {
	if s.workflowRepo == nil {
		return 0, errutil.ErrUnavailable
	}
	if reason == "" {
		reason = "account_cutover"
	}
	count, err := s.workflowRepo.CancelAllNonTerminal(ctx, reason)
	if err != nil {
		return 0, errutil.WrapError(errutil.ErrInternal, "cancel in-flight workflows")
	}
	return count, nil
}

// ResolveDisputeForStaff resolves a dispute_raised workflow: in favor of the pro
// -> completed (release escrow), or in favor of the client -> cancelled_by_client
// (refund the advance). Both money ops go through the payment saga outbox in the
// same tx as the state write. Invoked only via the admin path (staff actor).
func (s *GigService) ResolveDisputeForStaff(
	ctx context.Context,
	actorID uuid.UUID,
	gigID, workflowID uuid.UUID,
	resolveInFavorOfClient bool,
	reason string,
) (*gigv1.WorkflowSnapshot, *models.GigOrder, error) {
	if s.workflowRepo == nil {
		return nil, nil, errutil.ErrUnavailable
	}
	workflow, gig, quote, order, err := s.loadWorkflowContext(ctx, workflowID)
	if err != nil {
		return nil, nil, err
	}
	if workflow.GigID != gigID {
		return nil, nil, errutil.ErrInvalidInput
	}
	if workflow.State != models.WorkflowStateDisputeRaised {
		return nil, nil, errutil.ErrInvalidWorkflowTransition
	}

	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "begin resolve dispute tx")
	}
	defer tx.Rollback()

	bookingID := ""
	if order != nil {
		bookingID = order.ID.String()
	}
	servicePrice := workflowEffectivePrice(gig, quote)
	next := *workflow
	now := time.Now().UTC()

	if resolveInFavorOfClient {
		// Client wins: cancel + refund the held advance.
		next.State = models.WorkflowStateCancelledByClient
		next.CancelledAt = makeNullTime(now)
		next.CancellationReason = makeNullString(firstNonEmpty(reason, "Dispute resolved for client"))
		updated, updErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, workflow.Version, &next)
		if updErr != nil {
			return nil, nil, errutil.WrapError(errutil.ErrInternal, "resolve dispute (refund) state")
		}
		if updated == nil {
			return nil, nil, errutil.ErrWorkflowVersionConflict
		}
		if s.orderRepo != nil {
			if err := s.orderRepo.CloseByGigIDTx(ctx, tx, gigID, models.OrderStatusCancelledByClient); err != nil {
				return nil, nil, errutil.WrapError(errutil.ErrInternal, "close order on dispute refund")
			}
		}
		if workflowHasHeldEscrow(updated) {
			if err := s.enqueuePaymentOutboxTx(ctx, tx, updated, actorID, models.WorkflowOutboxOperationPaymentRefund, paymentOutboxPayload{
				BookingID: bookingID,
				Reason:    firstNonEmpty(reason, "Dispute resolved for client"),
			}); err != nil {
				return nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue dispute refund")
			}
		}
		if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
			EventType: workflowEventTypeCancelledByClient,
			ActorID:   actorID,
			Workflow:  updated,
			Gig:       gig,
			Quote:     quote,
			Milestone: workflowMilestoneCard(updated, gig, quote, "Dispute resolved", "The dispute was resolved and the advance refunded."),
		}); err != nil {
			return nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue dispute refund projection")
		}
		if err := tx.Commit(); err != nil {
			return nil, nil, errutil.WrapError(errutil.ErrInternal, "commit resolve dispute (refund)")
		}
		order, _ = s.orderRepo.GetByGigID(ctx, gigID)
		return s.workflowSnapshotForViewer(ctx, actorID, updated, gig, quote), order, nil
	}

	// Pro wins: complete + release escrow.
	if err := s.gigRepo.MarkCompletedTx(ctx, tx, gig.ID); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "complete gig on dispute resolve")
	}
	if s.orderRepo != nil {
		if err := s.orderRepo.CompleteByGigIDTx(ctx, tx, gig.ID, ""); err != nil {
			return nil, nil, errutil.WrapError(errutil.ErrInternal, "complete order on dispute resolve")
		}
	}
	next.State = models.WorkflowStateCompleted
	next.CompletedAt = makeNullTime(now)
	updated, updErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, workflow.Version, &next)
	if updErr != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "resolve dispute (release) state")
	}
	if updated == nil {
		return nil, nil, errutil.ErrWorkflowVersionConflict
	}
	if err := s.enqueuePaymentOutboxTx(ctx, tx, updated, actorID, models.WorkflowOutboxOperationPaymentRelease, paymentOutboxPayload{
		BookingID:          bookingID,
		ServiceAmountMinor: servicePrice,
		PlatformFeeMinor:   s.platformFeeMinor(servicePrice),
		Currency:           quote.Currency,
	}); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue dispute release")
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeWorkflowCompleted,
		ActorID:   actorID,
		Workflow:  updated,
		Gig:       gig,
		Quote:     quote,
		Milestone: workflowMilestoneCard(updated, gig, quote, "Dispute resolved", "The dispute was resolved and the gig completed."),
	}); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue dispute release projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "commit resolve dispute (release)")
	}
	order, _ = s.orderRepo.GetByGigID(ctx, gigID)
	return s.workflowSnapshotForViewer(ctx, actorID, updated, gig, quote), order, nil
}
