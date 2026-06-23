package service

import (
	"context"
	"database/sql"
	"log"
	"time"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"git.xsenth.com/neosenth/vihi-gig-service/pkg/errutil"
	natspkg "git.xsenth.com/neosenth/vihi-gig-service/pkg/nats"
	"github.com/google/uuid"
)

func (s *GigService) completeGigAndEmit(ctx context.Context, userID uuid.UUID, gig *models.Gig, order *models.GigOrder, conversationID uuid.UUID) (*models.Gig, error) {
	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin complete tx")
	}
	defer tx.Rollback()

	if err := s.gigRepo.MarkCompletedTx(ctx, tx, gig.ID); err != nil {
		if err == sql.ErrNoRows {
			return nil, errutil.ErrGigNotHired
		}
		return nil, errutil.WrapError(errutil.ErrInternal, "complete gig")
	}
	if err := s.orderRepo.CompleteByGigIDTx(ctx, tx, gig.ID, ""); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "complete order")
	}

	proID := ""
	if gig.HiredUserID.Valid {
		proID = gig.HiredUserID.UUID.String()
	}
	workflow, wfErr := s.workflowRepo.GetActiveHiredByGigID(ctx, gig.ID)
	if wfErr != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load workflow for completion")
	}
	if workflow == nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "active workflow required for completion")
	}
	quote, quoteErr := s.quoteRepo.GetByID(ctx, workflow.QuoteID)
	if quoteErr != nil || quote == nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load workflow quote for completion")
	}
	next := *workflow
	now := time.Now().UTC()
	next.State = models.WorkflowStateCompleted
	next.CompletedAt = makeNullTime(now)
	updatedWorkflow, updateErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, workflow.Version, &next)
	if updateErr != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "update workflow completion state")
	}
	if updatedWorkflow == nil {
		return nil, errutil.ErrWorkflowVersionConflict
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeWorkflowCompleted,
		ActorID:   userID,
		Workflow:  updatedWorkflow,
		Gig:       gig,
		Quote:     quote,
		Milestone: workflowMilestoneCard(updatedWorkflow, gig, quote, "Gig completed", "The gig is complete."),
		GigEvent: &natspkg.GigEventPayload{
			Event:          natspkg.EventCompleted,
			GigID:          gig.ID.String(),
			QuoteID:        workflow.QuoteID.String(),
			ConversationID: conversationID.String(),
			ClientID:       gig.ClientID.String(),
			ProID:          proID,
			GigTitle:       gig.Title,
		},
	}); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "enqueue workflow completion projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit complete tx")
	}

	gig.Status = models.GigStatusCompleted
	gig.CompletedAt = sql.NullTime{Time: time.Now(), Valid: true}
	log.Printf("[Gig] Gig %s completed by user %s", gig.ID, userID)
	_ = order
	return gig, nil
}

func (s *GigService) completeGigAndEmitForWorkflowAction(ctx context.Context, userID uuid.UUID, workflow *models.GigWorkflowInstance, gig *models.Gig, quote *models.Quote, paymentMethod gigv1.PaymentMethod) (*models.Gig, error) {
	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin complete tx")
	}
	defer tx.Rollback()

	if err := s.gigRepo.MarkCompletedTx(ctx, tx, gig.ID); err != nil {
		if err == sql.ErrNoRows {
			return nil, errutil.ErrGigNotHired
		}
		return nil, errutil.WrapError(errutil.ErrInternal, "complete gig")
	}
	// Pivot (celebrations escrow, clean cutover): the record-only payment_method
	// write is removed. ACCEPT_COMPLETION always releases escrow to the pro via
	// the payment saga; paymentMethod is now ignored.
	_ = paymentMethod
	if err := s.orderRepo.CompleteByGigIDTx(ctx, tx, gig.ID, ""); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "complete order")
	}

	proID := ""
	if gig.HiredUserID.Valid {
		proID = gig.HiredUserID.UUID.String()
	}

	next := *workflow
	now := time.Now().UTC()
	next.State = models.WorkflowStateCompleted
	next.CompletedAt = makeNullTime(now)
	updatedWorkflow, updateErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, workflow.Version, &next)
	if updateErr != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "update workflow completion state")
	}
	if updatedWorkflow == nil {
		return nil, errutil.ErrWorkflowVersionConflict
	}
	// Release the held escrow to the pro (net = service price, platform fee kept).
	// Enqueued in the same tx as the completed-state write; the dispatcher calls
	// InternalPaymentService.ReleaseEscrow idempotently.
	servicePrice := workflowEffectivePrice(gig, quote)
	bookingID := ""
	if order, orderErr := s.orderRepo.GetByGigID(ctx, gig.ID); orderErr == nil && order != nil {
		bookingID = order.ID.String()
	}
	if err := s.enqueuePaymentOutboxTx(ctx, tx, updatedWorkflow, userID, models.WorkflowOutboxOperationPaymentRelease, paymentOutboxPayload{
		BookingID:          bookingID,
		ServiceAmountMinor: servicePrice,
		PlatformFeeMinor:   s.platformFeeMinor(servicePrice),
		Currency:           quote.Currency,
	}); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "enqueue escrow release")
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeWorkflowCompleted,
		ActorID:   userID,
		Workflow:  updatedWorkflow,
		Gig:       gig,
		Quote:     quote,
		Milestone: workflowMilestoneCard(updatedWorkflow, gig, quote, "Gig completed", "The gig is complete."),
		GigEvent: &natspkg.GigEventPayload{
			Event:          natspkg.EventCompleted,
			GigID:          gig.ID.String(),
			QuoteID:        gig.HiredQuoteID.UUID.String(),
			ConversationID: workflow.ConversationID.String(),
			ClientID:       gig.ClientID.String(),
			ProID:          proID,
			GigTitle:       gig.Title,
		},
	}); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "enqueue workflow completion projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit complete tx")
	}

	gig.Status = models.GigStatusCompleted
	gig.CompletedAt = sql.NullTime{Time: time.Now(), Valid: true}
	log.Printf("[Gig] Gig %s completed by user %s", gig.ID, userID)
	return gig, nil
}

func (s *GigService) GetRatingByID(ctx context.Context, userID uuid.UUID, ratingID uuid.UUID) (*models.Rating, error) {
	rating, err := s.ratingRepo.GetByID(ctx, ratingID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get rating")
	}
	if rating == nil {
		return nil, errutil.ErrNotFound
	}
	gig, err := s.gigRepo.GetByID(ctx, rating.GigID.UUID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get gig")
	}
	if gig == nil {
		return nil, errutil.ErrNotFound
	}
	if userID != rating.RaterID && userID != rating.RatedUserID && userID != gig.ClientID && (!gig.HiredUserID.Valid || userID != gig.HiredUserID.UUID) {
		return nil, errutil.ErrForbidden
	}
	s.enrichRatingsForViewer(ctx, userID, []*models.Rating{rating})
	return rating, nil
}
