package service

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"fmt"
	"log"
	"sort"
	"strings"
	"time"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/client"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"git.xsenth.com/neosenth/vihi-gig-service/pkg/errutil"
	"github.com/google/uuid"
)

func (s *GigService) ListWorkflowItemsForConversation(ctx context.Context, userID, conversationID uuid.UUID) ([]*gigv1.WorkflowRibbonItem, error) {
	workflows, err := s.workflowRepo.ListActiveByConversation(ctx, conversationID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "list active workflows")
	}
	if len(workflows) == 0 {
		return []*gigv1.WorkflowRibbonItem{}, nil
	}
	filtered := make([]*models.GigWorkflowInstance, 0, len(workflows))
	gigIDs := make([]uuid.UUID, 0, len(workflows))
	quoteIDs := make([]uuid.UUID, 0, len(workflows))
	for _, workflow := range workflows {
		if workflow == nil {
			continue
		}
		if workflow.ClientID != userID && workflow.ProID != userID {
			continue
		}
		filtered = append(filtered, workflow)
		gigIDs = append(gigIDs, workflow.GigID)
		quoteIDs = append(quoteIDs, workflow.QuoteID)
	}
	if len(filtered) == 0 {
		return []*gigv1.WorkflowRibbonItem{}, nil
	}
	gigsByID, err := s.gigRepo.BatchGetByGigIDs(ctx, gigIDs)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "batch load workflow gigs")
	}
	quotesByID, err := s.quoteRepo.BatchGetByIDs(ctx, quoteIDs)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "batch load workflow quotes")
	}
	contentIDs := make([]string, 0, len(filtered))
	for _, workflow := range filtered {
		gig := gigsByID[workflow.GigID]
		if gig == nil || gig.ContentID == uuid.Nil {
			continue
		}
		contentIDs = append(contentIDs, gig.ContentID.String())
	}
	thumbnailByContentID := map[string]string{}
	if s.contentClient != nil && len(contentIDs) > 0 {
		items, lookupErr := s.contentClient.BatchGetContentsByIDs(ctx, contentIDs)
		if lookupErr != nil {
			err = lookupErr
		} else {
			for contentID, item := range items {
				if item == nil || item.GetHeroMedia() == nil {
					continue
				}
				thumbnailByContentID[contentID] = item.GetHeroMedia().GetThumbnailUrl()
			}
		}
		if err != nil {
			log.Printf("[Workflow] WARNING: batch thumbnail lookup for conversation %s failed: %v", conversationID, err)
			thumbnailByContentID = map[string]string{}
		}
	}

	items := make([]*gigv1.WorkflowRibbonItem, 0, len(filtered))
	for _, workflow := range filtered {
		gig := gigsByID[workflow.GigID]
		quote := quotesByID[workflow.QuoteID]
		if gig == nil || quote == nil {
			continue
		}
		if models.IsWorkflowTerminal(workflow.State) {
			if workflow.State != models.WorkflowStateCompleted || !workflowReviewPendingForViewer(workflow, userID) {
				continue
			}
		}
		card := s.buildWorkflowCardForViewerWithThumbnail(ctx, workflow, gig, quote, userID, thumbnailByContentID[gig.ContentID.String()])
		item := s.buildWorkflowRibbonItemForViewerWithCard(workflow, gig, quote, userID, card)
		if item != nil {
			items = append(items, item)
		}
	}
	sort.SliceStable(items, func(i, j int) bool {
		if items[i].GetRequiresAttention() != items[j].GetRequiresAttention() {
			return items[i].GetRequiresAttention()
		}
		return items[i].GetSortUpdatedAt() > items[j].GetSortUpdatedAt()
	})
	return items, nil
}

func (s *GigService) loadAndValidateWorkflowActionContext(ctx context.Context, workflowID, gigID, quoteID uuid.UUID, expectedVersion int64) (*models.GigWorkflowInstance, *models.Gig, *models.Quote, *models.GigOrder, error) {
	workflow, gig, quote, order, err := s.loadWorkflowContext(ctx, workflowID)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	if workflow.GigID != gigID || gig.ID != gigID {
		return nil, nil, nil, nil, errutil.ErrInvalidInput
	}
	if quoteID != uuid.Nil && workflow.QuoteID != quoteID {
		return nil, nil, nil, nil, errutil.ErrInvalidInput
	}
	if expectedVersion > 0 && workflow.Version != expectedVersion {
		return nil, nil, nil, nil, errutil.ErrWorkflowVersionConflict
	}
	return workflow, gig, quote, order, nil
}

func (s *GigService) requireLatestAcceptedWorkflowAction(ctx context.Context, workflowID, gigID, quoteID uuid.UUID, expectedVersion int64) (*models.GigWorkflowInstance, *models.Gig, *models.Quote, *models.GigOrder, error) {
	workflow, gig, quote, order, err := s.loadAndValidateWorkflowActionContext(ctx, workflowID, gigID, quoteID, expectedVersion)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	latest, err := s.workflowRepo.GetLatestActiveByQuoteID(ctx, workflow.QuoteID)
	if err != nil {
		return nil, nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "load latest accepted workflow")
	}
	if latest == nil || latest.ID != workflow.ID || latest.State != models.WorkflowStateAwaitingHire {
		return nil, nil, nil, nil, errutil.ErrWorkflowVersionConflict
	}
	return workflow, gig, quote, order, nil
}

func (s *GigService) requireActiveHiredWorkflowAction(ctx context.Context, workflowID, gigID, quoteID uuid.UUID, expectedVersion int64) (*models.GigWorkflowInstance, *models.Gig, *models.Quote, *models.GigOrder, error) {
	workflow, gig, quote, order, err := s.loadAndValidateWorkflowActionContext(ctx, workflowID, gigID, quoteID, expectedVersion)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	active, err := s.workflowRepo.GetActiveHiredByGigID(ctx, gigID)
	if err != nil {
		return nil, nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "load active hired workflow")
	}
	if active == nil || active.ID != workflow.ID {
		return nil, nil, nil, nil, errutil.ErrWorkflowVersionConflict
	}
	return workflow, gig, quote, order, nil
}

// requirePriceNegotiableWorkflowAction validates a price-negotiation action: the
// workflow matches the request, the version is current, and it is still the
// latest active (non-terminal) workflow for the quote. This spans the pre-hire
// awaiting_hire window through in_progress, where a price change is allowed.
func (s *GigService) requirePriceNegotiableWorkflowAction(ctx context.Context, workflowID, gigID, quoteID uuid.UUID, expectedVersion int64) (*models.GigWorkflowInstance, *models.Gig, *models.Quote, *models.GigOrder, error) {
	workflow, gig, quote, order, err := s.loadAndValidateWorkflowActionContext(ctx, workflowID, gigID, quoteID, expectedVersion)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	latest, err := s.workflowRepo.GetLatestActiveByQuoteID(ctx, workflow.QuoteID)
	if err != nil {
		return nil, nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "load latest active workflow")
	}
	if latest == nil || latest.ID != workflow.ID {
		return nil, nil, nil, nil, errutil.ErrWorkflowVersionConflict
	}
	return workflow, gig, quote, order, nil
}

func (s *GigService) GetWorkflowSnapshot(
	ctx context.Context,
	userID uuid.UUID,
	workflowID uuid.UUID,
) (*gigv1.WorkflowSnapshot, *models.Gig, *models.Quote, *models.GigOrder, error) {
	workflow, gig, quote, order, err := s.loadWorkflowContext(ctx, workflowID)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	if workflow.ClientID != userID && workflow.ProID != userID {
		return nil, nil, nil, nil, errutil.ErrForbidden
	}
	return s.workflowSnapshotForViewer(ctx, userID, workflow, gig, quote), gig, quote, order, nil
}

func (s *GigService) StartGig(ctx context.Context, userID, workflowID, gigID uuid.UUID, expectedVersion int64) (*gigv1.WorkflowSnapshot, *models.Gig, *models.GigOrder, error) {
	workflow, gig, quote, order, err := s.loadWorkflowContext(ctx, workflowID)
	if err != nil {
		return nil, nil, nil, err
	}
	if workflow.GigID != gigID {
		return nil, nil, nil, errutil.ErrInvalidInput
	}
	// Work cannot start while a price change is pending; the proposal must be
	// accepted, declined, or cancelled first.
	if workflow.ProposedPrice.Valid && workflow.ProposedPrice.Int64 > 0 {
		return nil, nil, nil, errutil.ErrInvalidWorkflowTransition
	}
	next := *workflow
	now := time.Now().UTC()
	switch workflow.State {
	case models.WorkflowStateAwaitingProStart:
		// One-sided start (Phase 4): the hired pro starts the work directly,
		// no client pre-approval. The client keeps a clean-cancel grace window
		// anchored to StartedAt (see cancelHiringForWorkflowAction), so the pro
		// cannot strip the client's no-penalty cancel by starting early.
		if workflow.ProID != userID {
			return nil, nil, nil, errutil.ErrNotHiredWorker
		}
		tx, err := s.quoteRepo.BeginTx(ctx)
		if err != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "begin workflow start tx")
		}
		defer tx.Rollback()
		next.State = models.WorkflowStateInProgress
		next.StartedAt = makeNullTime(now)
		if codeErr := ensureCompletionCode(&next); codeErr != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "generate completion code")
		}
		updated, err := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &next)
		if err != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "start workflow")
		}
		if updated == nil {
			return nil, nil, nil, errutil.ErrWorkflowVersionConflict
		}
		milestone := workflowMilestoneCard(updated, gig, quote, "Work started", "The pro started the work.")
		if milestone != nil {
			milestone.WorkflowEventType = workflowEventTypeWorkStarted
		}
		if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
			EventType: workflowEventTypeWorkStarted,
			ActorID:   userID,
			Workflow:  updated,
			Gig:       gig,
			Quote:     quote,
			Milestone: milestone,
		}); err != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue work started projection")
		}
		if err := tx.Commit(); err != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "commit workflow start")
		}
		order, _ = s.orderRepo.GetByGigID(ctx, gig.ID)
		return s.workflowSnapshotForViewer(ctx, userID, updated, gig, quote), gig, order, nil
	case models.WorkflowStateAwaitingStartApproval:
		if workflow.ClientID != userID {
			return nil, nil, nil, errutil.ErrNotGigPoster
		}
		tx, err := s.quoteRepo.BeginTx(ctx)
		if err != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "begin approve workflow start tx")
		}
		defer tx.Rollback()
		next.State = models.WorkflowStateInProgress
		next.StartedAt = makeNullTime(now)
		if codeErr := ensureCompletionCode(&next); codeErr != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "generate completion code")
		}
		updated, err := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &next)
		if err != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "approve workflow start")
		}
		if updated == nil {
			return nil, nil, nil, errutil.ErrWorkflowVersionConflict
		}
		if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
			EventType: workflowEventTypeStarted,
			ActorID:   userID,
			Workflow:  updated,
			Gig:       gig,
			Quote:     quote,
			Milestone: workflowMilestoneCard(updated, gig, quote, "Work started", "The client approved the start. Work is now in progress."),
		}); err != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue start approval workflow projection")
		}
		if err := tx.Commit(); err != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "commit start approval")
		}
		return s.workflowSnapshotForViewer(ctx, userID, updated, gig, quote), gig, order, nil
	default:
		return nil, nil, nil, errutil.ErrInvalidWorkflowTransition
	}
}

const maxCompletionProofPhotos = 3

func (s *GigService) RequestGigCompletion(ctx context.Context, userID, workflowID, gigID uuid.UUID, summary string, expectedVersion int64, proofURLs []string, completionOTP string) (*gigv1.WorkflowSnapshot, *models.Gig, *models.GigOrder, error) {
	workflow, gig, quote, order, err := s.loadWorkflowContext(ctx, workflowID)
	if err != nil {
		return nil, nil, nil, err
	}
	if workflow.ProID != userID {
		return nil, nil, nil, errutil.ErrNotHiredWorker
	}
	if workflow.GigID != gigID {
		return nil, nil, nil, errutil.ErrInvalidInput
	}
	if workflow.State != models.WorkflowStateInProgress {
		return nil, nil, nil, errutil.ErrInvalidWorkflowTransition
	}
	now := time.Now().UTC()
	// The pro must enter the client's completion code to mark the work finished
	// (proves on-site presence + client consent). A wrong code escalates the
	// cooldown instead of locking, so a genuine pro can always retry. Legacy
	// in-flight gigs started before the code was issued at start have no code;
	// allow those to finish without it.
	if workflow.CompletionCode.Valid {
		if workflow.CompletionCodeCooldownUntil.Valid && now.Before(workflow.CompletionCodeCooldownUntil.Time) {
			return nil, nil, nil, errutil.ErrCompletionCodeCooldown
		}
		submitted := strings.TrimSpace(completionOTP)
		if submitted == "" ||
			subtle.ConstantTimeCompare([]byte(submitted), []byte(workflow.CompletionCode.String)) != 1 {
			cooldown := completionCodeCooldownSeconds(workflow.CompletionCodeAttempts + 1)
			if _, attemptErr := s.workflowRepo.RecordCompletionCodeAttempt(ctx, workflow.ID, cooldown); attemptErr != nil {
				log.Printf("[Workflow] WARNING: record completion code attempt failed workflow=%s: %v", workflow.ID, attemptErr)
			}
			if cooldown > 0 {
				return nil, nil, nil, errutil.ErrCompletionCodeCooldown
			}
			return nil, nil, nil, errutil.ErrCompletionCodeInvalid
		}
	}
	next := *workflow
	next.State = models.WorkflowStateCompletionRequested
	next.CompletionSummary = makeNullString(summary)
	next.CompletionRequestedAt = makeNullTime(now)
	next.CompletionCodeCooldownUntil = sql.NullTime{}
	cleanedProofs := make(models.StringArray, 0, maxCompletionProofPhotos)
	for _, raw := range proofURLs {
		url := strings.TrimSpace(raw)
		if url == "" || !strings.HasPrefix(url, "https://") {
			continue
		}
		cleanedProofs = append(cleanedProofs, url)
		if len(cleanedProofs) == maxCompletionProofPhotos {
			break
		}
	}
	if len(cleanedProofs) > 0 {
		next.CompletionProofUrls = cleanedProofs
	}
	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "begin request completion tx")
	}
	defer tx.Rollback()
	updated, err := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &next)
	if err != nil {
		return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "request completion")
	}
	if updated == nil {
		return nil, nil, nil, errutil.ErrWorkflowVersionConflict
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeCompletionRequested,
		ActorID:   userID,
		Workflow:  updated,
		Gig:       gig,
		Quote:     quote,
		Milestone: workflowMilestoneCard(updated, gig, quote, "Work finished", "The pro says the work is finished and is waiting for the client to check it."),
	}); err != nil {
		return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue completion request projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "commit request completion tx")
	}
	order, err = s.orderRepo.GetByGigID(ctx, gig.ID)
	if err != nil {
		return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "reload order")
	}
	return s.workflowSnapshotForViewer(ctx, userID, updated, gig, quote), gig, order, nil
}

// WorkflowActionPaymentResult carries escrow artifacts that some actions
// (PAY_ADVANCE) surface on the response: a server-hosted checkout handle the
// client opens and the opaque payment-intent ref. Empty for non-payment actions.
type WorkflowActionPaymentResult struct {
	CheckoutHandle  string
	PaymentIntentID string
}

func (s *GigService) ExecuteWorkflowAction(
	ctx context.Context,
	userID, workflowID, gigID, quoteID uuid.UUID,
	actionType gigv1.GigWorkflowActionType,
	expectedVersion int64,
	reason string,
	reopenGig bool,
	completionOTP string,
	completionProofURLs []string,
	proposedPrice int64,
	paymentMethod gigv1.PaymentMethod,
	checkoutReturnToken string,
) (*gigv1.WorkflowSnapshot, *models.Gig, *models.Quote, *models.GigOrder, bool, *WorkflowActionPaymentResult, error) {
	switch actionType {
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_HIRE:
		hireWorkflow, _, _, _, err := s.requireLatestAcceptedWorkflowAction(ctx, workflowID, gigID, quoteID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, nil, err
		}
		// Resolve a pending pre-hire price change before hiring.
		if hireWorkflow.ProposedPrice.Valid && hireWorkflow.ProposedPrice.Int64 > 0 {
			return nil, nil, nil, nil, false, nil, errutil.ErrInvalidWorkflowTransition
		}
		gig, quote, err := s.HireQuoter(ctx, userID, quoteID)
		if err != nil {
			return nil, nil, nil, nil, false, nil, err
		}
		workflow, _, _, order, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, gig, quote, nil, false, nil, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, gig, quote), gig, quote, order, false, nil, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REJECT:
		if _, _, _, _, err := s.requireLatestAcceptedWorkflowAction(ctx, workflowID, gigID, quoteID, expectedVersion); err != nil {
			return nil, nil, nil, nil, false, nil, err
		}
		if err := s.RejectQuote(ctx, userID, quoteID); err != nil {
			return nil, nil, nil, nil, false, nil, err
		}
		workflow, gig, quote, order, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, nil, nil, nil, false, nil, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, gig, quote), gig, quote, order, false, nil, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REQUEST_START,
		gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_APPROVE_START:
		snapshot, gig, order, err := s.StartGig(ctx, userID, workflowID, gigID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, nil, err
		}
		quote, _ := s.quoteRepo.GetByID(ctx, quoteID)
		return snapshot, gig, quote, order, false, nil, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REQUEST_COMPLETION:
		snapshot, gig, order, err := s.RequestGigCompletion(ctx, userID, workflowID, gigID, reason, expectedVersion, completionProofURLs, completionOTP)
		if err != nil {
			return nil, nil, nil, nil, false, nil, err
		}
		quote, _ := s.quoteRepo.GetByID(ctx, quoteID)
		return snapshot, gig, quote, order, false, nil, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_PROPOSE_PRICE:
		workflow, gig, quote, _, err := s.requirePriceNegotiableWorkflowAction(ctx, workflowID, gigID, quoteID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, nil, err
		}
		// Only the pro may propose a new price (never the client).
		if workflow.ProID != userID {
			return nil, nil, nil, nil, false, nil, errutil.ErrNotHiredWorker
		}
		if !workflowPriceProposalEligible(workflow) || proposedPrice <= 0 {
			return nil, nil, nil, nil, false, nil, errutil.ErrInvalidWorkflowTransition
		}
		if workflow.ProposedPrice.Valid && workflow.ProposedPrice.Int64 > 0 {
			// A proposal is already pending; resolve it before opening a new one.
			return nil, nil, nil, nil, false, nil, errutil.ErrWorkflowVersionConflict
		}
		next := *workflow
		next.ProposedPrice = sql.NullInt64{Int64: proposedPrice, Valid: true}
		next.ProposedPriceBy = uuid.NullUUID{UUID: userID, Valid: true}
		next.ProposedPriceAt = makeNullTime(time.Now().UTC())
		tx, err := s.quoteRepo.BeginTx(ctx)
		if err != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "begin propose price tx")
		}
		defer tx.Rollback()
		updated, err := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &next)
		if err != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "record price proposal")
		}
		if updated == nil {
			return nil, nil, nil, nil, false, nil, errutil.ErrWorkflowVersionConflict
		}
		milestone := workflowMilestoneCard(updated, gig, quote, "New price proposed", "A new price was proposed for this gig.")
		if milestone != nil {
			milestone.WorkflowEventType = workflowEventTypePriceProposed
			milestone.Price = proposedPrice
		}
		if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
			EventType: workflowEventTypePriceProposed,
			ActorID:   userID,
			Workflow:  updated,
			Gig:       gig,
			Quote:     quote,
			Milestone: milestone,
		}); err != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "enqueue price proposal projection")
		}
		if err := tx.Commit(); err != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "commit price proposal")
		}
		order, _ := s.orderRepo.GetByGigID(ctx, gig.ID)
		return s.workflowSnapshotForViewer(ctx, userID, updated, gig, quote), gig, quote, order, false, nil, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_ACCEPT_PRICE,
		gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_DECLINE_PRICE:
		workflow, gig, quote, _, err := s.requirePriceNegotiableWorkflowAction(ctx, workflowID, gigID, quoteID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, nil, err
		}
		if workflow.ClientID != userID && workflow.ProID != userID {
			return nil, nil, nil, nil, false, nil, errutil.ErrNotParticipant
		}
		if !workflow.ProposedPrice.Valid || workflow.ProposedPrice.Int64 <= 0 ||
			(workflow.ProposedPriceBy.Valid && workflow.ProposedPriceBy.UUID == userID) {
			return nil, nil, nil, nil, false, nil, errutil.ErrInvalidWorkflowTransition
		}
		accepted := actionType == gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_ACCEPT_PRICE
		agreedPrice := workflow.ProposedPrice.Int64
		next := *workflow
		next.ProposedPrice = sql.NullInt64{}
		next.ProposedPriceBy = uuid.NullUUID{}
		next.ProposedPriceAt = sql.NullTime{}
		tx, err := s.quoteRepo.BeginTx(ctx)
		if err != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "begin price decision tx")
		}
		defer tx.Rollback()
		updated, err := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &next)
		if err != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "record price decision")
		}
		if updated == nil {
			return nil, nil, nil, nil, false, nil, errutil.ErrWorkflowVersionConflict
		}
		eventType := workflowEventTypePriceDeclined
		milestoneTitle := "Price change declined"
		milestoneBody := "The current price stays in place."
		if accepted {
			if err := s.gigRepo.UpdateAcceptedPriceTx(ctx, tx, gig.ID, agreedPrice); err != nil {
				return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "update agreed price")
			}
			gig.AcceptedPrice = sql.NullInt64{Int64: agreedPrice, Valid: true}
			eventType = workflowEventTypePriceAccepted
			milestoneTitle = "Price updated"
			milestoneBody = "Both sides agreed on a new price."
		}
		milestone := workflowMilestoneCard(updated, gig, quote, milestoneTitle, milestoneBody)
		if milestone != nil {
			milestone.WorkflowEventType = eventType
			milestone.Price = agreedPrice
		}
		if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
			EventType: eventType,
			ActorID:   userID,
			Workflow:  updated,
			Gig:       gig,
			Quote:     quote,
			Milestone: milestone,
		}); err != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "enqueue price decision projection")
		}
		if err := tx.Commit(); err != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "commit price decision")
		}
		order, _ := s.orderRepo.GetByGigID(ctx, gig.ID)
		return s.workflowSnapshotForViewer(ctx, userID, updated, gig, quote), gig, quote, order, false, nil, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_CANCEL_PRICE:
		workflow, gig, quote, _, err := s.requirePriceNegotiableWorkflowAction(ctx, workflowID, gigID, quoteID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, nil, err
		}
		// Only the pro who proposed the price change may cancel it.
		if workflow.ProID != userID {
			return nil, nil, nil, nil, false, nil, errutil.ErrNotHiredWorker
		}
		if !workflow.ProposedPrice.Valid || workflow.ProposedPrice.Int64 <= 0 ||
			!workflow.ProposedPriceBy.Valid || workflow.ProposedPriceBy.UUID != userID {
			return nil, nil, nil, nil, false, nil, errutil.ErrInvalidWorkflowTransition
		}
		next := *workflow
		next.ProposedPrice = sql.NullInt64{}
		next.ProposedPriceBy = uuid.NullUUID{}
		next.ProposedPriceAt = sql.NullTime{}
		tx, err := s.quoteRepo.BeginTx(ctx)
		if err != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "begin price cancel tx")
		}
		defer tx.Rollback()
		updated, err := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &next)
		if err != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "record price cancel")
		}
		if updated == nil {
			return nil, nil, nil, nil, false, nil, errutil.ErrWorkflowVersionConflict
		}
		milestone := workflowMilestoneCard(updated, gig, quote, "Price change cancelled", "The pro cancelled the price change. The current price stays in place.")
		if milestone != nil {
			milestone.WorkflowEventType = workflowEventTypePriceCancelled
		}
		if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
			EventType: workflowEventTypePriceCancelled,
			ActorID:   userID,
			Workflow:  updated,
			Gig:       gig,
			Quote:     quote,
			Milestone: milestone,
		}); err != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "enqueue price cancel projection")
		}
		if err := tx.Commit(); err != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "commit price cancel")
		}
		order, _ := s.orderRepo.GetByGigID(ctx, gig.ID)
		return s.workflowSnapshotForViewer(ctx, userID, updated, gig, quote), gig, quote, order, false, nil, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REPORT_NOT_PAID:
		workflow, gig, quote, _, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, gigID, quoteID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, nil, err
		}
		if workflow.ProID != userID {
			return nil, nil, nil, nil, false, nil, errutil.ErrNotHiredWorker
		}
		if !workflowNotPaidReportEligible(workflow, time.Now().UTC()) {
			return nil, nil, nil, nil, false, nil, errutil.ErrInvalidWorkflowTransition
		}
		next := *workflow
		next.NotPaidReportedAt = makeNullTime(time.Now().UTC())
		next.NotPaidReason = makeNullString(reason)
		tx, err := s.quoteRepo.BeginTx(ctx)
		if err != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "begin not-paid report tx")
		}
		defer tx.Rollback()
		updated, err := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &next)
		if err != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "record not-paid report")
		}
		if updated == nil {
			return nil, nil, nil, nil, false, nil, errutil.ErrWorkflowVersionConflict
		}
		milestone := workflowMilestoneCard(updated, gig, quote, "Payment issue reported", "The pro reported the payment as not received. Support will review.")
		if milestone != nil {
			milestone.WorkflowEventType = workflowEventTypeNotPaidReported
		}
		if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
			EventType: workflowEventTypeNotPaidReported,
			ActorID:   userID,
			Workflow:  updated,
			Gig:       gig,
			Quote:     quote,
			Milestone: milestone,
		}); err != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "enqueue not-paid report projection")
		}
		if err := tx.Commit(); err != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "commit not-paid report")
		}
		order, _ := s.orderRepo.GetByGigID(ctx, gig.ID)
		return s.workflowSnapshotForViewer(ctx, userID, updated, gig, quote), gig, quote, order, false, nil, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_ACCEPT_COMPLETION:
		workflow, gig, quote, _, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, gigID, quoteID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, nil, err
		}
		if workflow.ClientID != userID || workflow.State != models.WorkflowStateCompletionRequested {
			return nil, nil, nil, nil, false, nil, errutil.ErrInvalidWorkflowTransition
		}
		gig, err = s.completeGigAndEmitForWorkflowAction(ctx, userID, workflow, gig, quote, paymentMethod)
		if err != nil {
			return nil, nil, nil, nil, false, nil, err
		}
		workflow, gig, quote, order, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, gig, nil, nil, false, nil, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, gig, quote), gig, quote, order, false, nil, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_PAY_ADVANCE:
		return s.payAdvanceForWorkflowAction(ctx, userID, workflowID, gigID, quoteID, expectedVersion, checkoutReturnToken)
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_RAISE_DISPUTE:
		return s.raiseDisputeForWorkflowAction(ctx, userID, workflowID, gigID, quoteID, expectedVersion, reason, completionProofURLs)
	default:
		return nil, nil, nil, nil, false, nil, errutil.ErrInvalidWorkflowTransition
	}
}

// payAdvanceForWorkflowAction handles PAY_ADVANCE (client-only, state ==
// awaiting_advance_payment). It creates the escrow advance intent on the payment
// rail synchronously to obtain the hosted-checkout handle the client opens, then
// — in a single tx — persists escrow_status='pending' + the opaque intent ref
// and enqueues the payment-saga outbox row (idempotent retry safety net). It
// performs NO synchronous workflow-state transition: the workflow advances to
// awaiting_pro_start only when the EscrowHeld event arrives via the NATS
// consumer (saga, eventual consistency).
func (s *GigService) payAdvanceForWorkflowAction(
	ctx context.Context,
	userID, workflowID, gigID, quoteID uuid.UUID,
	expectedVersion int64,
	checkoutReturnToken string,
) (*gigv1.WorkflowSnapshot, *models.Gig, *models.Quote, *models.GigOrder, bool, *WorkflowActionPaymentResult, error) {
	workflow, gig, quote, order, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, gigID, quoteID, expectedVersion)
	if err != nil {
		return nil, nil, nil, nil, false, nil, err
	}
	if workflow.ClientID != userID {
		return nil, nil, nil, nil, false, nil, errutil.ErrNotGigPoster
	}
	if workflow.State != models.WorkflowStateAwaitingAdvancePayment {
		return nil, nil, nil, nil, false, nil, errutil.ErrInvalidWorkflowTransition
	}

	// Phase 2 (confirm): the client returned from the hosted checkout with a
	// return token. Capture the (already-pending) advance into escrow. This does
	// NOT transition synchronously — EscrowHeld -> awaiting_pro_start arrives via
	// the NATS consumer (§2.9 #4). The confirm is dispatched through the saga
	// outbox (at-least-once, idempotent: payment-service no-ops an already-held
	// intent), exactly like release/refund.
	if strings.TrimSpace(checkoutReturnToken) != "" {
		// Nothing pending to confirm (held event already landed, or an idempotent
		// re-confirm): return the current snapshot.
		if !workflow.EscrowStatus.Valid || workflow.EscrowStatus.String != models.EscrowStatusPending {
			return s.workflowSnapshotForViewer(ctx, userID, workflow, gig, quote), gig, quote, order, false,
				&WorkflowActionPaymentResult{PaymentIntentID: workflowAdvancePaymentID(workflow)}, nil
		}
		paymentIntentID := workflowAdvancePaymentID(workflow)
		if strings.TrimSpace(paymentIntentID) == "" {
			// Pending escrow with no recorded intent ref: the create-intent ack has
			// not landed yet — let the client retry rather than confirming blind.
			return nil, nil, nil, nil, false, nil, errutil.ErrInvalidWorkflowTransition
		}

		tx, err := s.quoteRepo.BeginTx(ctx)
		if err != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "begin confirm advance tx")
		}
		defer tx.Rollback()
		// Bump the version (optimistic CAS) without changing state/escrow so the
		// client snapshot converges promptly; the EscrowHeld consumer applies the
		// real transition.
		next := *workflow
		updated, updateErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &next)
		if updateErr != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "record advance confirm")
		}
		if updated == nil {
			return nil, nil, nil, nil, false, nil, errutil.ErrWorkflowVersionConflict
		}
		if err := s.enqueuePaymentOutboxTx(ctx, tx, workflow, userID, models.WorkflowOutboxOperationPaymentConfirm, paymentOutboxPayload{
			PaymentIntentID:     paymentIntentID,
			CheckoutReturnToken: strings.TrimSpace(checkoutReturnToken),
		}); err != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "enqueue advance confirm")
		}
		if err := tx.Commit(); err != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "commit confirm advance tx")
		}
		order, _ = s.orderRepo.GetByGigID(ctx, gig.ID)
		return s.workflowSnapshotForViewer(ctx, userID, updated, gig, quote), gig, quote, order, false,
			&WorkflowActionPaymentResult{PaymentIntentID: paymentIntentID}, nil
	}

	// Idempotent re-tap: if the advance is already pending/held, just return the
	// current snapshot (the client may re-open the checkout via the stored ref).
	if workflowHasHeldEscrow(workflow) {
		return s.workflowSnapshotForViewer(ctx, userID, workflow, gig, quote), gig, quote, order, false,
			&WorkflowActionPaymentResult{PaymentIntentID: workflowAdvancePaymentID(workflow)}, nil
	}

	servicePrice := workflowEffectivePrice(gig, quote)
	platformFee := s.platformFeeMinor(servicePrice)
	bookingID := ""
	if order != nil {
		bookingID = order.ID.String()
	}
	idemKey := fmt.Sprintf("payment:%s:v%d:%s", workflow.ID, workflow.Version, models.WorkflowOutboxOperationPaymentCreateIntent)

	var checkoutHandle, paymentIntentID string
	if s.paymentClient != nil {
		intent, intentErr := s.paymentClient.CreateAdvanceIntent(ctx, client.CreateAdvanceIntentRequest{
			IdempotencyKey:     idemKey,
			BookingID:          bookingID,
			GigID:              gig.ID.String(),
			WorkflowInstanceID: workflow.ID.String(),
			PayerID:            workflow.ClientID.String(),
			PayeeID:            workflow.ProID.String(),
			ServiceAmountMinor: servicePrice,
			PlatformFeeMinor:   platformFee,
			Currency:           quote.Currency,
		})
		if intentErr != nil {
			return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrUnavailable, fmt.Sprintf("create advance intent: %v", intentErr))
		}
		checkoutHandle = intent.CheckoutHandle
		paymentIntentID = intent.PaymentID
	}

	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "begin pay advance tx")
	}
	defer tx.Rollback()

	next := *workflow
	// No state change — only the escrow mirror is stamped pending. The version is
	// bumped (optimistic CAS) so the EscrowHeld consumer reconciles against the
	// latest version.
	next.EscrowStatus = makeNullString(models.EscrowStatusPending)
	if parsed, parseErr := uuid.Parse(strings.TrimSpace(paymentIntentID)); parseErr == nil && parsed != uuid.Nil {
		next.AdvancePaymentID = uuid.NullUUID{UUID: parsed, Valid: true}
	}
	updated, updateErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &next)
	if updateErr != nil {
		return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "record advance pending")
	}
	if updated == nil {
		return nil, nil, nil, nil, false, nil, errutil.ErrWorkflowVersionConflict
	}
	// Reliability net: enqueue the create-intent saga row in the same tx. The
	// idempotency key matches the synchronous call above, so a dispatcher retry
	// is a no-op on the payment side (it must not create a second intent).
	if err := s.enqueuePaymentOutboxTx(ctx, tx, workflow, userID, models.WorkflowOutboxOperationPaymentCreateIntent, paymentOutboxPayload{
		BookingID:          bookingID,
		ServiceAmountMinor: servicePrice,
		PlatformFeeMinor:   platformFee,
		Currency:           quote.Currency,
	}); err != nil {
		return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "enqueue advance intent")
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "commit pay advance tx")
	}
	order, _ = s.orderRepo.GetByGigID(ctx, gig.ID)
	return s.workflowSnapshotForViewer(ctx, userID, updated, gig, quote), gig, quote, order, false,
		&WorkflowActionPaymentResult{CheckoutHandle: checkoutHandle, PaymentIntentID: paymentIntentID}, nil
}

// raiseDisputeForWorkflowAction handles RAISE_DISPUTE: either participant moves
// in_progress / completion_requested -> dispute_raised, reusing reason +
// completion_proof_urls as evidence. Staff resolves it later via the admin path
// (ResolveDisputeForStaff). No money moves here — escrow stays held until the
// resolution decides release vs refund.
func (s *GigService) raiseDisputeForWorkflowAction(
	ctx context.Context,
	userID, workflowID, gigID, quoteID uuid.UUID,
	expectedVersion int64,
	reason string,
	completionProofURLs []string,
) (*gigv1.WorkflowSnapshot, *models.Gig, *models.Quote, *models.GigOrder, bool, *WorkflowActionPaymentResult, error) {
	workflow, gig, quote, _, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, gigID, quoteID, expectedVersion)
	if err != nil {
		return nil, nil, nil, nil, false, nil, err
	}
	if workflow.ClientID != userID && workflow.ProID != userID {
		return nil, nil, nil, nil, false, nil, errutil.ErrNotParticipant
	}
	if workflow.State != models.WorkflowStateInProgress &&
		workflow.State != models.WorkflowStateCompletionRequested {
		return nil, nil, nil, nil, false, nil, errutil.ErrInvalidWorkflowTransition
	}

	next := *workflow
	next.State = models.WorkflowStateDisputeRaised
	if strings.TrimSpace(reason) != "" {
		next.CancellationReason = makeNullString(reason)
	}
	cleanedProofs := make(models.StringArray, 0, maxCompletionProofPhotos)
	for _, raw := range completionProofURLs {
		url := strings.TrimSpace(raw)
		if url == "" || !strings.HasPrefix(url, "https://") {
			continue
		}
		cleanedProofs = append(cleanedProofs, url)
		if len(cleanedProofs) == maxCompletionProofPhotos {
			break
		}
	}
	if len(cleanedProofs) > 0 {
		next.CompletionProofUrls = cleanedProofs
	}

	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "begin raise dispute tx")
	}
	defer tx.Rollback()
	updated, updateErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &next)
	if updateErr != nil {
		return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "record dispute")
	}
	if updated == nil {
		return nil, nil, nil, nil, false, nil, errutil.ErrWorkflowVersionConflict
	}
	milestone := workflowMilestoneCard(updated, gig, quote, "Dispute raised", "A dispute was raised. Our team is reviewing it.")
	if milestone != nil {
		milestone.WorkflowEventType = workflowEventTypeDisputeRaised
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeDisputeRaised,
		ActorID:   userID,
		Workflow:  updated,
		Gig:       gig,
		Quote:     quote,
		Milestone: milestone,
	}); err != nil {
		return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "enqueue dispute projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, nil, nil, false, nil, errutil.WrapError(errutil.ErrInternal, "commit raise dispute tx")
	}
	order, _ := s.orderRepo.GetByGigID(ctx, gig.ID)
	return s.workflowSnapshotForViewer(ctx, userID, updated, gig, quote), gig, quote, order, false, nil, nil
}
