package service

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"log"
	"sort"
	"strings"
	"time"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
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

func (s *GigService) RequestGigCompletion(ctx context.Context, userID, workflowID, gigID uuid.UUID, summary string, expectedVersion int64, proofURLs []string) (*gigv1.WorkflowSnapshot, *models.Gig, *models.GigOrder, error) {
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
	next := *workflow
	now := time.Now().UTC()
	next.State = models.WorkflowStateCompletionRequested
	next.CompletionSummary = makeNullString(summary)
	next.CompletionRequestedAt = makeNullTime(now)
	if !workflow.CompletionCode.Valid {
		code, codeErr := generateCompletionCode()
		if codeErr != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "generate completion code")
		}
		next.CompletionCode = makeNullString(code)
		next.CompletionCodeAttempts = 0
	}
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
) (*gigv1.WorkflowSnapshot, *models.Gig, *models.Quote, *models.GigOrder, bool, error) {
	switch actionType {
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_HIRE:
		if _, _, _, _, err := s.requireLatestAcceptedWorkflowAction(ctx, workflowID, gigID, quoteID, expectedVersion); err != nil {
			return nil, nil, nil, nil, false, err
		}
		gig, quote, err := s.HireQuoter(ctx, userID, quoteID)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, _, order, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, gig, quote, nil, false, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, gig, quote), gig, quote, order, false, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REJECT:
		if _, _, _, _, err := s.requireLatestAcceptedWorkflowAction(ctx, workflowID, gigID, quoteID, expectedVersion); err != nil {
			return nil, nil, nil, nil, false, err
		}
		if err := s.RejectQuote(ctx, userID, quoteID); err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, gig, quote, order, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, gig, quote), gig, quote, order, false, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REQUEST_START,
		gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_APPROVE_START:
		snapshot, gig, order, err := s.StartGig(ctx, userID, workflowID, gigID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		quote, _ := s.quoteRepo.GetByID(ctx, quoteID)
		return snapshot, gig, quote, order, false, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REQUEST_COMPLETION:
		snapshot, gig, order, err := s.RequestGigCompletion(ctx, userID, workflowID, gigID, reason, expectedVersion, completionProofURLs)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		quote, _ := s.quoteRepo.GetByID(ctx, quoteID)
		return snapshot, gig, quote, order, false, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_PROPOSE_PRICE:
		workflow, gig, quote, _, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, gigID, quoteID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		if workflow.ClientID != userID && workflow.ProID != userID {
			return nil, nil, nil, nil, false, errutil.ErrNotParticipant
		}
		if !workflowPriceProposalEligible(workflow) || proposedPrice <= 0 {
			return nil, nil, nil, nil, false, errutil.ErrInvalidWorkflowTransition
		}
		if workflow.ProposedPrice.Valid && workflow.ProposedPriceBy.Valid && workflow.ProposedPriceBy.UUID != userID {
			// The other party already has a pending proposal; respond to it first.
			return nil, nil, nil, nil, false, errutil.ErrWorkflowVersionConflict
		}
		next := *workflow
		next.ProposedPrice = sql.NullInt64{Int64: proposedPrice, Valid: true}
		next.ProposedPriceBy = uuid.NullUUID{UUID: userID, Valid: true}
		next.ProposedPriceAt = makeNullTime(time.Now().UTC())
		tx, err := s.quoteRepo.BeginTx(ctx)
		if err != nil {
			return nil, nil, nil, nil, false, errutil.WrapError(errutil.ErrInternal, "begin propose price tx")
		}
		defer tx.Rollback()
		updated, err := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &next)
		if err != nil {
			return nil, nil, nil, nil, false, errutil.WrapError(errutil.ErrInternal, "record price proposal")
		}
		if updated == nil {
			return nil, nil, nil, nil, false, errutil.ErrWorkflowVersionConflict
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
			return nil, nil, nil, nil, false, errutil.WrapError(errutil.ErrInternal, "enqueue price proposal projection")
		}
		if err := tx.Commit(); err != nil {
			return nil, nil, nil, nil, false, errutil.WrapError(errutil.ErrInternal, "commit price proposal")
		}
		order, _ := s.orderRepo.GetByGigID(ctx, gig.ID)
		return s.workflowSnapshotForViewer(ctx, userID, updated, gig, quote), gig, quote, order, false, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_ACCEPT_PRICE,
		gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_DECLINE_PRICE:
		workflow, gig, quote, _, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, gigID, quoteID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		if workflow.ClientID != userID && workflow.ProID != userID {
			return nil, nil, nil, nil, false, errutil.ErrNotParticipant
		}
		if !workflow.ProposedPrice.Valid || workflow.ProposedPrice.Int64 <= 0 ||
			(workflow.ProposedPriceBy.Valid && workflow.ProposedPriceBy.UUID == userID) {
			return nil, nil, nil, nil, false, errutil.ErrInvalidWorkflowTransition
		}
		accepted := actionType == gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_ACCEPT_PRICE
		agreedPrice := workflow.ProposedPrice.Int64
		next := *workflow
		next.ProposedPrice = sql.NullInt64{}
		next.ProposedPriceBy = uuid.NullUUID{}
		next.ProposedPriceAt = sql.NullTime{}
		tx, err := s.quoteRepo.BeginTx(ctx)
		if err != nil {
			return nil, nil, nil, nil, false, errutil.WrapError(errutil.ErrInternal, "begin price decision tx")
		}
		defer tx.Rollback()
		updated, err := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &next)
		if err != nil {
			return nil, nil, nil, nil, false, errutil.WrapError(errutil.ErrInternal, "record price decision")
		}
		if updated == nil {
			return nil, nil, nil, nil, false, errutil.ErrWorkflowVersionConflict
		}
		eventType := workflowEventTypePriceDeclined
		milestoneTitle := "Price change declined"
		milestoneBody := "The current price stays in place."
		if accepted {
			if err := s.gigRepo.UpdateAcceptedPriceTx(ctx, tx, gig.ID, agreedPrice); err != nil {
				return nil, nil, nil, nil, false, errutil.WrapError(errutil.ErrInternal, "update agreed price")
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
			return nil, nil, nil, nil, false, errutil.WrapError(errutil.ErrInternal, "enqueue price decision projection")
		}
		if err := tx.Commit(); err != nil {
			return nil, nil, nil, nil, false, errutil.WrapError(errutil.ErrInternal, "commit price decision")
		}
		order, _ := s.orderRepo.GetByGigID(ctx, gig.ID)
		return s.workflowSnapshotForViewer(ctx, userID, updated, gig, quote), gig, quote, order, false, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REPORT_NOT_PAID:
		workflow, gig, quote, _, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, gigID, quoteID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		if workflow.ProID != userID {
			return nil, nil, nil, nil, false, errutil.ErrNotHiredWorker
		}
		if !workflowNotPaidReportEligible(workflow, time.Now().UTC()) {
			return nil, nil, nil, nil, false, errutil.ErrInvalidWorkflowTransition
		}
		next := *workflow
		next.NotPaidReportedAt = makeNullTime(time.Now().UTC())
		next.NotPaidReason = makeNullString(reason)
		tx, err := s.quoteRepo.BeginTx(ctx)
		if err != nil {
			return nil, nil, nil, nil, false, errutil.WrapError(errutil.ErrInternal, "begin not-paid report tx")
		}
		defer tx.Rollback()
		updated, err := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &next)
		if err != nil {
			return nil, nil, nil, nil, false, errutil.WrapError(errutil.ErrInternal, "record not-paid report")
		}
		if updated == nil {
			return nil, nil, nil, nil, false, errutil.ErrWorkflowVersionConflict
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
			return nil, nil, nil, nil, false, errutil.WrapError(errutil.ErrInternal, "enqueue not-paid report projection")
		}
		if err := tx.Commit(); err != nil {
			return nil, nil, nil, nil, false, errutil.WrapError(errutil.ErrInternal, "commit not-paid report")
		}
		order, _ := s.orderRepo.GetByGigID(ctx, gig.ID)
		return s.workflowSnapshotForViewer(ctx, userID, updated, gig, quote), gig, quote, order, false, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_CONFIRM_COMPLETION_OTP:
		workflow, gig, quote, _, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, gigID, quoteID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		if workflow.ProID != userID || workflow.State != models.WorkflowStateCompletionRequested {
			return nil, nil, nil, nil, false, errutil.ErrInvalidWorkflowTransition
		}
		if workflow.CompletionCodeLockedAt.Valid ||
			workflow.CompletionCodeAttempts >= workflowCompletionCodeMaxAttempts {
			return nil, nil, nil, nil, false, errutil.ErrCompletionCodeLocked
		}
		submitted := strings.TrimSpace(completionOTP)
		if !workflow.CompletionCode.Valid || submitted == "" ||
			subtle.ConstantTimeCompare([]byte(submitted), []byte(workflow.CompletionCode.String)) != 1 {
			updated, attemptErr := s.workflowRepo.RecordCompletionCodeAttempt(ctx, workflow.ID, workflowCompletionCodeMaxAttempts)
			if attemptErr != nil {
				log.Printf("[Workflow] WARNING: record completion code attempt failed workflow=%s: %v", workflow.ID, attemptErr)
			}
			if updated != nil && updated.CompletionCodeLockedAt.Valid {
				return nil, nil, nil, nil, false, errutil.ErrCompletionCodeLocked
			}
			return nil, nil, nil, nil, false, errutil.ErrCompletionCodeInvalid
		}
		gig, err = s.completeGigAndEmitForWorkflowAction(ctx, userID, workflow, gig, quote)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, gig, quote, order, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, gig, nil, nil, false, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, gig, quote), gig, quote, order, false, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_ACCEPT_COMPLETION:
		workflow, gig, quote, _, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, gigID, quoteID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		if workflow.ClientID != userID || workflow.State != models.WorkflowStateCompletionRequested {
			return nil, nil, nil, nil, false, errutil.ErrInvalidWorkflowTransition
		}
		gig, err = s.completeGigAndEmitForWorkflowAction(ctx, userID, workflow, gig, quote)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, gig, quote, order, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, gig, nil, nil, false, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, gig, quote), gig, quote, order, false, nil
	default:
		return nil, nil, nil, nil, false, errutil.ErrInvalidWorkflowTransition
	}
}
