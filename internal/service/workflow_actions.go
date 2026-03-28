package service

import (
	"context"
	"log"
	"sort"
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
		if workflow.PosterID != userID && workflow.WorkerID != userID {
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
	case models.WorkflowStateAwaitingWorkerStart:
		if workflow.WorkerID != userID {
			return nil, nil, nil, errutil.ErrNotHiredWorker
		}
		tx, err := s.quoteRepo.BeginTx(ctx)
		if err != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "begin workflow start tx")
		}
		defer tx.Rollback()
		next.State = models.WorkflowStateAwaitingStartApproval
		updated, err := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &next)
		if err != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "request workflow start")
		}
		if updated == nil {
			return nil, nil, nil, errutil.ErrWorkflowVersionConflict
		}
		if order != nil && !order.WorkerAcknowledgedAt.Valid {
			if execErr := s.orderRepo.MarkWorkerAcknowledgedTx(ctx, tx, gig.ID); execErr != nil {
				return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "acknowledge worker start request")
			}
		}
		if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
			EventType: workflowEventTypeStartRequested,
			ActorID:   userID,
			Workflow:  updated,
			Gig:       gig,
			Quote:       quote,
			Milestone: workflowMilestoneCard(updated, gig, quote, "Start requested", "The worker asked to start the gig and is waiting for poster approval."),
		}); err != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue start request workflow projection")
		}
		if err := tx.Commit(); err != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "commit workflow start request")
		}
		order, _ = s.orderRepo.GetByGigID(ctx, gig.ID)
		return s.workflowSnapshotForViewer(ctx, userID, updated, gig, quote, ""), gig, order, nil
	case models.WorkflowStateAwaitingStartApproval:
		if workflow.PosterID != userID {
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
			EventType: workflowEventTypeStartApproved,
			ActorID:   userID,
			Workflow:  updated,
			Gig:       gig,
			Quote:       quote,
			Milestone: workflowMilestoneCard(updated, gig, quote, "Gig started", "The poster approved the start request and marked this gig in progress."),
		}); err != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue start approval workflow projection")
		}
		if err := tx.Commit(); err != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "commit start approval")
		}
		return s.workflowSnapshotForViewer(ctx, userID, updated, gig, quote, ""), gig, order, nil
	default:
		return nil, nil, nil, errutil.ErrInvalidWorkflowTransition
	}
}

func (s *GigService) RequestGigCompletion(ctx context.Context, userID, workflowID, gigID uuid.UUID, summary string, expectedVersion int64) (*gigv1.WorkflowSnapshot, *models.Gig, *models.GigOrder, error) {
	workflow, gig, quote, order, err := s.loadWorkflowContext(ctx, workflowID)
	if err != nil {
		return nil, nil, nil, err
	}
	if workflow.WorkerID != userID {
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
		Quote:       quote,
		Milestone: workflowMilestoneCard(updated, gig, quote, "Completion requested", "The worker requested completion for this gig."),
	}); err != nil {
		return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue completion request projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "commit request completion tx")
	}
	return s.workflowSnapshotForViewer(ctx, userID, updated, gig, quote, ""), gig, order, nil
}

func (s *GigService) RequestGigCancellation(ctx context.Context, userID, workflowID, gigID uuid.UUID, reason string, expectedVersion int64) (*gigv1.WorkflowSnapshot, *models.Gig, *models.GigOrder, error) {
	workflow, gig, quote, order, err := s.loadWorkflowContext(ctx, workflowID)
	if err != nil {
		return nil, nil, nil, err
	}
	if workflow.GigID != gigID {
		return nil, nil, nil, errutil.ErrInvalidInput
	}
	if workflow.State != models.WorkflowStateInProgress &&
		workflow.State != models.WorkflowStateCompletionRequested &&
		workflow.State != models.WorkflowStateHappyCodeIssued {
		return nil, nil, nil, errutil.ErrInvalidWorkflowTransition
	}
	next := *workflow
	now := time.Now().UTC()
	next.CancellationRequestedAt = makeNullTime(now)
	next.CancellationRequestedBy = uuid.NullUUID{UUID: userID, Valid: userID != uuid.Nil}
	next.CancellationReason = makeNullString(reason)
	switch userID {
	case workflow.PosterID:
		next.State = models.WorkflowStateCancellationRequestedPoster
	case workflow.WorkerID:
		next.State = models.WorkflowStateCancellationRequestedWorker
	default:
		return nil, nil, nil, errutil.ErrNotParticipant
	}
	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "begin request cancellation tx")
	}
	defer tx.Rollback()
	updated, err := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &next)
	if err != nil {
		return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "request cancellation")
	}
	if updated == nil {
		return nil, nil, nil, errutil.ErrWorkflowVersionConflict
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeCancellationRequest,
		ActorID:   userID,
		Workflow:  updated,
		Gig:       gig,
		Quote:       quote,
		Milestone: workflowMilestoneCard(updated, gig, quote, "Cancellation requested", "Cancellation was requested and this workflow is now waiting for support resolution."),
	}); err != nil {
		return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue cancellation request projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "commit request cancellation tx")
	}
	return s.workflowSnapshotForViewer(ctx, userID, updated, gig, quote, ""), gig, order, nil
}

func (s *GigService) ExecuteWorkflowAction(
	ctx context.Context,
	userID, workflowID, gigID, quoteID uuid.UUID,
	actionType gigv1.GigWorkflowActionType,
	expectedVersion int64,
	happyCode string,
	reason string,
	reopenGig bool,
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
		return s.workflowSnapshotForViewer(ctx, userID, workflow, gig, quote, ""), gig, quote, order, false, nil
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
		return s.workflowSnapshotForViewer(ctx, userID, workflow, gig, quote, ""), gig, quote, order, false, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_START_GIG:
		snapshot, gig, order, err := s.StartGig(ctx, userID, workflowID, gigID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		quote, _ := s.quoteRepo.GetByID(ctx, quoteID)
		return snapshot, gig, quote, order, false, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REQUEST_COMPLETION:
		snapshot, gig, order, err := s.RequestGigCompletion(ctx, userID, workflowID, gigID, reason, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		quote, _ := s.quoteRepo.GetByID(ctx, quoteID)
		return snapshot, gig, quote, order, false, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_ISSUE_HAPPY_CODE:
		code, gig, order, err := s.issueHappyCodeForWorkflowAction(ctx, userID, workflowID, gigID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, quote, _, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, gig, nil, order, false, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, gig, quote, code), gig, quote, order, false, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_VIEW_HAPPY_CODE:
		code, gig, order, err := s.getHappyCodeForWorkflowAction(ctx, userID, workflowID, gigID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, quote, _, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, gig, nil, order, false, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, gig, quote, code), gig, quote, order, false, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REGENERATE_HAPPY_CODE:
		code, gig, order, err := s.regenerateHappyCodeForWorkflowAction(ctx, userID, workflowID, gigID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, quote, _, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, gig, nil, order, false, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, gig, quote, code), gig, quote, order, false, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_RESEND_HAPPY_CODE:
		gig, order, err := s.resendHappyCodeForWorkflowAction(ctx, userID, workflowID, gigID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, quote, _, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, gig, nil, order, false, err
		}
		code, _, _, codeErr := s.getHappyCodeForWorkflowAction(ctx, userID, workflowID, gigID, expectedVersion)
		if codeErr != nil {
			code = ""
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, gig, quote, code), gig, quote, order, false, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_ENTER_HAPPY_CODE:
		gig, err := s.completeGigWithHappyCodeForWorkflowAction(ctx, userID, workflowID, gigID, expectedVersion, happyCode)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, quote, order, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, gig, nil, nil, false, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, gig, quote, ""), gig, quote, order, false, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_CANCEL_AND_REOPEN,
		gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_CANCEL_GIG:
		gig, reopened, err := s.cancelHiringForWorkflowAction(ctx, userID, workflowID, gigID, expectedVersion, reason, actionType == gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_CANCEL_AND_REOPEN || reopenGig)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, quote, order, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, gig, nil, nil, reopened, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, gig, quote, ""), gig, quote, order, reopened, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_BACK_OUT:
		gig, err := s.workerCancelAfterHireForWorkflowAction(ctx, userID, workflowID, gigID, expectedVersion, reason)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, quote, order, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, gig, nil, nil, true, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, gig, quote, ""), gig, quote, order, true, nil
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REQUEST_CANCELLATION:
		snapshot, gig, order, err := s.RequestGigCancellation(ctx, userID, workflowID, gigID, reason, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		quote, _ := s.quoteRepo.GetByID(ctx, quoteID)
		return snapshot, gig, quote, order, false, nil
	default:
		return nil, nil, nil, nil, false, errutil.ErrInvalidWorkflowTransition
	}
}
