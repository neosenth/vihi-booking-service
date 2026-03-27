package service

import (
	"context"
	"log"
	"sort"
	"time"

	jobv1 "git.xsenth.com/neosenth/vihi-gen-go/job/v1"
	"git.xsenth.com/neosenth/vihi-job-service/internal/models"
	"git.xsenth.com/neosenth/vihi-job-service/pkg/errutil"
	"github.com/google/uuid"
)

func (s *JobService) ListWorkflowItemsForConversation(ctx context.Context, userID, conversationID uuid.UUID) ([]*jobv1.WorkflowRibbonItem, error) {
	workflows, err := s.workflowRepo.ListActiveByConversation(ctx, conversationID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "list active workflows")
	}
	if len(workflows) == 0 {
		return []*jobv1.WorkflowRibbonItem{}, nil
	}
	filtered := make([]*models.JobWorkflowInstance, 0, len(workflows))
	jobIDs := make([]uuid.UUID, 0, len(workflows))
	bidIDs := make([]uuid.UUID, 0, len(workflows))
	for _, workflow := range workflows {
		if workflow == nil {
			continue
		}
		if workflow.PosterID != userID && workflow.WorkerID != userID {
			continue
		}
		filtered = append(filtered, workflow)
		jobIDs = append(jobIDs, workflow.JobID)
		bidIDs = append(bidIDs, workflow.BidID)
	}
	if len(filtered) == 0 {
		return []*jobv1.WorkflowRibbonItem{}, nil
	}
	jobsByID, err := s.jobRepo.BatchGetByJobIDs(ctx, jobIDs)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "batch load workflow jobs")
	}
	bidsByID, err := s.bidRepo.BatchGetByIDs(ctx, bidIDs)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "batch load workflow bids")
	}
	contentIDs := make([]string, 0, len(filtered))
	for _, workflow := range filtered {
		job := jobsByID[workflow.JobID]
		if job == nil || job.ContentID == uuid.Nil {
			continue
		}
		contentIDs = append(contentIDs, job.ContentID.String())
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

	items := make([]*jobv1.WorkflowRibbonItem, 0, len(filtered))
	for _, workflow := range filtered {
		job := jobsByID[workflow.JobID]
		bid := bidsByID[workflow.BidID]
		if job == nil || bid == nil {
			continue
		}
		card := s.buildWorkflowCardForViewerWithThumbnail(ctx, workflow, job, bid, userID, thumbnailByContentID[job.ContentID.String()])
		item := s.buildWorkflowRibbonItemForViewerWithCard(workflow, job, bid, userID, card)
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

func (s *JobService) loadAndValidateWorkflowActionContext(ctx context.Context, workflowID, jobID, bidID uuid.UUID, expectedVersion int64) (*models.JobWorkflowInstance, *models.Job, *models.Bid, *models.JobOrder, error) {
	workflow, job, bid, order, err := s.loadWorkflowContext(ctx, workflowID)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	if workflow.JobID != jobID || job.ID != jobID {
		return nil, nil, nil, nil, errutil.ErrInvalidInput
	}
	if bidID != uuid.Nil && workflow.BidID != bidID {
		return nil, nil, nil, nil, errutil.ErrInvalidInput
	}
	if expectedVersion > 0 && workflow.Version != expectedVersion {
		return nil, nil, nil, nil, errutil.ErrWorkflowVersionConflict
	}
	return workflow, job, bid, order, nil
}

func (s *JobService) requireLatestAcceptedWorkflowAction(ctx context.Context, workflowID, jobID, bidID uuid.UUID, expectedVersion int64) (*models.JobWorkflowInstance, *models.Job, *models.Bid, *models.JobOrder, error) {
	workflow, job, bid, order, err := s.loadAndValidateWorkflowActionContext(ctx, workflowID, jobID, bidID, expectedVersion)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	latest, err := s.workflowRepo.GetLatestActiveByBidID(ctx, workflow.BidID)
	if err != nil {
		return nil, nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "load latest accepted workflow")
	}
	if latest == nil || latest.ID != workflow.ID || latest.State != models.WorkflowStateAwaitingHire {
		return nil, nil, nil, nil, errutil.ErrWorkflowVersionConflict
	}
	return workflow, job, bid, order, nil
}

func (s *JobService) requireActiveHiredWorkflowAction(ctx context.Context, workflowID, jobID, bidID uuid.UUID, expectedVersion int64) (*models.JobWorkflowInstance, *models.Job, *models.Bid, *models.JobOrder, error) {
	workflow, job, bid, order, err := s.loadAndValidateWorkflowActionContext(ctx, workflowID, jobID, bidID, expectedVersion)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	active, err := s.workflowRepo.GetActiveHiredByJobID(ctx, jobID)
	if err != nil {
		return nil, nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "load active hired workflow")
	}
	if active == nil || active.ID != workflow.ID {
		return nil, nil, nil, nil, errutil.ErrWorkflowVersionConflict
	}
	return workflow, job, bid, order, nil
}

func (s *JobService) StartJob(ctx context.Context, userID, workflowID, jobID uuid.UUID, expectedVersion int64) (*jobv1.WorkflowSnapshot, *models.Job, *models.JobOrder, error) {
	workflow, job, bid, order, err := s.loadWorkflowContext(ctx, workflowID)
	if err != nil {
		return nil, nil, nil, err
	}
	if workflow.JobID != jobID {
		return nil, nil, nil, errutil.ErrInvalidInput
	}
	next := *workflow
	now := time.Now().UTC()
	switch workflow.State {
	case models.WorkflowStateAwaitingWorkerStart:
		if workflow.WorkerID != userID {
			return nil, nil, nil, errutil.ErrNotHiredWorker
		}
		tx, err := s.bidRepo.BeginTx(ctx)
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
			if execErr := s.orderRepo.MarkWorkerAcknowledgedTx(ctx, tx, job.ID); execErr != nil {
				return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "acknowledge worker start request")
			}
		}
		if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
			EventType: workflowEventTypeStartRequested,
			ActorID:   userID,
			Workflow:  updated,
			Job:       job,
			Bid:       bid,
			Milestone: workflowMilestoneCard(updated, job, bid, "Start requested", "The worker asked to start the job and is waiting for poster approval."),
		}); err != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue start request workflow projection")
		}
		if err := tx.Commit(); err != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "commit workflow start request")
		}
		order, _ = s.orderRepo.GetByJobID(ctx, job.ID)
		return s.workflowSnapshotForViewer(ctx, userID, updated, job, bid, ""), job, order, nil
	case models.WorkflowStateAwaitingStartApproval:
		if workflow.PosterID != userID {
			return nil, nil, nil, errutil.ErrNotJobPoster
		}
		tx, err := s.bidRepo.BeginTx(ctx)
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
			Job:       job,
			Bid:       bid,
			Milestone: workflowMilestoneCard(updated, job, bid, "Job started", "The poster approved the start request and marked this job in progress."),
		}); err != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue start approval workflow projection")
		}
		if err := tx.Commit(); err != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "commit start approval")
		}
		return s.workflowSnapshotForViewer(ctx, userID, updated, job, bid, ""), job, order, nil
	default:
		return nil, nil, nil, errutil.ErrInvalidWorkflowTransition
	}
}

func (s *JobService) RequestJobCompletion(ctx context.Context, userID, workflowID, jobID uuid.UUID, summary string, expectedVersion int64) (*jobv1.WorkflowSnapshot, *models.Job, *models.JobOrder, error) {
	workflow, job, bid, order, err := s.loadWorkflowContext(ctx, workflowID)
	if err != nil {
		return nil, nil, nil, err
	}
	if workflow.WorkerID != userID {
		return nil, nil, nil, errutil.ErrNotHiredWorker
	}
	if workflow.JobID != jobID {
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
	tx, err := s.bidRepo.BeginTx(ctx)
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
		Job:       job,
		Bid:       bid,
		Milestone: workflowMilestoneCard(updated, job, bid, "Completion requested", "The worker requested completion for this job."),
	}); err != nil {
		return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue completion request projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "commit request completion tx")
	}
	return s.workflowSnapshotForViewer(ctx, userID, updated, job, bid, ""), job, order, nil
}

func (s *JobService) RequestJobCancellation(ctx context.Context, userID, workflowID, jobID uuid.UUID, reason string, expectedVersion int64) (*jobv1.WorkflowSnapshot, *models.Job, *models.JobOrder, error) {
	workflow, job, bid, order, err := s.loadWorkflowContext(ctx, workflowID)
	if err != nil {
		return nil, nil, nil, err
	}
	if workflow.JobID != jobID {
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
	tx, err := s.bidRepo.BeginTx(ctx)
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
		Job:       job,
		Bid:       bid,
		Milestone: workflowMilestoneCard(updated, job, bid, "Cancellation requested", "Cancellation was requested and this workflow is now waiting for support resolution."),
	}); err != nil {
		return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue cancellation request projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "commit request cancellation tx")
	}
	return s.workflowSnapshotForViewer(ctx, userID, updated, job, bid, ""), job, order, nil
}

func (s *JobService) ExecuteWorkflowAction(
	ctx context.Context,
	userID, workflowID, jobID, bidID uuid.UUID,
	actionType jobv1.JobWorkflowActionType,
	expectedVersion int64,
	happyCode string,
	reason string,
	reopenJob bool,
) (*jobv1.WorkflowSnapshot, *models.Job, *models.Bid, *models.JobOrder, bool, error) {
	switch actionType {
	case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_HIRE:
		if _, _, _, _, err := s.requireLatestAcceptedWorkflowAction(ctx, workflowID, jobID, bidID, expectedVersion); err != nil {
			return nil, nil, nil, nil, false, err
		}
		job, bid, err := s.HireBidder(ctx, userID, bidID)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, _, order, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, job, bid, nil, false, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, job, bid, ""), job, bid, order, false, nil
	case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_REJECT:
		if _, _, _, _, err := s.requireLatestAcceptedWorkflowAction(ctx, workflowID, jobID, bidID, expectedVersion); err != nil {
			return nil, nil, nil, nil, false, err
		}
		if err := s.RejectBid(ctx, userID, bidID); err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, job, bid, order, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, job, bid, ""), job, bid, order, false, nil
	case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_START_JOB:
		snapshot, job, order, err := s.StartJob(ctx, userID, workflowID, jobID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		bid, _ := s.bidRepo.GetByID(ctx, bidID)
		return snapshot, job, bid, order, false, nil
	case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_REQUEST_COMPLETION:
		snapshot, job, order, err := s.RequestJobCompletion(ctx, userID, workflowID, jobID, reason, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		bid, _ := s.bidRepo.GetByID(ctx, bidID)
		return snapshot, job, bid, order, false, nil
	case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_ISSUE_HAPPY_CODE:
		code, job, order, err := s.issueHappyCodeForWorkflowAction(ctx, userID, workflowID, jobID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, bid, _, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, job, nil, order, false, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, job, bid, code), job, bid, order, false, nil
	case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_VIEW_HAPPY_CODE:
		code, job, order, err := s.getHappyCodeForWorkflowAction(ctx, userID, workflowID, jobID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, bid, _, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, job, nil, order, false, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, job, bid, code), job, bid, order, false, nil
	case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_REGENERATE_HAPPY_CODE:
		code, job, order, err := s.regenerateHappyCodeForWorkflowAction(ctx, userID, workflowID, jobID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, bid, _, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, job, nil, order, false, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, job, bid, code), job, bid, order, false, nil
	case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_RESEND_HAPPY_CODE:
		job, order, err := s.resendHappyCodeForWorkflowAction(ctx, userID, workflowID, jobID, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, bid, _, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, job, nil, order, false, err
		}
		code, _, _, codeErr := s.getHappyCodeForWorkflowAction(ctx, userID, workflowID, jobID, expectedVersion)
		if codeErr != nil {
			code = ""
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, job, bid, code), job, bid, order, false, nil
	case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_ENTER_HAPPY_CODE:
		job, err := s.completeJobWithHappyCodeForWorkflowAction(ctx, userID, workflowID, jobID, expectedVersion, happyCode)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, bid, order, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, job, nil, nil, false, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, job, bid, ""), job, bid, order, false, nil
	case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_CANCEL_AND_REOPEN,
		jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_CANCEL_JOB:
		job, reopened, err := s.cancelHiringForWorkflowAction(ctx, userID, workflowID, jobID, expectedVersion, reason, actionType == jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_CANCEL_AND_REOPEN || reopenJob)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, bid, order, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, job, nil, nil, reopened, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, job, bid, ""), job, bid, order, reopened, nil
	case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_BACK_OUT:
		job, err := s.workerCancelAfterHireForWorkflowAction(ctx, userID, workflowID, jobID, expectedVersion, reason)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, bid, order, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, job, nil, nil, true, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, job, bid, ""), job, bid, order, true, nil
	case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_REQUEST_CANCELLATION:
		snapshot, job, order, err := s.RequestJobCancellation(ctx, userID, workflowID, jobID, reason, expectedVersion)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		bid, _ := s.bidRepo.GetByID(ctx, bidID)
		return snapshot, job, bid, order, false, nil
	default:
		return nil, nil, nil, nil, false, errutil.ErrInvalidWorkflowTransition
	}
}
