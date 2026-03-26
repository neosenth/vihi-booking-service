package service

import (
	"context"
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
	items := make([]*jobv1.WorkflowRibbonItem, 0, len(workflows))
	for _, workflow := range workflows {
		if workflow == nil {
			continue
		}
		if workflow.PosterID != userID && workflow.WorkerID != userID {
			continue
		}
		job, err := s.jobRepo.GetByID(ctx, workflow.JobID)
		if err != nil || job == nil {
			continue
		}
		bid, err := s.bidRepo.GetByID(ctx, workflow.BidID)
		if err != nil || bid == nil {
			continue
		}
		items = append(items, s.buildWorkflowRibbonItemForViewer(ctx, workflow, job, bid, userID))
	}
	sort.SliceStable(items, func(i, j int) bool {
		if items[i].GetRequiresAttention() != items[j].GetRequiresAttention() {
			return items[i].GetRequiresAttention()
		}
		return items[i].GetSortUpdatedAt() > items[j].GetSortUpdatedAt()
	})
	return items, nil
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
		next.State = models.WorkflowStateAwaitingStartApproval
		updated, err := s.workflowRepo.UpdateState(ctx, workflow.ID, expectedVersion, &next)
		if err != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "request workflow start")
		}
		if updated == nil {
			return nil, nil, nil, errutil.ErrWorkflowVersionConflict
		}
		if order != nil && !order.WorkerAcknowledgedAt.Valid {
			if _, execErr := s.bidRepo.DB().ExecContext(ctx, `
				UPDATE job_orders
				SET worker_acknowledged_at = NOW(), updated_at = NOW()
				WHERE job_id = $1
			`, job.ID); execErr == nil {
				order, _ = s.orderRepo.GetByJobID(ctx, job.ID)
			}
		}
		s.syncWorkflowProjection(ctx, userID, updated, job, bid, workflowMilestoneCard(updated, job, bid, "Start requested", "The worker asked to start the job and is waiting for poster approval."))
		return s.workflowSnapshotForViewer(ctx, userID, updated, job, bid, ""), job, order, nil
	case models.WorkflowStateAwaitingStartApproval:
		if workflow.PosterID != userID {
			return nil, nil, nil, errutil.ErrNotJobPoster
		}
		next.State = models.WorkflowStateInProgress
		next.StartedAt = makeNullTime(now)
		updated, err := s.workflowRepo.UpdateState(ctx, workflow.ID, expectedVersion, &next)
		if err != nil {
			return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "approve workflow start")
		}
		if updated == nil {
			return nil, nil, nil, errutil.ErrWorkflowVersionConflict
		}
		s.syncWorkflowProjection(ctx, userID, updated, job, bid, workflowMilestoneCard(updated, job, bid, "Job started", "The poster approved the start request and marked this job in progress."))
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
	updated, err := s.workflowRepo.UpdateState(ctx, workflow.ID, expectedVersion, &next)
	if err != nil {
		return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "request completion")
	}
	if updated == nil {
		return nil, nil, nil, errutil.ErrWorkflowVersionConflict
	}
	s.syncWorkflowProjection(ctx, userID, updated, job, bid, workflowMilestoneCard(updated, job, bid, "Completion requested", "The worker requested completion for this job."))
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
	updated, err := s.workflowRepo.UpdateState(ctx, workflow.ID, expectedVersion, &next)
	if err != nil {
		return nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "request cancellation")
	}
	if updated == nil {
		return nil, nil, nil, errutil.ErrWorkflowVersionConflict
	}
	s.syncWorkflowProjection(ctx, userID, updated, job, bid, workflowMilestoneCard(updated, job, bid, "Cancellation requested", "Cancellation was requested and this workflow is now waiting for support resolution."))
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
		code, job, order, err := s.IssueHappyCode(ctx, userID, jobID)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, bid, _, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, job, nil, order, false, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, job, bid, code), job, bid, order, false, nil
	case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_VIEW_HAPPY_CODE:
		code, job, order, err := s.GetHappyCodeForPoster(ctx, userID, jobID)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, bid, _, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, job, nil, order, false, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, job, bid, code), job, bid, order, false, nil
	case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_REGENERATE_HAPPY_CODE:
		code, job, order, err := s.RegenerateHappyCode(ctx, userID, jobID)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, bid, _, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, job, nil, order, false, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, job, bid, code), job, bid, order, false, nil
	case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_RESEND_HAPPY_CODE:
		job, order, err := s.ResendHappyCode(ctx, userID, jobID)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, bid, _, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, job, nil, order, false, err
		}
		code, _, _, codeErr := s.GetHappyCodeForPoster(ctx, userID, jobID)
		if codeErr != nil {
			code = ""
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, job, bid, code), job, bid, order, false, nil
	case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_ENTER_HAPPY_CODE:
		job, err := s.CompleteJobWithHappyCode(ctx, userID, jobID, happyCode)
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
		job, reopened, err := s.CancelHiring(ctx, userID, jobID, reason, actionType == jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_CANCEL_AND_REOPEN || reopenJob)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		workflow, _, bid, order, err := s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			return nil, job, nil, nil, reopened, err
		}
		return s.workflowSnapshotForViewer(ctx, userID, workflow, job, bid, ""), job, bid, order, reopened, nil
	case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_BACK_OUT:
		job, err := s.WorkerCancelAfterHire(ctx, userID, jobID, reason)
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
