package service

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	jobv1 "git.xsenth.com/neosenth/vihi-gen-go/job/v1"
	"git.xsenth.com/neosenth/vihi-job-service/internal/models"
	"git.xsenth.com/neosenth/vihi-job-service/pkg/errutil"
	"github.com/google/uuid"
)

func workflowStateToProto(state string) jobv1.JobWorkflowState {
	switch state {
	case models.WorkflowStateAwaitingHire:
		return jobv1.JobWorkflowState_JOB_WORKFLOW_STATE_AWAITING_HIRE
	case models.WorkflowStateAwaitingWorkerStart:
		return jobv1.JobWorkflowState_JOB_WORKFLOW_STATE_AWAITING_WORKER_START
	case models.WorkflowStateAwaitingStartApproval:
		return jobv1.JobWorkflowState_JOB_WORKFLOW_STATE_AWAITING_START_APPROVAL
	case models.WorkflowStateInProgress:
		return jobv1.JobWorkflowState_JOB_WORKFLOW_STATE_IN_PROGRESS
	case models.WorkflowStateCompletionRequested:
		return jobv1.JobWorkflowState_JOB_WORKFLOW_STATE_COMPLETION_REQUESTED
	case models.WorkflowStateHappyCodeIssued:
		return jobv1.JobWorkflowState_JOB_WORKFLOW_STATE_HAPPY_CODE_ISSUED
	case models.WorkflowStateCompleted:
		return jobv1.JobWorkflowState_JOB_WORKFLOW_STATE_COMPLETED
	case models.WorkflowStateCancelledByPoster:
		return jobv1.JobWorkflowState_JOB_WORKFLOW_STATE_CANCELLED_BY_POSTER
	case models.WorkflowStateCancelledByWorker:
		return jobv1.JobWorkflowState_JOB_WORKFLOW_STATE_CANCELLED_BY_WORKER
	case models.WorkflowStateCancellationRequestedPoster:
		return jobv1.JobWorkflowState_JOB_WORKFLOW_STATE_CANCELLATION_REQUESTED_BY_POSTER
	case models.WorkflowStateCancellationRequestedWorker:
		return jobv1.JobWorkflowState_JOB_WORKFLOW_STATE_CANCELLATION_REQUESTED_BY_WORKER
	case models.WorkflowStateSuperseded:
		return jobv1.JobWorkflowState_JOB_WORKFLOW_STATE_SUPERSEDED
	default:
		return jobv1.JobWorkflowState_JOB_WORKFLOW_STATE_UNSPECIFIED
	}
}

func workflowViewerRole(workflow *models.JobWorkflowInstance, viewerID uuid.UUID) jobv1.JobWorkflowViewerRole {
	if workflow == nil {
		return jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_UNSPECIFIED
	}
	switch viewerID {
	case workflow.PosterID:
		return jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_POSTER
	case workflow.WorkerID:
		return jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_WORKER
	default:
		return jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_UNSPECIFIED
	}
}

func workflowAction(actionType jobv1.JobWorkflowActionType, label string, style jobv1.WorkflowActionStyle, confirmTitle, confirmBody string) *jobv1.WorkflowAction {
	out := &jobv1.WorkflowAction{
		ActionType: actionType,
		Label:      label,
		Style:      style,
	}
	if strings.TrimSpace(confirmTitle) != "" || strings.TrimSpace(confirmBody) != "" {
		out.RequiresConfirmation = true
		out.ConfirmationTitle = strings.TrimSpace(confirmTitle)
		out.ConfirmationBody = strings.TrimSpace(confirmBody)
	}
	return out
}

func workflowStateLabel(state string) string {
	switch state {
	case models.WorkflowStateAwaitingHire:
		return "Awaiting hire"
	case models.WorkflowStateAwaitingWorkerStart:
		return "Awaiting worker start"
	case models.WorkflowStateAwaitingStartApproval:
		return "Awaiting start approval"
	case models.WorkflowStateInProgress:
		return "In progress"
	case models.WorkflowStateCompletionRequested:
		return "Completion requested"
	case models.WorkflowStateHappyCodeIssued:
		return "Happy code issued"
	case models.WorkflowStateCompleted:
		return "Completed"
	case models.WorkflowStateCancelledByPoster:
		return "Cancelled by poster"
	case models.WorkflowStateCancelledByWorker:
		return "Cancelled by worker"
	case models.WorkflowStateCancellationRequestedPoster:
		return "Poster requested cancellation"
	case models.WorkflowStateCancellationRequestedWorker:
		return "Worker requested cancellation"
	case models.WorkflowStateSuperseded:
		return "Position closed"
	default:
		return "Workflow update"
	}
}

func workflowProjectionKey(workflowID uuid.UUID, viewerID uuid.UUID) string {
	return fmt.Sprintf("workflow:%s:viewer:%s:active", workflowID.String(), viewerID.String())
}

func (s *JobService) hasUserRatedJob(ctx context.Context, jobID, userID uuid.UUID) bool {
	if s.ratingRepo == nil {
		return false
	}
	exists, err := s.ratingRepo.ExistsByJobAndRater(ctx, jobID, userID)
	return err == nil && exists
}

func (s *JobService) workflowActionsForViewer(
	ctx context.Context,
	workflow *models.JobWorkflowInstance,
	job *models.Job,
	viewerID uuid.UUID,
) (primary *jobv1.WorkflowAction, secondary []*jobv1.WorkflowAction, requiresAttention bool) {
	role := workflowViewerRole(workflow, viewerID)
	switch workflow.State {
	case models.WorkflowStateAwaitingHire:
		if role == jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_POSTER {
			return workflowAction(jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_HIRE, "Hire", jobv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				[]*jobv1.WorkflowAction{
					workflowAction(jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_REJECT, "Reject", jobv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_DESTRUCTIVE, "Reject bid?", "This closes this accepted bid path."),
				},
				true
		}
	case models.WorkflowStateAwaitingWorkerStart:
		if role == jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_WORKER {
			return workflowAction(jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_START_JOB, "Request Start", jobv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				[]*jobv1.WorkflowAction{
					workflowAction(jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_BACK_OUT, "Back Out", jobv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_DESTRUCTIVE, "Back out of this job?", "The job will reopen and this hire attempt will end."),
				},
				true
		}
		if role == jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_POSTER {
			return nil,
				[]*jobv1.WorkflowAction{
					workflowAction(jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_CANCEL_AND_REOPEN, "Cancel & Reopen", jobv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_DESTRUCTIVE, "Cancel hire and reopen job?", "The hired worker will be removed and the job will reopen."),
					workflowAction(jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_CANCEL_JOB, "Cancel Job", jobv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_DESTRUCTIVE, "Cancel this job?", "This closes the job instead of reopening it."),
				},
				false
		}
	case models.WorkflowStateAwaitingStartApproval:
		if role == jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_POSTER {
			return workflowAction(jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_START_JOB, "Approve Start", jobv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				[]*jobv1.WorkflowAction{
					workflowAction(jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_CANCEL_AND_REOPEN, "Cancel & Reopen", jobv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_DESTRUCTIVE, "Cancel hire and reopen job?", "The hired worker will be removed and the job will reopen."),
					workflowAction(jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_CANCEL_JOB, "Cancel Job", jobv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_DESTRUCTIVE, "Cancel this job?", "This closes the job instead of reopening it."),
				},
				true
		}
		if role == jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_WORKER {
			return nil,
				[]*jobv1.WorkflowAction{
					workflowAction(jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_BACK_OUT, "Back Out", jobv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_DESTRUCTIVE, "Back out of this job?", "The job will reopen and this hire attempt will end."),
				},
				false
		}
	case models.WorkflowStateInProgress:
		if role == jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_WORKER {
			return workflowAction(jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_REQUEST_COMPLETION, "Request Completion", jobv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				[]*jobv1.WorkflowAction{
					workflowAction(jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_REQUEST_CANCELLATION, "Request Cancellation", jobv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_SECONDARY, "", ""),
				},
				true
		}
		if role == jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_POSTER {
			return nil,
				[]*jobv1.WorkflowAction{
					workflowAction(jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_REQUEST_CANCELLATION, "Request Cancellation", jobv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_SECONDARY, "", ""),
				},
				false
		}
	case models.WorkflowStateCompletionRequested:
		if role == jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_POSTER {
			return workflowAction(jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_ISSUE_HAPPY_CODE, "Issue Happy Code", jobv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				[]*jobv1.WorkflowAction{
					workflowAction(jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_REQUEST_CANCELLATION, "Request Cancellation", jobv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_SECONDARY, "", ""),
				},
				true
		}
	case models.WorkflowStateHappyCodeIssued:
		if role == jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_POSTER {
			return workflowAction(jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_VIEW_HAPPY_CODE, "View Code", jobv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				[]*jobv1.WorkflowAction{
					workflowAction(jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_REGENERATE_HAPPY_CODE, "Regenerate", jobv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_SECONDARY, "", ""),
					workflowAction(jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_RESEND_HAPPY_CODE, "Resend", jobv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_SECONDARY, "", ""),
				},
				true
		}
		if role == jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_WORKER {
			return workflowAction(jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_ENTER_HAPPY_CODE, "Enter Code", jobv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				nil,
				true
		}
	case models.WorkflowStateCompleted:
		if !s.hasUserRatedJob(ctx, job.ID, viewerID) {
			return workflowAction(jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_RATE_NOW, "Rate Now", jobv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""), nil, true
		}
	}
	return nil, nil, false
}

func (s *JobService) buildWorkflowCardForViewer(
	ctx context.Context,
	workflow *models.JobWorkflowInstance,
	job *models.Job,
	bid *models.Bid,
	viewerID uuid.UUID,
) *jobv1.WorkflowCard {
	primary, secondary, requiresAttention := s.workflowActionsForViewer(ctx, workflow, job, viewerID)
	actions := make([]*jobv1.WorkflowAction, 0, 1+len(secondary))
	if primary != nil {
		actions = append(actions, primary)
	}
	actions = append(actions, secondary...)

	role := workflowViewerRole(workflow, viewerID)
	body := workflowStateLabel(workflow.State)
	switch workflow.State {
	case models.WorkflowStateAwaitingHire:
		if role == jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_POSTER {
			body = "You accepted this bid. Choose whether to hire or reject this path."
		} else {
			body = "Your bid was accepted. The poster still needs to hire you."
		}
	case models.WorkflowStateAwaitingWorkerStart:
		if role == jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_WORKER {
			body = "You were hired. Request start when you are ready to begin."
		} else {
			body = "Waiting for the worker to request the job start."
		}
	case models.WorkflowStateAwaitingStartApproval:
		if role == jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_POSTER {
			body = "The worker requested to start. Approve to mark the job in progress."
		} else {
			body = "Start requested. Waiting for the poster to approve the job start."
		}
	case models.WorkflowStateInProgress:
		if role == jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_WORKER {
			body = "Work is in progress. Request completion when you are done."
		} else {
			body = "The worker marked this job as started."
		}
	case models.WorkflowStateCompletionRequested:
		if role == jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_POSTER {
			body = "The worker requested completion. Issue the happy code to finish the flow."
		} else {
			body = "Completion requested. Waiting for the poster to issue a happy code."
		}
	case models.WorkflowStateHappyCodeIssued:
		if role == jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_POSTER {
			body = "Happy code issued. You can view, regenerate, or resend it."
		} else {
			body = "A happy code was issued. Enter it to complete the job."
		}
	case models.WorkflowStateCompleted:
		body = "This workflow is complete."
	case models.WorkflowStateSuperseded:
		body = "Another accepted bid path was chosen for this job."
	case models.WorkflowStateCancelledByPoster, models.WorkflowStateCancelledByWorker:
		body = "This workflow was cancelled."
	case models.WorkflowStateCancellationRequestedPoster, models.WorkflowStateCancellationRequestedWorker:
		body = "Cancellation was requested. Waiting for support resolution."
	}

	cardKind := jobv1.WorkflowCardKind_WORKFLOW_CARD_KIND_INFORMATIONAL
	if len(actions) > 0 {
		cardKind = jobv1.WorkflowCardKind_WORKFLOW_CARD_KIND_ACTIONABLE
	}
	if models.IsWorkflowTerminal(workflow.State) {
		cardKind = jobv1.WorkflowCardKind_WORKFLOW_CARD_KIND_INFORMATIONAL
	}

	thumbnailURL := s.jobVideoThumbnailURL(ctx, job.VideoID)
	return &jobv1.WorkflowCard{
		WorkflowInstanceId: workflow.ID.String(),
		JobId:              job.ID.String(),
		BidId:              bid.ID.String(),
		ConversationId:     workflow.ConversationID.String(),
		ViewerRole:         role,
		WorkflowState:      workflowStateToProto(workflow.State),
		Version:            workflow.Version,
		CardKind:           cardKind,
		ProjectionKey:      workflowProjectionKey(workflow.ID, viewerID),
		Title:              job.Title,
		Body:               body,
		JobTitle:           job.Title,
		StateLabel:         workflowStateLabel(workflow.State),
		Price:              bid.Amount,
		Currency:           bid.Currency,
		MediaUrl:           thumbnailURL,
		VideoId:            job.VideoID.String(),
		RequiresAttention:  requiresAttention,
		Actions:            actions,
		UpdatedAt:          workflow.UpdatedAt.UnixMilli(),
		IsTerminal:         models.IsWorkflowTerminal(workflow.State),
	}
}

func (s *JobService) buildWorkflowRibbonItemForViewer(
	ctx context.Context,
	workflow *models.JobWorkflowInstance,
	job *models.Job,
	bid *models.Bid,
	viewerID uuid.UUID,
) *jobv1.WorkflowRibbonItem {
	card := s.buildWorkflowCardForViewer(ctx, workflow, job, bid, viewerID)
	var primary *jobv1.WorkflowAction
	var secondary []*jobv1.WorkflowAction
	if len(card.Actions) > 0 {
		primary = card.Actions[0]
	}
	if len(card.Actions) > 1 {
		secondary = card.Actions[1:]
	}
	description := strings.TrimSpace(job.Description.String)
	truncated := description
	if len(truncated) > maxTruncatedDescLen {
		truncated = truncated[:maxTruncatedDescLen] + "..."
	}
	locationName := strings.TrimSpace(job.LocationName.String)
	scheduled := int64(0)
	if job.JobStartBy.Valid {
		scheduled = job.JobStartBy.Time.UnixMilli()
	}
	return &jobv1.WorkflowRibbonItem{
		WorkflowInstanceId:   workflow.ID.String(),
		JobId:                job.ID.String(),
		BidId:                bid.ID.String(),
		ConversationId:       workflow.ConversationID.String(),
		ViewerRole:           workflowViewerRole(workflow, viewerID),
		WorkflowState:        workflowStateToProto(workflow.State),
		Version:              workflow.Version,
		Title:                job.Title,
		Description:          description,
		TruncatedDescription: truncated,
		StateLabel:           workflowStateLabel(workflow.State),
		MediaUrl:             card.MediaUrl,
		VideoId:              job.VideoID.String(),
		IsUrgent:             job.Urgency == models.JobUrgencyUrgent,
		LocationName:         locationName,
		ScheduledTime:        scheduled,
		Price:                bid.Amount,
		Currency:             bid.Currency,
		PrimaryAction:        primary,
		SecondaryActions:     secondary,
		RequiresAttention:    card.RequiresAttention,
		SortUpdatedAt:        workflow.UpdatedAt.UnixMilli(),
		IsTerminal:           card.IsTerminal,
	}
}

func workflowMilestoneCard(workflow *models.JobWorkflowInstance, job *models.Job, bid *models.Bid, title, body string) *jobv1.WorkflowCard {
	if workflow == nil || job == nil || bid == nil {
		return nil
	}
	return &jobv1.WorkflowCard{
		WorkflowInstanceId: workflow.ID.String(),
		JobId:              job.ID.String(),
		BidId:              bid.ID.String(),
		ConversationId:     workflow.ConversationID.String(),
		WorkflowState:      workflowStateToProto(workflow.State),
		Version:            workflow.Version,
		CardKind:           jobv1.WorkflowCardKind_WORKFLOW_CARD_KIND_MILESTONE,
		ProjectionKey:      fmt.Sprintf("workflow:%s:milestone:%d", workflow.ID.String(), workflow.Version),
		Title:              title,
		Body:               body,
		JobTitle:           job.Title,
		StateLabel:         workflowStateLabel(workflow.State),
		Price:              bid.Amount,
		Currency:           bid.Currency,
		UpdatedAt:          time.Now().UnixMilli(),
		IsTerminal:         models.IsWorkflowTerminal(workflow.State),
	}
}

func (s *JobService) syncWorkflowProjection(
	ctx context.Context,
	actorID uuid.UUID,
	workflow *models.JobWorkflowInstance,
	job *models.Job,
	bid *models.Bid,
	milestone *jobv1.WorkflowCard,
) {
	if workflow == nil || job == nil || bid == nil || workflow.ConversationID == uuid.Nil || s.chatClient == nil {
		return
	}

	posterCard := s.buildWorkflowCardForViewer(ctx, workflow, job, bid, workflow.PosterID)
	if posterCard != nil {
		_, err := s.chatClient.UpsertWorkflowCard(
			ctx,
			workflow.ConversationID.String(),
			actorID.String(),
			workflow.PosterID.String(),
			job.ID.String(),
			workflow.ID.String(),
			posterCard.GetProjectionKey(),
			workflow.PosterID.String(),
			workflow.Version,
			posterCard,
		)
		if err != nil {
			fmt.Printf("[Workflow] WARNING: poster smart card upsert failed workflow=%s err=%v\n", workflow.ID, err)
		}
	}

	workerCard := s.buildWorkflowCardForViewer(ctx, workflow, job, bid, workflow.WorkerID)
	if workerCard != nil {
		_, err := s.chatClient.UpsertWorkflowCard(
			ctx,
			workflow.ConversationID.String(),
			actorID.String(),
			workflow.WorkerID.String(),
			job.ID.String(),
			workflow.ID.String(),
			workerCard.GetProjectionKey(),
			workflow.WorkerID.String(),
			workflow.Version,
			workerCard,
		)
		if err != nil {
			fmt.Printf("[Workflow] WARNING: worker smart card upsert failed workflow=%s err=%v\n", workflow.ID, err)
		}
	}

	if milestone != nil {
		if _, err := s.chatClient.SendWorkflowMilestone(
			ctx,
			workflow.ConversationID.String(),
			actorID.String(),
			"",
			"workflow_milestone_v2",
			job.ID.String(),
			workflow.ID.String(),
			"",
			milestone,
		); err != nil {
			fmt.Printf("[Workflow] WARNING: workflow milestone send failed workflow=%s err=%v\n", workflow.ID, err)
		}
	}
}

func (s *JobService) workflowSnapshotForViewer(
	ctx context.Context,
	viewerID uuid.UUID,
	workflow *models.JobWorkflowInstance,
	job *models.Job,
	bid *models.Bid,
	displayHappyCode string,
) *jobv1.WorkflowSnapshot {
	card := s.buildWorkflowCardForViewer(ctx, workflow, job, bid, viewerID)
	cards := make([]*jobv1.WorkflowCard, 0, 1)
	if card != nil {
		cards = append(cards, card)
	}
	return &jobv1.WorkflowSnapshot{
		RibbonItem:       s.buildWorkflowRibbonItemForViewer(ctx, workflow, job, bid, viewerID),
		Cards:            cards,
		DisplayHappyCode: strings.TrimSpace(displayHappyCode),
	}
}

func (s *JobService) ensureAcceptedWorkflow(ctx context.Context, job *models.Job, bid *models.Bid) (*models.JobWorkflowInstance, error) {
	if s.workflowRepo == nil {
		return nil, errutil.ErrUnavailable
	}
	existing, err := s.workflowRepo.GetLatestActiveByBidID(ctx, bid.ID)
	if err != nil {
		return nil, err
	}
	if existing != nil {
		return existing, nil
	}
	if !bid.ConversationID.Valid {
		return nil, errutil.WrapError(errutil.ErrInvalidInput, "accepted bid missing conversation")
	}
	return s.workflowRepo.Create(ctx, &models.JobWorkflowInstance{
		JobID:          job.ID,
		BidID:          bid.ID,
		ConversationID: bid.ConversationID.UUID,
		PosterID:       job.PosterID,
		WorkerID:       bid.BidderID,
		State:          models.WorkflowStateAwaitingHire,
		Version:        1,
	})
}

func (s *JobService) loadWorkflowContext(ctx context.Context, workflowID uuid.UUID) (*models.JobWorkflowInstance, *models.Job, *models.Bid, *models.JobOrder, error) {
	if s.workflowRepo == nil {
		return nil, nil, nil, nil, errutil.ErrUnavailable
	}
	workflow, err := s.workflowRepo.GetByID(ctx, workflowID)
	if err != nil {
		return nil, nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "get workflow")
	}
	if workflow == nil {
		return nil, nil, nil, nil, errutil.ErrNotFound
	}
	job, err := s.jobRepo.GetByID(ctx, workflow.JobID)
	if err != nil {
		return nil, nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "get workflow job")
	}
	if job == nil {
		return nil, nil, nil, nil, errutil.ErrNotFound
	}
	bid, err := s.bidRepo.GetByID(ctx, workflow.BidID)
	if err != nil {
		return nil, nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "get workflow bid")
	}
	if bid == nil {
		return nil, nil, nil, nil, errutil.ErrNotFound
	}
	order, err := s.orderRepo.GetByJobID(ctx, workflow.JobID)
	if err != nil {
		return nil, nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "get workflow order")
	}
	return workflow, job, bid, order, nil
}

func makeNullString(value string) sql.NullString {
	value = strings.TrimSpace(value)
	return sql.NullString{String: value, Valid: value != ""}
}

func makeNullTime(value time.Time) sql.NullTime {
	if value.IsZero() {
		return sql.NullTime{}
	}
	return sql.NullTime{Time: value, Valid: true}
}
