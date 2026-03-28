package service

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"git.xsenth.com/neosenth/vihi-gig-service/pkg/errutil"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

func workflowStateToProto(state string) gigv1.GigWorkflowState {
	switch state {
	case models.WorkflowStateAwaitingHire:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_AWAITING_HIRE
	case models.WorkflowStateAwaitingWorkerStart:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_AWAITING_WORKER_START
	case models.WorkflowStateAwaitingStartApproval:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_AWAITING_START_APPROVAL
	case models.WorkflowStateInProgress:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_IN_PROGRESS
	case models.WorkflowStateCompletionRequested:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_COMPLETION_REQUESTED
	case models.WorkflowStateHappyCodeIssued:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_HAPPY_CODE_ISSUED
	case models.WorkflowStateCompleted:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_COMPLETED
	case models.WorkflowStateCancelledByPoster:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_CANCELLED_BY_POSTER
	case models.WorkflowStateCancelledByWorker:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_CANCELLED_BY_WORKER
	case models.WorkflowStateCancellationRequestedPoster:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_CANCELLATION_REQUESTED_BY_POSTER
	case models.WorkflowStateCancellationRequestedWorker:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_CANCELLATION_REQUESTED_BY_WORKER
	case models.WorkflowStateSuperseded:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_SUPERSEDED
	default:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_UNSPECIFIED
	}
}

func workflowViewerRole(workflow *models.GigWorkflowInstance, viewerID uuid.UUID) gigv1.GigWorkflowViewerRole {
	if workflow == nil {
		return gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_UNSPECIFIED
	}
	switch viewerID {
	case workflow.PosterID:
		return gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_POSTER
	case workflow.WorkerID:
		return gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_WORKER
	default:
		return gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_UNSPECIFIED
	}
}

func workflowAction(actionType gigv1.GigWorkflowActionType, label string, style gigv1.WorkflowActionStyle, confirmTitle, confirmBody string) *gigv1.WorkflowAction {
	out := &gigv1.WorkflowAction{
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

func (s *GigService) hasUserRatedGig(ctx context.Context, gigID, userID uuid.UUID) bool {
	if s.ratingRepo == nil {
		return false
	}
	exists, err := s.ratingRepo.ExistsByGigAndRater(ctx, gigID, userID)
	return err == nil && exists
}

func (s *GigService) workflowActionsForViewer(
	ctx context.Context,
	workflow *models.GigWorkflowInstance,
	gig *models.Gig,
	viewerID uuid.UUID,
) (primary *gigv1.WorkflowAction, secondary []*gigv1.WorkflowAction, requiresAttention bool) {
	role := workflowViewerRole(workflow, viewerID)
	switch workflow.State {
	case models.WorkflowStateAwaitingHire:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_POSTER {
			return workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_HIRE, "Hire", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				[]*gigv1.WorkflowAction{
					workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REJECT, "Reject", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_DESTRUCTIVE, "Reject quote?", "This closes this accepted quote path."),
				},
				true
		}
	case models.WorkflowStateAwaitingWorkerStart:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_WORKER {
			return workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_START_GIG, "Request Start", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				[]*gigv1.WorkflowAction{
					workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_BACK_OUT, "Back Out", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_DESTRUCTIVE, "Back out of this gig?", "The gig will reopen and this hire attempt will end."),
				},
				true
		}
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_POSTER {
			return nil,
				[]*gigv1.WorkflowAction{
					workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_CANCEL_AND_REOPEN, "Cancel & Reopen", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_DESTRUCTIVE, "Cancel hire and reopen gig?", "The hired worker will be removed and the gig will reopen."),
					workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_CANCEL_GIG, "Cancel Gig", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_DESTRUCTIVE, "Cancel this gig?", "This closes the gig instead of reopening it."),
				},
				false
		}
	case models.WorkflowStateAwaitingStartApproval:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_POSTER {
			return workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_START_GIG, "Approve Start", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				[]*gigv1.WorkflowAction{
					workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_CANCEL_AND_REOPEN, "Cancel & Reopen", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_DESTRUCTIVE, "Cancel hire and reopen gig?", "The hired worker will be removed and the gig will reopen."),
					workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_CANCEL_GIG, "Cancel Gig", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_DESTRUCTIVE, "Cancel this gig?", "This closes the gig instead of reopening it."),
				},
				true
		}
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_WORKER {
			return nil,
				[]*gigv1.WorkflowAction{
					workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_BACK_OUT, "Back Out", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_DESTRUCTIVE, "Back out of this gig?", "The gig will reopen and this hire attempt will end."),
				},
				false
		}
	case models.WorkflowStateInProgress:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_WORKER {
			return workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REQUEST_COMPLETION, "Request Completion", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				nil,
				true
		}
	case models.WorkflowStateCompletionRequested:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_POSTER {
			return workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_VIEW_HAPPY_CODE, "View Code", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				[]*gigv1.WorkflowAction{
					workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REGENERATE_HAPPY_CODE, "Regenerate", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_SECONDARY, "", ""),
					workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_RESEND_HAPPY_CODE, "Resend", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_SECONDARY, "", ""),
				},
				true
		}
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_WORKER {
			return workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_ENTER_HAPPY_CODE, "Enter Code", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				nil,
				true
		}
	case models.WorkflowStateHappyCodeIssued:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_POSTER {
			return workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_VIEW_HAPPY_CODE, "View Code", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				[]*gigv1.WorkflowAction{
					workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REGENERATE_HAPPY_CODE, "Regenerate", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_SECONDARY, "", ""),
					workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_RESEND_HAPPY_CODE, "Resend", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_SECONDARY, "", ""),
				},
				true
		}
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_WORKER {
			return workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_ENTER_HAPPY_CODE, "Enter Code", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				nil,
				true
		}
	case models.WorkflowStateCompleted:
		if !s.hasUserRatedGig(ctx, gig.ID, viewerID) {
			return workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_RATE_NOW, "Rate Now", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""), nil, true
		}
	}
	return nil, nil, false
}

func (s *GigService) buildWorkflowCardForViewer(
	ctx context.Context,
	workflow *models.GigWorkflowInstance,
	gig *models.Gig,
	quote *models.Quote,
	viewerID uuid.UUID,
) *gigv1.WorkflowCard {
	thumbnailURL := s.gigContentThumbnailURL(ctx, gig.ContentID)
	return s.buildWorkflowCardForViewerWithThumbnail(ctx, workflow, gig, quote, viewerID, thumbnailURL)
}

func (s *GigService) buildWorkflowCardForViewerWithThumbnail(
	ctx context.Context,
	workflow *models.GigWorkflowInstance,
	gig *models.Gig,
	quote *models.Quote,
	viewerID uuid.UUID,
	thumbnailURL string,
) *gigv1.WorkflowCard {
	primary, secondary, requiresAttention := s.workflowActionsForViewer(ctx, workflow, gig, viewerID)
	actions := make([]*gigv1.WorkflowAction, 0, 1+len(secondary))
	if primary != nil {
		actions = append(actions, primary)
	}
	actions = append(actions, secondary...)

	role := workflowViewerRole(workflow, viewerID)
	body := workflowStateLabel(workflow.State)
	switch workflow.State {
	case models.WorkflowStateAwaitingHire:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_POSTER {
			body = "You accepted this quote. Choose whether to hire or reject this path."
		} else {
			body = "Your quote was accepted. The poster still needs to hire you."
		}
	case models.WorkflowStateAwaitingWorkerStart:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_WORKER {
			body = "You were hired. Request start when you are ready to begin."
		} else {
			body = "Waiting for the worker to request the gig start."
		}
	case models.WorkflowStateAwaitingStartApproval:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_POSTER {
			body = "The worker requested to start. Approve to mark the gig in progress."
		} else {
			body = "Start requested. Waiting for the poster to approve the gig start."
		}
	case models.WorkflowStateInProgress:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_WORKER {
			body = "Work is in progress. Request completion when you are done."
		} else {
			body = "The worker marked this gig as started."
		}
	case models.WorkflowStateCompletionRequested:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_POSTER {
			body = "Completion was requested and the happy code is ready to manage."
		} else {
			body = "Completion was requested and the happy code is ready to enter."
		}
	case models.WorkflowStateHappyCodeIssued:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_POSTER {
			body = "Happy code issued. You can view, regenerate, or resend it."
		} else {
			body = "A happy code was issued. Enter it to complete the gig."
		}
	case models.WorkflowStateCompleted:
		body = "This workflow is complete."
	case models.WorkflowStateSuperseded:
		body = "Another accepted quote path was chosen for this gig."
	case models.WorkflowStateCancelledByPoster, models.WorkflowStateCancelledByWorker:
		body = "This workflow was cancelled."
	case models.WorkflowStateCancellationRequestedPoster, models.WorkflowStateCancellationRequestedWorker:
		body = "Cancellation was requested. Waiting for support resolution."
	}

	cardKind := gigv1.WorkflowCardKind_WORKFLOW_CARD_KIND_INFORMATIONAL
	if len(actions) > 0 {
		cardKind = gigv1.WorkflowCardKind_WORKFLOW_CARD_KIND_ACTIONABLE
	}
	if models.IsWorkflowTerminal(workflow.State) {
		cardKind = gigv1.WorkflowCardKind_WORKFLOW_CARD_KIND_INFORMATIONAL
	}
	return &gigv1.WorkflowCard{
		WorkflowInstanceId: workflow.ID.String(),
		GigId:              gig.ID.String(),
		QuoteId:            quote.ID.String(),
		ConversationId:     workflow.ConversationID.String(),
		ViewerRole:         role,
		WorkflowState:      workflowStateToProto(workflow.State),
		Version:            workflow.Version,
		CardKind:           cardKind,
		ProjectionKey:      workflowProjectionKey(workflow.ID, viewerID),
		Title:              gig.Title,
		Body:               body,
		GigTitle:           gig.Title,
		StateLabel:         workflowStateLabel(workflow.State),
		Price:              quote.Amount,
		Currency:           quote.Currency,
		MediaUrl:           thumbnailURL,
		ContentId:          gig.ContentID.String(),
		RequiresAttention:  requiresAttention,
		Actions:            actions,
		UpdatedAt:          workflow.UpdatedAt.UnixMilli(),
		IsTerminal:         models.IsWorkflowTerminal(workflow.State),
	}
}

func (s *GigService) buildWorkflowRibbonItemForViewer(
	ctx context.Context,
	workflow *models.GigWorkflowInstance,
	gig *models.Gig,
	quote *models.Quote,
	viewerID uuid.UUID,
) *gigv1.WorkflowRibbonItem {
	card := s.buildWorkflowCardForViewer(ctx, workflow, gig, quote, viewerID)
	return s.buildWorkflowRibbonItemForViewerWithCard(workflow, gig, quote, viewerID, card)
}

func (s *GigService) buildWorkflowRibbonItemForViewerWithCard(
	workflow *models.GigWorkflowInstance,
	gig *models.Gig,
	quote *models.Quote,
	viewerID uuid.UUID,
	card *gigv1.WorkflowCard,
) *gigv1.WorkflowRibbonItem {
	if card == nil {
		return nil
	}
	var primary *gigv1.WorkflowAction
	var secondary []*gigv1.WorkflowAction
	if len(card.Actions) > 0 {
		primary = card.Actions[0]
	}
	if len(card.Actions) > 1 {
		secondary = card.Actions[1:]
	}
	description := strings.TrimSpace(gig.Description.String)
	truncated := description
	if len(truncated) > maxTruncatedDescLen {
		truncated = truncated[:maxTruncatedDescLen] + "..."
	}
	locationName := strings.TrimSpace(gig.LocationName.String)
	scheduled := int64(0)
	if gig.GigStartBy.Valid {
		scheduled = gig.GigStartBy.Time.UnixMilli()
	}
	return &gigv1.WorkflowRibbonItem{
		WorkflowInstanceId:   workflow.ID.String(),
		GigId:                gig.ID.String(),
		QuoteId:              quote.ID.String(),
		ConversationId:       workflow.ConversationID.String(),
		ViewerRole:           workflowViewerRole(workflow, viewerID),
		WorkflowState:        workflowStateToProto(workflow.State),
		Version:              workflow.Version,
		Title:                gig.Title,
		Description:          description,
		TruncatedDescription: truncated,
		StateLabel:           workflowStateLabel(workflow.State),
		MediaUrl:             card.MediaUrl,
		ContentId:            gig.ContentID.String(),
		IsUrgent:             gig.Urgency == models.GigUrgencyUrgent,
		LocationName:         locationName,
		ScheduledTime:        scheduled,
		Price:                quote.Amount,
		Currency:             quote.Currency,
		PrimaryAction:        primary,
		SecondaryActions:     secondary,
		RequiresAttention:    card.RequiresAttention,
		SortUpdatedAt:        workflow.UpdatedAt.UnixMilli(),
		IsTerminal:           card.IsTerminal,
	}
}

func (s *GigService) buildConversationWorkflowProjectionForViewerWithCard(
	workflow *models.GigWorkflowInstance,
	gig *models.Gig,
	quote *models.Quote,
	viewerID uuid.UUID,
	sourceEventID string,
	card *gigv1.WorkflowCard,
) *chatv1.ConversationWorkflowProjection {
	if workflow == nil || gig == nil || quote == nil || card == nil || viewerID == uuid.Nil {
		return nil
	}
	return &chatv1.ConversationWorkflowProjection{
		ConversationId:     workflow.ConversationID.String(),
		WorkflowInstanceId: workflow.ID.String(),
		GigId:              gig.ID.String(),
		QuoteId:            quote.ID.String(),
		ViewerId:           viewerID.String(),
		WorkflowVersion:    workflow.Version,
		SourceEventId:      strings.TrimSpace(sourceEventID),
		RibbonItem:         s.buildWorkflowRibbonItemForViewerWithCard(workflow, gig, quote, viewerID, card),
		ActiveCard:         card,
		UpdatedAt:          workflow.UpdatedAt.UnixMilli(),
	}
}

func workflowMilestoneCard(workflow *models.GigWorkflowInstance, gig *models.Gig, quote *models.Quote, title, body string) *gigv1.WorkflowCard {
	if workflow == nil || gig == nil || quote == nil {
		return nil
	}
	return &gigv1.WorkflowCard{
		WorkflowInstanceId: workflow.ID.String(),
		GigId:              gig.ID.String(),
		QuoteId:            quote.ID.String(),
		ConversationId:     workflow.ConversationID.String(),
		WorkflowState:      workflowStateToProto(workflow.State),
		Version:            workflow.Version,
		CardKind:           gigv1.WorkflowCardKind_WORKFLOW_CARD_KIND_MILESTONE,
		ProjectionKey:      fmt.Sprintf("workflow:%s:milestone:%d", workflow.ID.String(), workflow.Version),
		Title:              title,
		Body:               body,
		GigTitle:           gig.Title,
		StateLabel:         workflowStateLabel(workflow.State),
		Price:              quote.Amount,
		Currency:           quote.Currency,
		UpdatedAt:          time.Now().UnixMilli(),
		IsTerminal:         models.IsWorkflowTerminal(workflow.State),
	}
}

func (s *GigService) workflowSnapshotForViewer(
	ctx context.Context,
	viewerID uuid.UUID,
	workflow *models.GigWorkflowInstance,
	gig *models.Gig,
	quote *models.Quote,
	displayHappyCode string,
) *gigv1.WorkflowSnapshot {
	thumbnailURL := s.gigContentThumbnailURL(ctx, gig.ContentID)
	card := s.buildWorkflowCardForViewerWithThumbnail(ctx, workflow, gig, quote, viewerID, thumbnailURL)
	cards := make([]*gigv1.WorkflowCard, 0, 1)
	if card != nil {
		cards = append(cards, card)
	}
	return &gigv1.WorkflowSnapshot{
		RibbonItem:       s.buildWorkflowRibbonItemForViewerWithCard(workflow, gig, quote, viewerID, card),
		Cards:            cards,
		DisplayHappyCode: strings.TrimSpace(displayHappyCode),
	}
}

func (s *GigService) ensureAcceptedWorkflow(ctx context.Context, gig *models.Gig, quote *models.Quote) (*models.GigWorkflowInstance, error) {
	if s.workflowRepo == nil {
		return nil, errutil.ErrUnavailable
	}
	existing, err := s.workflowRepo.GetLatestActiveByQuoteID(ctx, quote.ID)
	if err != nil {
		return nil, err
	}
	if existing != nil {
		return existing, nil
	}
	if !quote.ConversationID.Valid {
		return nil, errutil.WrapError(errutil.ErrInvalidInput, "accepted quote missing conversation")
	}
	return s.workflowRepo.Create(ctx, &models.GigWorkflowInstance{
		GigID:          gig.ID,
		QuoteID:        quote.ID,
		ConversationID: quote.ConversationID.UUID,
		PosterID:       gig.PosterID,
		WorkerID:       quote.QuoterID,
		State:          models.WorkflowStateAwaitingHire,
		Version:        1,
	})
}

func (s *GigService) ensureAcceptedWorkflowTx(ctx context.Context, tx *sqlx.Tx, gig *models.Gig, quote *models.Quote) (*models.GigWorkflowInstance, error) {
	if s.workflowRepo == nil {
		return nil, errutil.ErrUnavailable
	}
	existing, err := s.workflowRepo.GetLatestActiveByQuoteID(ctx, quote.ID)
	if err != nil {
		return nil, err
	}
	if existing != nil {
		return existing, nil
	}
	if !quote.ConversationID.Valid {
		return nil, errutil.WrapError(errutil.ErrInvalidInput, "accepted quote missing conversation")
	}
	return s.workflowRepo.CreateTx(ctx, tx, &models.GigWorkflowInstance{
		GigID:          gig.ID,
		QuoteID:        quote.ID,
		ConversationID: quote.ConversationID.UUID,
		PosterID:       gig.PosterID,
		WorkerID:       quote.QuoterID,
		State:          models.WorkflowStateAwaitingHire,
		Version:        1,
	})
}

func (s *GigService) loadWorkflowContext(ctx context.Context, workflowID uuid.UUID) (*models.GigWorkflowInstance, *models.Gig, *models.Quote, *models.GigOrder, error) {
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
	gig, err := s.gigRepo.GetByID(ctx, workflow.GigID)
	if err != nil {
		return nil, nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "get workflow gig")
	}
	if gig == nil {
		return nil, nil, nil, nil, errutil.ErrNotFound
	}
	quote, err := s.quoteRepo.GetByID(ctx, workflow.QuoteID)
	if err != nil {
		return nil, nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "get workflow quote")
	}
	if quote == nil {
		return nil, nil, nil, nil, errutil.ErrNotFound
	}
	order, err := s.orderRepo.GetByGigID(ctx, workflow.GigID)
	if err != nil {
		return nil, nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "get workflow order")
	}
	return workflow, gig, quote, order, nil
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
