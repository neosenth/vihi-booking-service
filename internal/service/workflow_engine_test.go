package service

import (
	"context"
	"testing"
	"time"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/google/uuid"
)

func TestWorkflowStateToProto_AwaitingStartApproval(t *testing.T) {
	if got := workflowStateToProto(models.WorkflowStateAwaitingStartApproval); got != gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_AWAITING_START_APPROVAL {
		t.Fatalf("expected awaiting start approval proto state, got %v", got)
	}
}

func TestWorkflowActionsForViewer_RequestAndApproveStart(t *testing.T) {
	svc := &GigService{}
	posterID := uuid.New()
	workerID := uuid.New()
	gigID := uuid.New()

	gig := &models.Gig{ID: gigID}

	workerWorkflow := &models.GigWorkflowInstance{
		PosterID: posterID,
		WorkerID: workerID,
		State:    models.WorkflowStateAwaitingWorkerStart,
	}
	primary, secondary, requiresAttention := svc.workflowActionsForViewer(nil, workerWorkflow, gig, workerID)
	if primary == nil {
		t.Fatalf("expected worker primary action")
	}
	if primary.ActionType != gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_START_GIG {
		t.Fatalf("expected start action, got %v", primary.ActionType)
	}
	if primary.Label != "Request Start" {
		t.Fatalf("expected Request Start label, got %q", primary.Label)
	}
	if !requiresAttention {
		t.Fatalf("expected worker start request to require attention")
	}
	if len(secondary) != 0 {
		t.Fatalf("expected no worker secondary actions, got %#v", secondary)
	}

	posterWorkflow := &models.GigWorkflowInstance{
		PosterID: posterID,
		WorkerID: workerID,
		State:    models.WorkflowStateAwaitingStartApproval,
	}
	primary, secondary, requiresAttention = svc.workflowActionsForViewer(nil, posterWorkflow, gig, posterID)
	if primary == nil {
		t.Fatalf("expected poster primary action")
	}
	if primary.ActionType != gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_START_GIG {
		t.Fatalf("expected approve start action type, got %v", primary.ActionType)
	}
	if primary.Label != "Approve Start" {
		t.Fatalf("expected Approve Start label, got %q", primary.Label)
	}
	if !requiresAttention {
		t.Fatalf("expected poster approval to require attention")
	}
	if len(secondary) != 0 {
		t.Fatalf("expected no poster secondary actions, got %d", len(secondary))
	}
}

func TestWorkflowActionsForViewer_NoCancellationAfterStart(t *testing.T) {
	svc := &GigService{}
	posterID := uuid.New()
	workerID := uuid.New()
	gigID := uuid.New()

	gig := &models.Gig{ID: gigID}

	inProgress := &models.GigWorkflowInstance{
		PosterID: posterID,
		WorkerID: workerID,
		State:    models.WorkflowStateInProgress,
	}
	primary, secondary, requiresAttention := svc.workflowActionsForViewer(nil, inProgress, gig, workerID)
	if primary == nil || primary.ActionType != gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REQUEST_COMPLETION {
		t.Fatalf("expected worker request completion primary action, got %#v", primary)
	}
	if len(secondary) != 0 {
		t.Fatalf("expected no secondary actions after start, got %#v", secondary)
	}
	if !requiresAttention {
		t.Fatalf("expected worker in-progress workflow to require attention")
	}

	primary, secondary, requiresAttention = svc.workflowActionsForViewer(nil, inProgress, gig, posterID)
	if primary != nil {
		t.Fatalf("expected no poster primary action in progress, got %#v", primary)
	}
	if len(secondary) != 0 {
		t.Fatalf("expected no poster secondary actions in progress, got %#v", secondary)
	}
	if requiresAttention {
		t.Fatalf("expected poster in-progress workflow not to require attention")
	}
}

func TestWorkflowActionsForViewer_CompletionRequestedShowsHappyCodeActions(t *testing.T) {
	svc := &GigService{}
	posterID := uuid.New()
	workerID := uuid.New()
	gigID := uuid.New()

	gig := &models.Gig{ID: gigID}
	workflow := &models.GigWorkflowInstance{
		PosterID: posterID,
		WorkerID: workerID,
		State:    models.WorkflowStateCompletionRequested,
	}

	primary, secondary, requiresAttention := svc.workflowActionsForViewer(nil, workflow, gig, posterID)
	if primary == nil || primary.ActionType != gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_VIEW_HAPPY_CODE {
		t.Fatalf("expected poster happy-code primary action, got %#v", primary)
	}
	if len(secondary) != 2 {
		t.Fatalf("expected regenerate and resend actions, got %#v", secondary)
	}
	if !requiresAttention {
		t.Fatalf("expected completion requested to require poster attention")
	}

	primary, secondary, requiresAttention = svc.workflowActionsForViewer(nil, workflow, gig, workerID)
	if primary == nil || primary.ActionType != gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_ENTER_HAPPY_CODE {
		t.Fatalf("expected worker enter-code primary action, got %#v", primary)
	}
	if len(secondary) != 0 {
		t.Fatalf("expected no worker secondary actions, got %#v", secondary)
	}
	if !requiresAttention {
		t.Fatalf("expected completion requested to require worker attention")
	}
}

func TestWorkflowActionsForViewer_CompletedShowsRateNow(t *testing.T) {
	svc := &GigService{}
	viewerID := uuid.New()
	otherID := uuid.New()
	gig := &models.Gig{ID: uuid.New()}
	completed := &models.GigWorkflowInstance{
		PosterID: viewerID,
		WorkerID: otherID,
		State:    models.WorkflowStateCompleted,
	}

	primary, secondary, requiresAttention := svc.workflowActionsForViewer(nil, completed, gig, viewerID)
	if primary == nil || primary.ActionType != gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_RATE_NOW {
		t.Fatalf("expected rate now primary action, got %#v", primary)
	}
	if len(secondary) != 0 {
		t.Fatalf("expected no secondary actions on completed workflow, got %#v", secondary)
	}
	if !requiresAttention {
		t.Fatalf("expected completed unrated workflow to require attention")
	}
}

func TestBuildConversationWorkflowViews_ForActiveStates_IncludePosterAndWorker(t *testing.T) {
	svc := &GigService{}
	posterID := uuid.New()
	workerID := uuid.New()
	conversationID := uuid.New()
	now := time.Unix(1_700_000_000, 0).UTC()
	gig := &models.Gig{
		ID:        uuid.New(),
		PosterID:  posterID,
		Title:     "MacBook repair",
		ContentID: uuid.New(),
	}
	quote := &models.Quote{
		ID:       uuid.New(),
		Amount:   100,
		Currency: "INR",
	}

	states := []string{
		models.WorkflowStateAwaitingHire,
		models.WorkflowStateAwaitingWorkerStart,
		models.WorkflowStateAwaitingStartApproval,
		models.WorkflowStateInProgress,
		models.WorkflowStateCompletionRequested,
		models.WorkflowStateHappyCodeIssued,
	}

	for _, state := range states {
		t.Run(state, func(t *testing.T) {
			workflow := &models.GigWorkflowInstance{
				ID:             uuid.New(),
				ConversationID: conversationID,
				PosterID:       posterID,
				WorkerID:       workerID,
				State:          state,
				Version:        7,
				UpdatedAt:      now,
			}

			posterCard := svc.buildWorkflowCardForViewerWithThumbnail(
				context.Background(),
				workflow,
				gig,
				quote,
				posterID,
				"",
			)
			workerCard := svc.buildWorkflowCardForViewerWithThumbnail(
				context.Background(),
				workflow,
				gig,
				quote,
				workerID,
				"",
			)
			if posterCard == nil {
				t.Fatalf("expected poster detail card for state %s", state)
			}
			if workerCard == nil {
				t.Fatalf("expected worker detail card for state %s", state)
			}

			posterView := svc.buildConversationWorkflowViewForViewerWithCard(
				workflow,
				gig,
				quote,
				posterID,
				"event-1",
				posterCard,
			)
			workerView := svc.buildConversationWorkflowViewForViewerWithCard(
				workflow,
				gig,
				quote,
				workerID,
				"event-1",
				workerCard,
			)
			if posterView == nil {
				t.Fatalf("expected poster workflow view for state %s", state)
			}
			if workerView == nil {
				t.Fatalf("expected worker workflow view for state %s", state)
			}
			if posterView.ViewerId != posterID.String() {
				t.Fatalf("unexpected poster viewer id: %s", posterView.ViewerId)
			}
			if workerView.ViewerId != workerID.String() {
				t.Fatalf("unexpected worker viewer id: %s", workerView.ViewerId)
			}
			if posterView.WorkflowInstanceId != workflow.ID.String() {
				t.Fatalf("unexpected poster workflow id: %s", posterView.WorkflowInstanceId)
			}
			if workerView.WorkflowInstanceId != workflow.ID.String() {
				t.Fatalf("unexpected worker workflow id: %s", workerView.WorkflowInstanceId)
			}
			if posterView.DetailCard == nil || posterView.DetailCard.IsTerminal {
				t.Fatalf("expected active poster detail card for state %s", state)
			}
			if workerView.DetailCard == nil || workerView.DetailCard.IsTerminal {
				t.Fatalf("expected active worker detail card for state %s", state)
			}
			if posterView.RibbonItem == nil || posterView.RibbonItem.IsTerminal {
				t.Fatalf("expected active poster ribbon item for state %s", state)
			}
			if workerView.RibbonItem == nil || workerView.RibbonItem.IsTerminal {
				t.Fatalf("expected active worker ribbon item for state %s", state)
			}
		})
	}
}
