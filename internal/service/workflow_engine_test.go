package service

import (
	"testing"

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
	if len(secondary) != 1 || secondary[0].ActionType != gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_BACK_OUT {
		t.Fatalf("expected back out secondary action, got %#v", secondary)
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
	if len(secondary) != 2 {
		t.Fatalf("expected poster cancellation secondary actions, got %d", len(secondary))
	}
}

