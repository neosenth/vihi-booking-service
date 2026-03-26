package service

import (
	"testing"

	jobv1 "git.xsenth.com/neosenth/vihi-gen-go/job/v1"
	"git.xsenth.com/neosenth/vihi-job-service/internal/models"
	"github.com/google/uuid"
)

func TestWorkflowStateToProto_AwaitingStartApproval(t *testing.T) {
	if got := workflowStateToProto(models.WorkflowStateAwaitingStartApproval); got != jobv1.JobWorkflowState_JOB_WORKFLOW_STATE_AWAITING_START_APPROVAL {
		t.Fatalf("expected awaiting start approval proto state, got %v", got)
	}
}

func TestWorkflowActionsForViewer_RequestAndApproveStart(t *testing.T) {
	svc := &JobService{}
	posterID := uuid.New()
	workerID := uuid.New()
	jobID := uuid.New()

	job := &models.Job{ID: jobID}

	workerWorkflow := &models.JobWorkflowInstance{
		PosterID: posterID,
		WorkerID: workerID,
		State:    models.WorkflowStateAwaitingWorkerStart,
	}
	primary, secondary, requiresAttention := svc.workflowActionsForViewer(nil, workerWorkflow, job, workerID)
	if primary == nil {
		t.Fatalf("expected worker primary action")
	}
	if primary.ActionType != jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_START_JOB {
		t.Fatalf("expected start action, got %v", primary.ActionType)
	}
	if primary.Label != "Request Start" {
		t.Fatalf("expected Request Start label, got %q", primary.Label)
	}
	if !requiresAttention {
		t.Fatalf("expected worker start request to require attention")
	}
	if len(secondary) != 1 || secondary[0].ActionType != jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_BACK_OUT {
		t.Fatalf("expected back out secondary action, got %#v", secondary)
	}

	posterWorkflow := &models.JobWorkflowInstance{
		PosterID: posterID,
		WorkerID: workerID,
		State:    models.WorkflowStateAwaitingStartApproval,
	}
	primary, secondary, requiresAttention = svc.workflowActionsForViewer(nil, posterWorkflow, job, posterID)
	if primary == nil {
		t.Fatalf("expected poster primary action")
	}
	if primary.ActionType != jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_START_JOB {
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

