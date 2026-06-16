package service

import (
	"database/sql"
	"regexp"
	"testing"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/google/uuid"
)

func TestGenerateCompletionCode_FourDigits(t *testing.T) {
	pattern := regexp.MustCompile(`^\d{4}$`)
	for i := 0; i < 50; i++ {
		code, err := generateCompletionCode()
		if err != nil {
			t.Fatalf("generateCompletionCode failed: %v", err)
		}
		if !pattern.MatchString(code) {
			t.Fatalf("expected 4-digit code, got %q", code)
		}
	}
}

func TestWorkflowActionsForViewer_ProHasNoCodeEntryInCompletionRequested(t *testing.T) {
	svc := &GigService{}
	clientID := uuid.New()
	proID := uuid.New()

	base := func() *models.GigWorkflowInstance {
		return &models.GigWorkflowInstance{
			ClientID: clientID,
			ProID:    proID,
			State:    models.WorkflowStateCompletionRequested,
		}
	}

	// The pro enters the code at "I'm finished" now, so in completion_requested
	// the pro has no action and just waits for payment.
	primary, secondary, attention := svc.workflowActionsForViewer(base(), proID)
	if primary != nil || len(secondary) != 0 {
		t.Fatalf("expected no pro action in completion_requested, got %#v / %#v", primary, secondary)
	}
	if attention {
		t.Fatal("expected no pro attention in completion_requested")
	}

	// A present completion code does not give the pro an action either.
	withCode := base()
	withCode.CompletionCode = sql.NullString{String: "1234", Valid: true}
	primary, _, _ = svc.workflowActionsForViewer(withCode, proID)
	if primary != nil {
		t.Fatalf("expected no pro action even with a code, got %#v", primary)
	}

	// The client keeps the Pay action.
	primary, _, attention = svc.workflowActionsForViewer(withCode, clientID)
	if primary == nil ||
		primary.ActionType != gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_ACCEPT_COMPLETION {
		t.Fatalf("expected client Pay action, got %#v", primary)
	}
	if !attention {
		t.Fatal("expected client attention in completion_requested")
	}
}

func TestWorkflowCompletionCodeForViewer_ClientOnlyFromInProgress(t *testing.T) {
	clientID := uuid.New()
	proID := uuid.New()
	workflow := &models.GigWorkflowInstance{
		ClientID:       clientID,
		ProID:          proID,
		State:          models.WorkflowStateCompletionRequested,
		CompletionCode: sql.NullString{String: "4821", Valid: true},
	}

	if got := workflowCompletionCodeForViewer(workflow, clientID); got != "4821" {
		t.Fatalf("expected client to see code in completion_requested, got %q", got)
	}
	if got := workflowCompletionCodeForViewer(workflow, proID); got != "" {
		t.Fatalf("pro must never see the code, got %q", got)
	}
	if got := workflowCompletionCodeForViewer(workflow, uuid.New()); got != "" {
		t.Fatalf("stranger must never see the code, got %q", got)
	}

	// The client now sees the code from the moment work starts.
	inProgress := *workflow
	inProgress.State = models.WorkflowStateInProgress
	if got := workflowCompletionCodeForViewer(&inProgress, clientID); got != "4821" {
		t.Fatalf("expected client to see code in in_progress, got %q", got)
	}

	// After completion the code is no longer revealed.
	done := *workflow
	done.State = models.WorkflowStateCompleted
	if got := workflowCompletionCodeForViewer(&done, clientID); got != "" {
		t.Fatalf("completed gig must not reveal the code, got %q", got)
	}
}
