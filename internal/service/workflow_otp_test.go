package service

import (
	"database/sql"
	"regexp"
	"testing"
	"time"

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

func TestWorkflowActionsForViewer_ProGetsEnterCodeOnlyWithUsableCode(t *testing.T) {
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

	// No code generated (legacy row): pro stays action-less.
	primary, _, attention := svc.workflowActionsForViewer(base(), proID)
	if primary != nil {
		t.Fatalf("expected no pro action without completion code, got %#v", primary)
	}
	if attention {
		t.Fatal("expected no attention without completion code")
	}

	// Code present: pro gets the enter-code action.
	withCode := base()
	withCode.CompletionCode = sql.NullString{String: "1234", Valid: true}
	primary, secondary, _ := svc.workflowActionsForViewer(withCode, proID)
	if primary == nil ||
		primary.ActionType != gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_CONFIRM_COMPLETION_OTP {
		t.Fatalf("expected CONFIRM_COMPLETION_OTP primary action, got %#v", primary)
	}
	if len(secondary) != 0 {
		t.Fatalf("expected no secondary actions, got %#v", secondary)
	}

	// Locked code: action disappears again.
	locked := base()
	locked.CompletionCode = sql.NullString{String: "1234", Valid: true}
	locked.CompletionCodeLockedAt = sql.NullTime{Time: time.Now(), Valid: true}
	primary, _, _ = svc.workflowActionsForViewer(locked, proID)
	if primary != nil {
		t.Fatalf("expected no pro action for locked code, got %#v", primary)
	}

	// Client keeps the Pay action regardless of the code.
	primary, _, attention = svc.workflowActionsForViewer(withCode, clientID)
	if primary == nil ||
		primary.ActionType != gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_ACCEPT_COMPLETION {
		t.Fatalf("expected client Pay action, got %#v", primary)
	}
	if !attention {
		t.Fatal("expected client attention in completion_requested")
	}
}

func TestWorkflowCompletionCodeForViewer_ClientOnlyAndStateGated(t *testing.T) {
	clientID := uuid.New()
	proID := uuid.New()
	workflow := &models.GigWorkflowInstance{
		ClientID:       clientID,
		ProID:          proID,
		State:          models.WorkflowStateCompletionRequested,
		CompletionCode: sql.NullString{String: "4821", Valid: true},
	}

	if got := workflowCompletionCodeForViewer(workflow, clientID); got != "4821" {
		t.Fatalf("expected client to see code, got %q", got)
	}
	if got := workflowCompletionCodeForViewer(workflow, proID); got != "" {
		t.Fatalf("pro must never see the code, got %q", got)
	}
	if got := workflowCompletionCodeForViewer(workflow, uuid.New()); got != "" {
		t.Fatalf("stranger must never see the code, got %q", got)
	}

	earlier := *workflow
	earlier.State = models.WorkflowStateInProgress
	if got := workflowCompletionCodeForViewer(&earlier, clientID); got != "" {
		t.Fatalf("code must not be revealed before completion_requested, got %q", got)
	}

	lockedCopy := *workflow
	lockedCopy.CompletionCodeLockedAt = sql.NullTime{Time: time.Now(), Valid: true}
	if got := workflowCompletionCodeForViewer(&lockedCopy, clientID); got != "" {
		t.Fatalf("locked code must not be revealed, got %q", got)
	}
}
