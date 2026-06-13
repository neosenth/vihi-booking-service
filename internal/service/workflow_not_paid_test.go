package service

import (
	"database/sql"
	"testing"
	"time"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/google/uuid"
)

func TestWorkflowNotPaidReportEligible(t *testing.T) {
	now := time.Now().UTC()
	base := func() *models.GigWorkflowInstance {
		return &models.GigWorkflowInstance{
			State: models.WorkflowStateCompletionRequested,
			CompletionRequestedAt: sql.NullTime{
				Time:  now.Add(-notPaidReportMinDelay - time.Hour),
				Valid: true,
			},
		}
	}

	if !workflowNotPaidReportEligible(base(), now) {
		t.Fatal("expected eligibility after the delay")
	}

	early := base()
	early.CompletionRequestedAt = sql.NullTime{Time: now.Add(-time.Hour), Valid: true}
	if workflowNotPaidReportEligible(early, now) {
		t.Fatal("must not be eligible before the delay")
	}

	reported := base()
	reported.NotPaidReportedAt = sql.NullTime{Time: now, Valid: true}
	if workflowNotPaidReportEligible(reported, now) {
		t.Fatal("must not be eligible twice")
	}

	wrongState := base()
	wrongState.State = models.WorkflowStateInProgress
	if workflowNotPaidReportEligible(wrongState, now) {
		t.Fatal("must not be eligible outside completion_requested")
	}

	if workflowNotPaidReportEligible(nil, now) {
		t.Fatal("nil workflow must not be eligible")
	}
}

func TestWorkflowActionsForViewer_ProReportNotPaidSecondary(t *testing.T) {
	svc := &GigService{}
	clientID := uuid.New()
	proID := uuid.New()
	now := time.Now().UTC()

	workflow := &models.GigWorkflowInstance{
		ClientID:       clientID,
		ProID:          proID,
		State:          models.WorkflowStateCompletionRequested,
		CompletionCode: sql.NullString{String: "1234", Valid: true},
		CompletionRequestedAt: sql.NullTime{
			Time:  now.Add(-notPaidReportMinDelay - time.Hour),
			Valid: true,
		},
	}

	primary, secondary, _ := svc.workflowActionsForViewer(workflow, proID)
	if primary == nil ||
		primary.ActionType != gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_CONFIRM_COMPLETION_OTP {
		t.Fatalf("expected enter-code primary, got %#v", primary)
	}
	if len(secondary) != 1 ||
		secondary[0].ActionType != gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REPORT_NOT_PAID {
		t.Fatalf("expected report-not-paid secondary, got %#v", secondary)
	}
	if !secondary[0].RequiresConfirmation {
		t.Fatal("report-not-paid must require confirmation")
	}

	// Fresh completion request: no report option yet.
	workflow.CompletionRequestedAt = sql.NullTime{Time: now, Valid: true}
	_, secondary, _ = svc.workflowActionsForViewer(workflow, proID)
	if len(secondary) != 0 {
		t.Fatalf("expected no secondary before delay, got %#v", secondary)
	}

	// Already reported: option gone, code entry stays.
	workflow.CompletionRequestedAt = sql.NullTime{
		Time:  now.Add(-notPaidReportMinDelay - time.Hour),
		Valid: true,
	}
	workflow.NotPaidReportedAt = sql.NullTime{Time: now, Valid: true}
	primary, secondary, _ = svc.workflowActionsForViewer(workflow, proID)
	if primary == nil ||
		primary.ActionType != gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_CONFIRM_COMPLETION_OTP {
		t.Fatalf("expected enter-code primary after report, got %#v", primary)
	}
	if len(secondary) != 0 {
		t.Fatalf("expected no secondary after report, got %#v", secondary)
	}
}
