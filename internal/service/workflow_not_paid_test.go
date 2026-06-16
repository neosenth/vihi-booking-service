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

func TestWorkflowActionsForViewer_ProReportNotPaid(t *testing.T) {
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

	// Eligible: the pro's only action is report-not-paid. There is no code-entry
	// action — the pro already entered the code at "I'm finished".
	primary, secondary, _ := svc.workflowActionsForViewer(workflow, proID)
	if primary == nil ||
		primary.ActionType != gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REPORT_NOT_PAID {
		t.Fatalf("expected report-not-paid primary, got %#v", primary)
	}
	if !primary.RequiresConfirmation {
		t.Fatal("report-not-paid must require confirmation")
	}
	if len(secondary) != 0 {
		t.Fatalf("expected no secondary, got %#v", secondary)
	}

	// Fresh completion request: no report option yet, the pro just waits.
	workflow.CompletionRequestedAt = sql.NullTime{Time: now, Valid: true}
	primary, _, _ = svc.workflowActionsForViewer(workflow, proID)
	if primary != nil {
		t.Fatalf("expected no pro action before delay, got %#v", primary)
	}

	// Already reported: option gone, the pro stays action-less.
	workflow.CompletionRequestedAt = sql.NullTime{
		Time:  now.Add(-notPaidReportMinDelay - time.Hour),
		Valid: true,
	}
	workflow.NotPaidReportedAt = sql.NullTime{Time: now, Valid: true}
	primary, _, _ = svc.workflowActionsForViewer(workflow, proID)
	if primary != nil {
		t.Fatalf("expected no pro action after report, got %#v", primary)
	}
}
