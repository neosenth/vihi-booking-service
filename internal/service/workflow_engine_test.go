package service

import (
	"context"
	"database/sql"
	"testing"
	"time"

	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/google/uuid"
)

func TestWorkflowStateToProto_AwaitingStartApproval(t *testing.T) {
	if got := workflowStateToProto(models.WorkflowStateAwaitingStartApproval); got != gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_AWAITING_START_APPROVAL {
		t.Fatalf("expected awaiting start approval proto state, got %v", got)
	}
}

func TestWorkflowActionsForViewer_MatchesWorkflowV3(t *testing.T) {
	svc := &GigService{}
	posterID := uuid.New()
	workerID := uuid.New()

	cases := []struct {
		name              string
		state             string
		viewerID          uuid.UUID
		wantPrimary       gigv1.GigWorkflowActionType
		wantLabel         string
		wantAttention     bool
		wantSecondary     int
		wantNoPrimary     bool
		posterReviewAt    bool
		workerReviewAt    bool
	}{
		{
			name:          "poster hires from quote accepted",
			state:         models.WorkflowStateAwaitingHire,
			viewerID:      posterID,
			wantPrimary:   gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_HIRE,
			wantLabel:     "Hire",
			wantAttention: true,
			wantSecondary: 1,
		},
		{
			name:          "worker requests start after hire",
			state:         models.WorkflowStateAwaitingWorkerStart,
			viewerID:      workerID,
			wantPrimary:   gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REQUEST_START,
			wantLabel:     "Request Start",
			wantAttention: true,
		},
		{
			name:          "poster approves start",
			state:         models.WorkflowStateAwaitingStartApproval,
			viewerID:      posterID,
			wantPrimary:   gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_APPROVE_START,
			wantLabel:     "Approve Start",
			wantAttention: true,
		},
		{
			name:          "worker requests completion",
			state:         models.WorkflowStateInProgress,
			viewerID:      workerID,
			wantPrimary:   gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REQUEST_COMPLETION,
			wantLabel:     "Request Completion",
			wantAttention: true,
		},
		{
			name:          "poster accepts completion",
			state:         models.WorkflowStateCompletionRequested,
			viewerID:      posterID,
			wantPrimary:   gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_ACCEPT_COMPLETION,
			wantLabel:     "Accept Completion",
			wantAttention: true,
		},
		{
			name:          "completed pending poster review",
			state:         models.WorkflowStateCompleted,
			viewerID:      posterID,
			wantPrimary:   gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_RATE_AND_REVIEW,
			wantLabel:     "Rate and Review",
			wantAttention: true,
		},
		{
			name:           "completed after poster review is informational",
			state:          models.WorkflowStateCompleted,
			viewerID:       posterID,
			wantNoPrimary:  true,
			posterReviewAt: true,
		},
		{
			name:          "worker awaiting hire is informational",
			state:         models.WorkflowStateAwaitingHire,
			viewerID:      workerID,
			wantNoPrimary: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			workflow := &models.GigWorkflowInstance{
				PosterID: posterID,
				WorkerID: workerID,
				State:    tc.state,
			}
			if tc.posterReviewAt {
				workflow.PosterReviewSubmittedAt = sqlNullTimeNow()
			}
			if tc.workerReviewAt {
				workflow.WorkerReviewSubmittedAt = sqlNullTimeNow()
			}

			primary, secondary, requiresAttention := svc.workflowActionsForViewer(workflow, tc.viewerID)
			if tc.wantNoPrimary {
				if primary != nil {
					t.Fatalf("expected no primary action, got %#v", primary)
				}
				if requiresAttention {
					t.Fatalf("expected no attention requirement")
				}
				return
			}
			if primary == nil {
				t.Fatalf("expected primary action")
			}
			if primary.ActionType != tc.wantPrimary {
				t.Fatalf("expected action %v, got %v", tc.wantPrimary, primary.ActionType)
			}
			if primary.Label != tc.wantLabel {
				t.Fatalf("expected label %q, got %q", tc.wantLabel, primary.Label)
			}
			if requiresAttention != tc.wantAttention {
				t.Fatalf("expected attention=%v, got %v", tc.wantAttention, requiresAttention)
			}
			if len(secondary) != tc.wantSecondary {
				t.Fatalf("expected %d secondary actions, got %#v", tc.wantSecondary, secondary)
			}
		})
	}
}

func TestBuildConversationWorkflowViews_ForV3States_IncludePosterAndWorker(t *testing.T) {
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

			assertConversationWorkflowView(t, svc, workflow, gig, quote, posterID, "event-1", false)
			assertConversationWorkflowView(t, svc, workflow, gig, quote, workerID, "event-1", false)
		})
	}
}

func TestBuildConversationWorkflowViews_CompletedPendingReviewRemainsActionable(t *testing.T) {
	svc := &GigService{}
	posterID := uuid.New()
	workerID := uuid.New()
	conversationID := uuid.New()
	now := time.Unix(1_700_000_000, 0).UTC()
	gig := &models.Gig{
		ID:        uuid.New(),
		PosterID:  posterID,
		Title:     "Balcony cleanup",
		ContentID: uuid.New(),
	}
	quote := &models.Quote{
		ID:       uuid.New(),
		Amount:   100,
		Currency: "INR",
	}
	workflow := &models.GigWorkflowInstance{
		ID:             uuid.New(),
		ConversationID: conversationID,
		PosterID:       posterID,
		WorkerID:       workerID,
		State:          models.WorkflowStateCompleted,
		Version:        8,
		UpdatedAt:      now,
		PosterReviewSubmittedAt: sqlNullTimeNow(),
	}

	posterView := assertConversationWorkflowView(t, svc, workflow, gig, quote, posterID, "event-2", true)
	if len(posterView.DetailCard.Actions) != 0 {
		t.Fatalf("expected completed poster card to be informational after poster review")
	}

	workerView := assertConversationWorkflowView(t, svc, workflow, gig, quote, workerID, "event-2", true)
	if workerView.DetailCard == nil || len(workerView.DetailCard.Actions) != 1 {
		t.Fatalf("expected worker completed card to keep one review action, got %#v", workerView.DetailCard)
	}
	if workerView.DetailCard.Actions[0].ActionType != gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_RATE_AND_REVIEW {
		t.Fatalf("expected worker review action, got %#v", workerView.DetailCard.Actions[0])
	}
}

func assertConversationWorkflowView(
	t *testing.T,
	svc *GigService,
	workflow *models.GigWorkflowInstance,
	gig *models.Gig,
	quote *models.Quote,
	viewerID uuid.UUID,
	sourceEventID string,
	expectTerminal bool,
) *chatv1.ConversationWorkflowView {
	t.Helper()

	card := svc.buildWorkflowCardForViewerWithThumbnail(
		context.Background(),
		workflow,
		gig,
		quote,
		viewerID,
		"",
	)
	if card == nil {
		t.Fatalf("expected detail card")
	}
	view := svc.buildConversationWorkflowViewForViewerWithCard(
		workflow,
		gig,
		quote,
		viewerID,
		sourceEventID,
		card,
	)
	if view == nil {
		t.Fatalf("expected workflow view")
	}
	if view.ViewerId != viewerID.String() {
		t.Fatalf("unexpected viewer id %s", view.ViewerId)
	}
	if view.WorkflowInstanceId != workflow.ID.String() {
		t.Fatalf("unexpected workflow id %s", view.WorkflowInstanceId)
	}
	if view.DetailCard == nil {
		t.Fatalf("expected detail card on workflow view")
	}
	if view.RibbonItem == nil {
		t.Fatalf("expected ribbon item on workflow view")
	}
	if view.DetailCard.IsTerminal != expectTerminal {
		t.Fatalf("expected detail terminal=%v, got %v", expectTerminal, view.DetailCard.IsTerminal)
	}
	if view.RibbonItem.IsTerminal != expectTerminal {
		t.Fatalf("expected ribbon terminal=%v, got %v", expectTerminal, view.RibbonItem.IsTerminal)
	}
	return view
}

func sqlNullTimeNow() sql.NullTime {
	return sql.NullTime{Valid: true, Time: time.Unix(1_700_000_100, 0).UTC()}
}
