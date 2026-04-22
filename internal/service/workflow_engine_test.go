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
	clientID := uuid.New()
	proID := uuid.New()

	cases := []struct {
		name           string
		state          string
		viewerID       uuid.UUID
		wantPrimary    gigv1.GigWorkflowActionType
		wantLabel      string
		wantAttention  bool
		wantSecondary  int
		wantNoPrimary  bool
		clientReviewAt bool
		proReviewAt    bool
	}{
		{
			name:          "client hires from quote accepted",
			state:         models.WorkflowStateAwaitingHire,
			viewerID:      clientID,
			wantPrimary:   gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_HIRE,
			wantLabel:     "Hire",
			wantAttention: true,
			wantSecondary: 1,
		},
		{
			name:          "pro requests start after hire",
			state:         models.WorkflowStateAwaitingProStart,
			viewerID:      proID,
			wantPrimary:   gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REQUEST_START,
			wantLabel:     "Request Start",
			wantAttention: true,
		},
		{
			name:          "client approves start",
			state:         models.WorkflowStateAwaitingStartApproval,
			viewerID:      clientID,
			wantPrimary:   gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_APPROVE_START,
			wantLabel:     "Approve Start",
			wantAttention: true,
		},
		{
			name:          "pro requests completion",
			state:         models.WorkflowStateInProgress,
			viewerID:      proID,
			wantPrimary:   gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REQUEST_COMPLETION,
			wantLabel:     "Request Completion",
			wantAttention: true,
		},
		{
			name:          "client accepts completion",
			state:         models.WorkflowStateCompletionRequested,
			viewerID:      clientID,
			wantPrimary:   gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_ACCEPT_COMPLETION,
			wantLabel:     "Accept Completion",
			wantAttention: true,
		},
		{
			name:          "completed pending client review",
			state:         models.WorkflowStateCompleted,
			viewerID:      clientID,
			wantPrimary:   gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_RATE_AND_REVIEW,
			wantLabel:     "Rate and Review",
			wantAttention: true,
		},
		{
			name:           "completed after client review is informational",
			state:          models.WorkflowStateCompleted,
			viewerID:       clientID,
			wantNoPrimary:  true,
			clientReviewAt: true,
		},
		{
			name:          "pro awaiting hire is informational",
			state:         models.WorkflowStateAwaitingHire,
			viewerID:      proID,
			wantNoPrimary: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			workflow := &models.GigWorkflowInstance{
				ClientID: clientID,
				ProID:    proID,
				State:    tc.state,
			}
			if tc.clientReviewAt {
				workflow.ClientReviewSubmittedAt = sqlNullTimeNow()
			}
			if tc.proReviewAt {
				workflow.ProReviewSubmittedAt = sqlNullTimeNow()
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
	clientID := uuid.New()
	proID := uuid.New()
	conversationID := uuid.New()
	now := time.Unix(1_700_000_000, 0).UTC()
	gig := &models.Gig{
		ID:        uuid.New(),
		ClientID:  clientID,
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
		models.WorkflowStateAwaitingProStart,
		models.WorkflowStateAwaitingStartApproval,
		models.WorkflowStateInProgress,
		models.WorkflowStateCompletionRequested,
	}

	for _, state := range states {
		t.Run(state, func(t *testing.T) {
			workflow := &models.GigWorkflowInstance{
				ID:             uuid.New(),
				ConversationID: conversationID,
				ClientID:       clientID,
				ProID:          proID,
				State:          state,
				Version:        7,
				UpdatedAt:      now,
			}

			assertConversationWorkflowView(t, svc, workflow, gig, quote, clientID, "event-1", false)
			assertConversationWorkflowView(t, svc, workflow, gig, quote, proID, "event-1", false)
		})
	}
}

func TestBuildConversationWorkflowViews_CompletedPendingReviewRemainsActionable(t *testing.T) {
	svc := &GigService{}
	clientID := uuid.New()
	proID := uuid.New()
	conversationID := uuid.New()
	now := time.Unix(1_700_000_000, 0).UTC()
	gig := &models.Gig{
		ID:        uuid.New(),
		ClientID:  clientID,
		Title:     "Balcony cleanup",
		ContentID: uuid.New(),
	}
	quote := &models.Quote{
		ID:       uuid.New(),
		Amount:   100,
		Currency: "INR",
	}
	workflow := &models.GigWorkflowInstance{
		ID:                      uuid.New(),
		ConversationID:          conversationID,
		ClientID:                clientID,
		ProID:                   proID,
		State:                   models.WorkflowStateCompleted,
		Version:                 8,
		UpdatedAt:               now,
		ClientReviewSubmittedAt: sqlNullTimeNow(),
	}

	clientView := assertConversationWorkflowView(t, svc, workflow, gig, quote, clientID, "event-2", true)
	if len(clientView.DetailCard.Actions) != 0 {
		t.Fatalf("expected completed client card to be informational after client review")
	}

	proView := assertConversationWorkflowView(t, svc, workflow, gig, quote, proID, "event-2", true)
	if proView.DetailCard == nil || len(proView.DetailCard.Actions) != 1 {
		t.Fatalf("expected pro completed card to keep one review action, got %#v", proView.DetailCard)
	}
	if proView.DetailCard.Actions[0].ActionType != gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_RATE_AND_REVIEW {
		t.Fatalf("expected pro review action, got %#v", proView.DetailCard.Actions[0])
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
