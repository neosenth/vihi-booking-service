package service

import (
	"context"
	"testing"
	"time"

	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/google/uuid"
)

func TestRepairWorkflowViewsFromSnapshotOrCurrent_RebuildsMissingProView(t *testing.T) {
	t.Parallel()

	svc := &GigService{}
	clientID := uuid.New()
	proID := uuid.New()
	workflowID := uuid.New()
	eventID := uuid.New()
	conversationID := uuid.New()
	now := time.Unix(1_700_000_000, 0).UTC()

	workflow := &models.GigWorkflowInstance{
		ID:             workflowID,
		ConversationID: conversationID,
		ClientID:       clientID,
		ProID:          proID,
		State:          models.WorkflowStateAwaitingProStart,
		Version:        2,
		UpdatedAt:      now,
	}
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
	clientCard := svc.buildWorkflowCardForViewerWithThumbnail(
		context.Background(),
		workflow,
		gig,
		quote,
		clientID,
		"",
	)
	clientView := svc.buildConversationWorkflowViewForViewerWithCard(
		workflow,
		gig,
		quote,
		clientID,
		eventID.String(),
		clientCard,
	)
	event := &models.GigWorkflowEvent{
		ID:                 eventID,
		WorkflowInstanceID: uuid.NullUUID{UUID: workflowID, Valid: true},
		WorkflowVersion:    workflow.Version,
	}

	rebuiltPoster, rebuiltWorker, err := svc.repairWorkflowViewsFromSnapshotOrCurrent(
		context.Background(),
		event,
		&workflowEventSnapshot{},
		workflow,
		gig,
		quote,
		clientView,
		nil,
	)
	if err != nil {
		t.Fatalf("repairWorkflowViewsFromSnapshotOrCurrent() error = %v", err)
	}
	if rebuiltPoster == nil {
		t.Fatal("expected client view to be preserved")
	}
	if rebuiltWorker == nil {
		t.Fatal("expected pro view to be rebuilt")
	}
	if rebuiltWorker.GetViewerId() != proID.String() {
		t.Fatalf("unexpected pro viewer id: %s", rebuiltWorker.GetViewerId())
	}
	if rebuiltWorker.GetSourceEventId() != eventID.String() {
		t.Fatalf("unexpected pro source event id: %s", rebuiltWorker.GetSourceEventId())
	}
	if rebuiltWorker.GetRibbonItem() == nil || rebuiltWorker.GetDetailCard() == nil {
		t.Fatal("expected rebuilt pro workflow view to include ribbon and detail card")
	}
}

func TestRepairWorkflowViewsFromSnapshotOrCurrent_RequiresCanonicalContextWhenViewMissing(t *testing.T) {
	t.Parallel()

	svc := &GigService{}
	event := &models.GigWorkflowEvent{
		ID:                 uuid.New(),
		WorkflowInstanceID: uuid.NullUUID{UUID: uuid.New(), Valid: true},
		WorkflowVersion:    2,
	}

	_, _, err := svc.repairWorkflowViewsFromSnapshotOrCurrent(
		context.Background(),
		event,
		&workflowEventSnapshot{},
		nil,
		nil,
		nil,
		&chatv1.ConversationWorkflowView{
			WorkflowInstanceId: event.WorkflowInstanceID.UUID.String(),
			ViewerId:           uuid.New().String(),
			WorkflowVersion:    2,
		},
		nil,
	)
	if err == nil {
		t.Fatal("expected error when canonical context is missing")
	}
}
