package service

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"

	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	natspkg "git.xsenth.com/neosenth/vihi-gig-service/pkg/nats"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"google.golang.org/protobuf/encoding/protojson"
)

type workflowEventSnapshot struct {
	WorkflowInstanceID string                   `json:"workflow_instance_id"`
	GigID              string                   `json:"gig_id"`
	QuoteID            string                   `json:"quote_id"`
	ConversationID     string                   `json:"conversation_id"`
	EventType          string                   `json:"event_type"`
	WorkflowVersion    int64                    `json:"workflow_version"`
	WorkflowState      string                   `json:"workflow_state"`
	ActorID            string                   `json:"actor_id"`
	ClientID           string                   `json:"client_id"`
	ProID              string                   `json:"pro_id"`
	GigTitle           string                   `json:"gig_title"`
	Price              int64                    `json:"price"`
	Currency           string                   `json:"currency"`
	ContentID          string                   `json:"content_id"`
	ClientViewJSON     json.RawMessage          `json:"client_view_json,omitempty"`
	ProViewJSON        json.RawMessage          `json:"pro_view_json,omitempty"`
	MilestoneCardJSON  json.RawMessage          `json:"milestone_card_json,omitempty"`
	MilestoneEventType string                   `json:"milestone_event_type,omitempty"`
	GigEvent           *natspkg.GigEventPayload `json:"gig_event,omitempty"`
}

const (
	workflowEventTypeQuoteAccepted       = "workflow.quote_accepted"
	workflowEventTypeQuoteRejected       = "workflow.quote_rejected"
	workflowEventTypeProHired            = "workflow.pro_hired"
	workflowEventTypeWorkflowSuperseded  = "workflow.superseded"
	workflowEventTypeStartRequested      = "workflow.start_requested"
	workflowEventTypeStarted             = "workflow.started"
	workflowEventTypeWorkStarted         = "workflow.work_started"
	workflowEventTypeCompletionRequested = "workflow.completion_requested"
	workflowEventTypeWorkflowCompleted   = "workflow.completed"
	workflowEventTypeNotPaidReported     = "workflow.not_paid_reported"
	workflowEventTypeStartReminder       = "workflow.start_reminder"
	workflowEventTypePriceProposed       = "workflow.price_proposed"
	workflowEventTypePriceAccepted       = "workflow.price_accepted"
	workflowEventTypePriceDeclined       = "workflow.price_declined"
	workflowEventTypePriceCancelled      = "workflow.price_cancelled"
	workflowEventTypeReviewStatusUpdated = "workflow.review_status_updated"
	workflowEventTypeCancelledByClient   = "workflow.cancelled_by_client"
	workflowEventTypeCancelledByPro      = "workflow.cancelled_by_pro"
	workflowEventTypeQuoteWithdrawn      = "workflow.quote_withdrawn"
	workflowEventTypeDisputeRaised       = "workflow.dispute_raised"
	workflowEventTypeEscrowHeld          = "workflow.escrow_held"
)

type chatWorkflowEventOutboxPayload struct {
	EventID            string          `json:"event_id"`
	ActorID            string          `json:"actor_id"`
	ClientViewJSON     json.RawMessage `json:"client_view_json,omitempty"`
	ProViewJSON        json.RawMessage `json:"pro_view_json,omitempty"`
	MilestoneJSON      json.RawMessage `json:"milestone_json,omitempty"`
	MilestoneEventType string          `json:"milestone_event_type,omitempty"`
}

type natsGigEventOutboxPayload struct {
	Event natspkg.GigEventPayload `json:"event"`
}

type workflowProjectionIntent struct {
	EventType string
	ActorID   uuid.UUID
	Workflow  *models.GigWorkflowInstance
	Gig       *models.Gig
	Quote     *models.Quote
	Milestone *gigv1.WorkflowCard
	GigEvent  *natspkg.GigEventPayload
}

type gigLifecycleOutboxPayload struct {
	EventType string `json:"event_type,omitempty"`
	GigID     string `json:"gig_id"`
}

func (s *GigService) enqueueGigLifecycleOutboxTx(ctx context.Context, tx *sqlx.Tx, gig *models.Gig, quote *models.Quote, actorID uuid.UUID, payload natspkg.GigEventPayload) error {
	if tx == nil || s.workflowEventRepo == nil || s.outboxRepo == nil || gig == nil {
		return nil
	}
	payload.Event = strings.TrimSpace(payload.Event)
	if payload.Event == "" {
		return fmt.Errorf("gig lifecycle event type is required")
	}
	payload.GigID = gig.ID.String()
	if strings.TrimSpace(payload.ClientID) == "" {
		payload.ClientID = gig.ClientID.String()
	}
	if strings.TrimSpace(payload.GigTitle) == "" {
		payload.GigTitle = gig.Title
	}
	quoteID := uuid.NullUUID{}
	conversationID := uuid.NullUUID{}
	price := int64(0)
	currency := gig.Currency
	if quote != nil {
		quoteID = uuid.NullUUID{UUID: quote.ID, Valid: true}
		price = quote.Amount
		if quote.Currency != "" {
			currency = quote.Currency
		}
		if quote.ConversationID.Valid {
			conversationID = uuid.NullUUID{UUID: quote.ConversationID.UUID, Valid: true}
		}
		if strings.TrimSpace(payload.QuoteID) == "" {
			payload.QuoteID = quote.ID.String()
		}
		if strings.TrimSpace(payload.QuoterID) == "" && quote.QuoterID != uuid.Nil {
			payload.QuoterID = quote.QuoterID.String()
		}
		if strings.TrimSpace(payload.ConversationID) == "" && quote.ConversationID.Valid {
			payload.ConversationID = quote.ConversationID.UUID.String()
		}
	}
	if price == 0 {
		if gig.AcceptedPrice.Valid {
			price = gig.AcceptedPrice.Int64
		} else if gig.EstimatedPrice.Valid {
			price = gig.EstimatedPrice.Int64
		}
	}
	if payload.Amount == 0 && price > 0 {
		payload.Amount = price
	}
	if strings.TrimSpace(payload.Currency) == "" {
		payload.Currency = currency
	}

	snapshotBytes, err := json.Marshal(workflowEventSnapshot{
		GigID:           gig.ID.String(),
		QuoteID:         nullUUIDString(quoteID),
		ConversationID:  nullUUIDString(conversationID),
		EventType:       payload.Event,
		WorkflowVersion: 0,
		WorkflowState:   gig.Status,
		ActorID:         actorID.String(),
		GigTitle:        gig.Title,
		Price:           price,
		Currency:        currency,
		ContentID:       gig.ContentID.String(),
		GigEvent:        &payload,
	})
	if err != nil {
		return fmt.Errorf("marshal gig lifecycle snapshot: %w", err)
	}

	event, err := s.workflowEventRepo.CreateTx(ctx, tx, &models.GigWorkflowEvent{
		GigID:           gig.ID,
		QuoteID:         quoteID,
		ConversationID:  conversationID,
		EventType:       payload.Event,
		WorkflowVersion: 0,
		WorkflowState:   gig.Status,
		ActorID:         actorID,
		Payload:         models.JSONB(snapshotBytes),
	})
	if err != nil {
		return err
	}

	payload.EventID = event.ID.String()
	natsEncoded, err := json.Marshal(natsGigEventOutboxPayload{Event: payload})
	if err != nil {
		return fmt.Errorf("marshal lifecycle nats payload: %w", err)
	}
	if _, err := s.outboxRepo.EnqueueTx(ctx, tx, &models.GigOutboxEvent{
		WorkflowEventID: event.ID,
		Destination:     models.WorkflowOutboxDestinationNATS,
		Operation:       models.WorkflowOutboxOperationGigEventPublish,
		IdempotencyKey:  fmt.Sprintf("gig:%s:event:%s:nats", gig.ID, event.ID),
		Payload:         models.JSONB(natsEncoded),
	}); err != nil {
		return err
	}

	contentEncoded, err := json.Marshal(gigLifecycleOutboxPayload{
		EventType: payload.Event,
		GigID:     gig.ID.String(),
	})
	if err != nil {
		return fmt.Errorf("marshal lifecycle content payload: %w", err)
	}
	if _, err := s.outboxRepo.EnqueueTx(ctx, tx, &models.GigOutboxEvent{
		WorkflowEventID: event.ID,
		Destination:     models.WorkflowOutboxDestinationContent,
		Operation:       models.WorkflowOutboxOperationGigContentSync,
		IdempotencyKey:  fmt.Sprintf("gig:%s:event:%s:content", gig.ID, event.ID),
		Payload:         models.JSONB(contentEncoded),
	}); err != nil {
		return err
	}
	return nil
}

func (s *GigService) enqueueWorkflowProjectionTx(ctx context.Context, tx *sqlx.Tx, intent workflowProjectionIntent) error {
	if tx == nil || s.workflowEventRepo == nil || s.outboxRepo == nil {
		return nil
	}
	if intent.Workflow == nil || intent.Gig == nil || intent.Quote == nil {
		return nil
	}
	workflow := intent.Workflow
	gig := intent.Gig
	quote := intent.Quote
	if workflow.ConversationID == uuid.Nil {
		return fmt.Errorf("workflow %s is missing conversation_id", workflow.ID)
	}
	clientCard := s.buildWorkflowCardForViewerWithThumbnail(ctx, workflow, gig, quote, workflow.ClientID, "")
	proCard := s.buildWorkflowCardForViewerWithThumbnail(ctx, workflow, gig, quote, workflow.ProID, "")
	clientView := s.buildConversationWorkflowViewForViewerWithCard(workflow, gig, quote, workflow.ClientID, "", clientCard)
	proView := s.buildConversationWorkflowViewForViewerWithCard(workflow, gig, quote, workflow.ProID, "", proCard)
	if clientView == nil || proView == nil {
		return fmt.Errorf(
			"workflow %s event_type=%s version=%d missing viewer-scoped workflow view has_client=%t has_pro=%t",
			workflow.ID,
			strings.TrimSpace(intent.EventType),
			workflow.Version,
			clientView != nil,
			proView != nil,
		)
	}
	clientViewJSON, err := marshalWorkflowViewJSON(clientView)
	if err != nil {
		return fmt.Errorf("marshal client workflow view: %w", err)
	}
	proViewJSON, err := marshalWorkflowViewJSON(proView)
	if err != nil {
		return fmt.Errorf("marshal pro workflow view: %w", err)
	}
	milestoneCardJSON, err := marshalWorkflowCardJSON(intent.Milestone)
	if err != nil {
		return fmt.Errorf("marshal milestone workflow card: %w", err)
	}
	var gigEventSnapshot *natspkg.GigEventPayload
	if intent.GigEvent != nil {
		gigEvent := *intent.GigEvent
		if gigEvent.Amount == 0 {
			gigEvent.Amount = quote.Amount
		}
		if strings.TrimSpace(gigEvent.Currency) == "" {
			gigEvent.Currency = quote.Currency
		}
		gigEventSnapshot = &gigEvent
	}
	eventPayload, err := json.Marshal(workflowEventSnapshot{
		WorkflowInstanceID: workflow.ID.String(),
		GigID:              gig.ID.String(),
		QuoteID:            quote.ID.String(),
		ConversationID:     workflow.ConversationID.String(),
		EventType:          strings.TrimSpace(intent.EventType),
		WorkflowVersion:    workflow.Version,
		WorkflowState:      workflow.State,
		ActorID:            intent.ActorID.String(),
		ClientID:           workflow.ClientID.String(),
		ProID:              workflow.ProID.String(),
		GigTitle:           gig.Title,
		Price:              quote.Amount,
		Currency:           quote.Currency,
		ContentID:          gig.ContentID.String(),
		ClientViewJSON:     clientViewJSON,
		ProViewJSON:        proViewJSON,
		MilestoneCardJSON:  milestoneCardJSON,
		MilestoneEventType: strings.TrimSpace(intent.EventType),
		GigEvent:           gigEventSnapshot,
	})
	if err != nil {
		return fmt.Errorf("marshal workflow event payload: %w", err)
	}

	event, err := s.workflowEventRepo.CreateTx(ctx, tx, &models.GigWorkflowEvent{
		WorkflowInstanceID: uuid.NullUUID{UUID: workflow.ID, Valid: true},
		GigID:              gig.ID,
		QuoteID:            uuid.NullUUID{UUID: quote.ID, Valid: true},
		ConversationID:     uuid.NullUUID{UUID: workflow.ConversationID, Valid: true},
		EventType:          strings.TrimSpace(intent.EventType),
		WorkflowVersion:    workflow.Version,
		WorkflowState:      workflow.State,
		ActorID:            intent.ActorID,
		Payload:            models.JSONB(eventPayload),
	})
	if err != nil {
		return err
	}

	if clientView != nil {
		clientView.SourceEventId = event.ID.String()
	}
	if proView != nil {
		proView.SourceEventId = event.ID.String()
	}
	if err := s.enqueueWorkflowChatEventTx(ctx, tx, event, intent.ActorID, clientView, proView, intent.EventType, intent.Milestone); err != nil {
		return err
	}
	if gigEventSnapshot != nil {
		gigEvent := *gigEventSnapshot
		gigEvent.EventID = event.ID.String()
		gigEvent.WorkflowInstanceID = workflow.ID.String()
		encoded, err := json.Marshal(natsGigEventOutboxPayload{Event: gigEvent})
		if err != nil {
			return fmt.Errorf("marshal nats outbox payload: %w", err)
		}
		_, err = s.outboxRepo.EnqueueTx(ctx, tx, &models.GigOutboxEvent{
			WorkflowEventID: event.ID,
			Destination:     models.WorkflowOutboxDestinationNATS,
			Operation:       models.WorkflowOutboxOperationGigEventPublish,
			IdempotencyKey:  fmt.Sprintf("workflow:%s:event:%s:nats", workflow.ID, event.ID),
			Payload:         models.JSONB(encoded),
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func marshalWorkflowViewJSON(view *chatv1.ConversationWorkflowView) (json.RawMessage, error) {
	if view == nil {
		return nil, nil
	}
	viewJSON, err := protojson.Marshal(view)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(viewJSON), nil
}

func marshalWorkflowCardJSON(card *gigv1.WorkflowCard) (json.RawMessage, error) {
	if card == nil {
		return nil, nil
	}
	cardJSON, err := protojson.Marshal(card)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(cardJSON), nil
}

func decodeWorkflowEventSnapshot(event *models.GigWorkflowEvent) (*workflowEventSnapshot, error) {
	if event == nil {
		return nil, fmt.Errorf("workflow event is required")
	}
	snapshot := &workflowEventSnapshot{}
	if len(event.Payload) == 0 {
		return snapshot, nil
	}
	if err := json.Unmarshal(event.Payload, snapshot); err != nil {
		return nil, fmt.Errorf("decode workflow event snapshot: %w", err)
	}
	return snapshot, nil
}

func (s *GigService) enqueueWorkflowChatEventTx(
	ctx context.Context,
	tx *sqlx.Tx,
	event *models.GigWorkflowEvent,
	actorID uuid.UUID,
	clientView *chatv1.ConversationWorkflowView,
	proView *chatv1.ConversationWorkflowView,
	milestoneEventType string,
	milestoneCard *gigv1.WorkflowCard,
) error {
	if event == nil {
		return nil
	}
	clientViewJSON, err := marshalWorkflowViewJSON(clientView)
	if err != nil {
		return fmt.Errorf("marshal client workflow view: %w", err)
	}
	proViewJSON, err := marshalWorkflowViewJSON(proView)
	if err != nil {
		return fmt.Errorf("marshal pro workflow view: %w", err)
	}
	milestoneJSON, err := marshalWorkflowCardJSON(milestoneCard)
	if err != nil {
		return fmt.Errorf("marshal milestone workflow card: %w", err)
	}
	encoded, err := json.Marshal(chatWorkflowEventOutboxPayload{
		EventID:            event.ID.String(),
		ActorID:            actorID.String(),
		ClientViewJSON:     clientViewJSON,
		ProViewJSON:        proViewJSON,
		MilestoneJSON:      milestoneJSON,
		MilestoneEventType: strings.TrimSpace(milestoneEventType),
	})
	if err != nil {
		return fmt.Errorf("marshal workflow chat-event outbox payload: %w", err)
	}
	_, err = s.outboxRepo.EnqueueTx(ctx, tx, &models.GigOutboxEvent{
		WorkflowEventID: event.ID,
		Destination:     models.WorkflowOutboxDestinationChat,
		Operation:       models.WorkflowOutboxOperationApplyWorkflowEvent,
		IdempotencyKey:  fmt.Sprintf("workflow:%s:event:%s:chat_apply", nullUUIDString(event.WorkflowInstanceID), event.ID),
		Payload:         models.JSONB(encoded),
	})
	return err
}

func (s *GigService) rebuildWorkflowOutboxFromEventTx(ctx context.Context, tx *sqlx.Tx, event *models.GigWorkflowEvent) error {
	if tx == nil || event == nil || s.outboxRepo == nil {
		return nil
	}
	if !event.WorkflowInstanceID.Valid {
		return s.rebuildGigLifecycleOutboxFromEventTx(ctx, tx, event)
	}
	if err := s.rebuildWorkflowChatOutboxFromEventTx(ctx, tx, event); err != nil {
		return err
	}
	snapshot, err := decodeWorkflowEventSnapshot(event)
	if err != nil {
		return err
	}
	if snapshot.GigEvent != nil {
		gigEvent := *snapshot.GigEvent
		gigEvent.EventID = event.ID.String()
		gigEvent.WorkflowInstanceID = nullUUIDString(event.WorkflowInstanceID)
		encoded, err := json.Marshal(natsGigEventOutboxPayload{Event: gigEvent})
		if err != nil {
			return fmt.Errorf("marshal rebuilt nats outbox payload: %w", err)
		}
		_, err = s.outboxRepo.EnqueueTx(ctx, tx, &models.GigOutboxEvent{
			WorkflowEventID: event.ID,
			Destination:     models.WorkflowOutboxDestinationNATS,
			Operation:       models.WorkflowOutboxOperationGigEventPublish,
			IdempotencyKey:  fmt.Sprintf("workflow:%s:event:%s:nats", nullUUIDString(event.WorkflowInstanceID), event.ID),
			Payload:         models.JSONB(encoded),
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *GigService) rebuildWorkflowChatOutboxFromEventTx(
	ctx context.Context,
	tx *sqlx.Tx,
	event *models.GigWorkflowEvent,
) error {
	if tx == nil || event == nil || s.outboxRepo == nil || !event.WorkflowInstanceID.Valid {
		return nil
	}
	snapshot, err := decodeWorkflowEventSnapshot(event)
	if err != nil {
		return err
	}
	actorID := event.ActorID
	if actorID == uuid.Nil && strings.TrimSpace(snapshot.ActorID) != "" {
		actorID, err = uuid.Parse(strings.TrimSpace(snapshot.ActorID))
		if err != nil {
			return fmt.Errorf("parse workflow actor_id: %w", err)
		}
	}
	var clientView *chatv1.ConversationWorkflowView
	if len(snapshot.ClientViewJSON) > 0 {
		clientView = &chatv1.ConversationWorkflowView{}
		if err := protojson.Unmarshal(snapshot.ClientViewJSON, clientView); err != nil {
			return fmt.Errorf("decode client workflow view: %w", err)
		}
		clientView.SourceEventId = event.ID.String()
	}
	var proView *chatv1.ConversationWorkflowView
	if len(snapshot.ProViewJSON) > 0 {
		proView = &chatv1.ConversationWorkflowView{}
		if err := protojson.Unmarshal(snapshot.ProViewJSON, proView); err != nil {
			return fmt.Errorf("decode pro workflow view: %w", err)
		}
		proView.SourceEventId = event.ID.String()
	}
	if clientView == nil || proView == nil {
		return fmt.Errorf(
			"workflow event snapshot missing viewer-scoped workflow view workflow=%s event=%s version=%d has_client=%t has_pro=%t",
			nullUUIDString(event.WorkflowInstanceID),
			event.ID,
			event.WorkflowVersion,
			clientView != nil,
			proView != nil,
		)
	}
	var milestoneCard *gigv1.WorkflowCard
	if len(snapshot.MilestoneCardJSON) > 0 {
		milestoneCard = &gigv1.WorkflowCard{}
		if err := protojson.Unmarshal(snapshot.MilestoneCardJSON, milestoneCard); err != nil {
			return fmt.Errorf("decode milestone card: %w", err)
		}
	}
	if err := s.enqueueWorkflowChatEventTx(ctx, tx, event, actorID, clientView, proView, snapshot.MilestoneEventType, milestoneCard); err != nil {
		return err
	}
	return nil
}

func (s *GigService) rebuildWorkflowChatOutboxForRepairTx(
	ctx context.Context,
	tx *sqlx.Tx,
	event *models.GigWorkflowEvent,
) error {
	if tx == nil || event == nil || s.outboxRepo == nil || !event.WorkflowInstanceID.Valid {
		return nil
	}
	snapshot, err := decodeWorkflowEventSnapshot(event)
	if err != nil {
		return err
	}
	actorID := event.ActorID
	if actorID == uuid.Nil && strings.TrimSpace(snapshot.ActorID) != "" {
		actorID, err = uuid.Parse(strings.TrimSpace(snapshot.ActorID))
		if err != nil {
			return fmt.Errorf("parse workflow actor_id: %w", err)
		}
	}

	clientView, proView, err := s.repairWorkflowViewsFromEvent(ctx, event, snapshot)
	if err != nil {
		return err
	}

	var milestoneCard *gigv1.WorkflowCard
	if len(snapshot.MilestoneCardJSON) > 0 {
		milestoneCard = &gigv1.WorkflowCard{}
		if err := protojson.Unmarshal(snapshot.MilestoneCardJSON, milestoneCard); err != nil {
			return fmt.Errorf("decode milestone card: %w", err)
		}
	}
	if err := s.enqueueWorkflowChatEventTx(
		ctx,
		tx,
		event,
		actorID,
		clientView,
		proView,
		snapshot.MilestoneEventType,
		milestoneCard,
	); err != nil {
		return err
	}
	return nil
}

func (s *GigService) repairWorkflowViewsFromEvent(
	ctx context.Context,
	event *models.GigWorkflowEvent,
	snapshot *workflowEventSnapshot,
) (*chatv1.ConversationWorkflowView, *chatv1.ConversationWorkflowView, error) {
	if event == nil || !event.WorkflowInstanceID.Valid {
		return nil, nil, fmt.Errorf("workflow event is required")
	}
	if snapshot == nil {
		return nil, nil, fmt.Errorf("workflow event snapshot is required")
	}

	var clientView *chatv1.ConversationWorkflowView
	if len(snapshot.ClientViewJSON) > 0 {
		clientView = &chatv1.ConversationWorkflowView{}
		if err := protojson.Unmarshal(snapshot.ClientViewJSON, clientView); err != nil {
			return nil, nil, fmt.Errorf("decode client workflow view: %w", err)
		}
		clientView.SourceEventId = event.ID.String()
	}
	var proView *chatv1.ConversationWorkflowView
	if len(snapshot.ProViewJSON) > 0 {
		proView = &chatv1.ConversationWorkflowView{}
		if err := protojson.Unmarshal(snapshot.ProViewJSON, proView); err != nil {
			return nil, nil, fmt.Errorf("decode pro workflow view: %w", err)
		}
		proView.SourceEventId = event.ID.String()
	}
	if clientView != nil && proView != nil {
		return clientView, proView, nil
	}

	workflow, gig, quote, _, err := s.loadWorkflowContext(ctx, event.WorkflowInstanceID.UUID)
	if err != nil {
		return nil, nil, fmt.Errorf("load canonical workflow context for repair: %w", err)
	}
	return s.repairWorkflowViewsFromSnapshotOrCurrent(
		ctx,
		event,
		snapshot,
		workflow,
		gig,
		quote,
		clientView,
		proView,
	)
}

func (s *GigService) repairWorkflowViewsFromSnapshotOrCurrent(
	ctx context.Context,
	event *models.GigWorkflowEvent,
	snapshot *workflowEventSnapshot,
	workflow *models.GigWorkflowInstance,
	gig *models.Gig,
	quote *models.Quote,
	clientView *chatv1.ConversationWorkflowView,
	proView *chatv1.ConversationWorkflowView,
) (*chatv1.ConversationWorkflowView, *chatv1.ConversationWorkflowView, error) {
	if event == nil || !event.WorkflowInstanceID.Valid {
		return nil, nil, fmt.Errorf("workflow event is required")
	}
	if snapshot == nil {
		return nil, nil, fmt.Errorf("workflow event snapshot is required")
	}
	if clientView != nil && proView != nil {
		return clientView, proView, nil
	}
	if workflow == nil || gig == nil || quote == nil {
		return nil, nil, fmt.Errorf("canonical workflow context is required when a viewer-scoped view is missing")
	}
	clientCard := s.buildWorkflowCardForViewerWithThumbnail(ctx, workflow, gig, quote, workflow.ClientID, "")
	proCard := s.buildWorkflowCardForViewerWithThumbnail(ctx, workflow, gig, quote, workflow.ProID, "")
	clientView = s.buildConversationWorkflowViewForViewerWithCard(
		workflow,
		gig,
		quote,
		workflow.ClientID,
		event.ID.String(),
		clientCard,
	)
	proView = s.buildConversationWorkflowViewForViewerWithCard(
		workflow,
		gig,
		quote,
		workflow.ProID,
		event.ID.String(),
		proCard,
	)
	if clientView == nil || proView == nil {
		return nil, nil, fmt.Errorf(
			"canonical workflow repair missing viewer-scoped workflow view workflow=%s event=%s version=%d has_client=%t has_pro=%t",
			nullUUIDString(event.WorkflowInstanceID),
			event.ID,
			event.WorkflowVersion,
			clientView != nil,
			proView != nil,
		)
	}
	log.Printf(
		"[workflow-outbox] rebuilt canonical workflow chat views for repair workflow=%s event=%s version=%d",
		nullUUIDString(event.WorkflowInstanceID),
		event.ID,
		event.WorkflowVersion,
	)
	return clientView, proView, nil
}

func (s *GigService) rebuildGigLifecycleOutboxFromEventTx(ctx context.Context, tx *sqlx.Tx, event *models.GigWorkflowEvent) error {
	if tx == nil || event == nil || s.outboxRepo == nil {
		return nil
	}
	snapshot, err := decodeWorkflowEventSnapshot(event)
	if err != nil {
		return err
	}
	gigID := strings.TrimSpace(snapshot.GigID)
	if gigID == "" {
		gigID = event.GigID.String()
	}
	if gigID == "" {
		return fmt.Errorf("gig lifecycle event %s missing gig_id", event.ID)
	}
	if snapshot.GigEvent != nil {
		gigEvent := *snapshot.GigEvent
		gigEvent.EventID = event.ID.String()
		encoded, err := json.Marshal(natsGigEventOutboxPayload{Event: gigEvent})
		if err != nil {
			return fmt.Errorf("marshal lifecycle nats rebuild payload: %w", err)
		}
		if _, err := s.outboxRepo.EnqueueTx(ctx, tx, &models.GigOutboxEvent{
			WorkflowEventID: event.ID,
			Destination:     models.WorkflowOutboxDestinationNATS,
			Operation:       models.WorkflowOutboxOperationGigEventPublish,
			IdempotencyKey:  fmt.Sprintf("gig:%s:event:%s:nats", gigID, event.ID),
			Payload:         models.JSONB(encoded),
		}); err != nil {
			return err
		}
	}
	contentPayload, err := json.Marshal(gigLifecycleOutboxPayload{
		EventType: firstNonEmpty(strings.TrimSpace(snapshot.EventType), event.EventType),
		GigID:     gigID,
	})
	if err != nil {
		return fmt.Errorf("marshal lifecycle content rebuild payload: %w", err)
	}
	_, err = s.outboxRepo.EnqueueTx(ctx, tx, &models.GigOutboxEvent{
		WorkflowEventID: event.ID,
		Destination:     models.WorkflowOutboxDestinationContent,
		Operation:       models.WorkflowOutboxOperationGigContentSync,
		IdempotencyKey:  fmt.Sprintf("gig:%s:event:%s:content", gigID, event.ID),
		Payload:         models.JSONB(contentPayload),
	})
	return err
}

func nullUUIDString(v uuid.NullUUID) string {
	if !v.Valid || v.UUID == uuid.Nil {
		return ""
	}
	return v.UUID.String()
}
