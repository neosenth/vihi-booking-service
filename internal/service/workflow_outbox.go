package service

import (
	"context"
	"encoding/json"
	"fmt"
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
	WorkflowInstanceID   string                   `json:"workflow_instance_id"`
	GigID                string                   `json:"gig_id"`
	QuoteID              string                   `json:"quote_id"`
	ConversationID       string                   `json:"conversation_id"`
	EventType            string                   `json:"event_type"`
	WorkflowVersion      int64                    `json:"workflow_version"`
	WorkflowState        string                   `json:"workflow_state"`
	ActorID              string                   `json:"actor_id"`
	PosterID             string                   `json:"poster_id"`
	WorkerID             string                   `json:"worker_id"`
	GigTitle             string                   `json:"gig_title"`
	Price                int64                    `json:"price"`
	Currency             string                   `json:"currency"`
	ContentID            string                   `json:"content_id"`
	PosterProjectionJSON json.RawMessage          `json:"poster_projection_json,omitempty"`
	WorkerProjectionJSON json.RawMessage          `json:"worker_projection_json,omitempty"`
	MilestoneCardJSON    json.RawMessage          `json:"milestone_card_json,omitempty"`
	GigEvent             *natspkg.GigEventPayload `json:"gig_event,omitempty"`
}

const (
	workflowEventTypeQuoteAccepted        = "workflow.quote_accepted"
	workflowEventTypeQuoteRejected        = "workflow.quote_rejected"
	workflowEventTypeWorkerHired          = "workflow.worker_hired"
	workflowEventTypeWorkflowSuperseded   = "workflow.superseded"
	workflowEventTypeStartRequested       = "workflow.start_requested"
	workflowEventTypeStartApproved        = "workflow.start_approved"
	workflowEventTypeHappyCodeIssued      = "workflow.happy_code_issued"
	workflowEventTypeHappyCodeRegenerated = "workflow.happy_code_regenerated"
	workflowEventTypeHappyCodeResent      = "workflow.happy_code_resent"
	workflowEventTypeWorkflowCompleted    = "workflow.completed"
	workflowEventTypeRatingSubmitted      = "workflow.rating_submitted"
	workflowEventTypeCancelledByPoster    = "workflow.cancelled_by_poster"
	workflowEventTypeCancelledByWorker    = "workflow.cancelled_by_worker"
	workflowEventTypeQuoteWithdrawn       = "workflow.quote_withdrawn"
)

type chatWorkflowProjectionOutboxPayload struct {
	EventID        string          `json:"event_id"`
	ActorID        string          `json:"actor_id"`
	ProjectionJSON json.RawMessage `json:"projection_json,omitempty"`
	MilestoneJSON  json.RawMessage `json:"milestone_json,omitempty"`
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
	if strings.TrimSpace(payload.PosterID) == "" {
		payload.PosterID = gig.PosterID.String()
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
	posterCard := s.buildWorkflowCardForViewerWithThumbnail(ctx, workflow, gig, quote, workflow.PosterID, "")
	workerCard := s.buildWorkflowCardForViewerWithThumbnail(ctx, workflow, gig, quote, workflow.WorkerID, "")
	posterProjection := s.buildConversationWorkflowProjectionForViewerWithCard(workflow, gig, quote, workflow.PosterID, "", posterCard)
	workerProjection := s.buildConversationWorkflowProjectionForViewerWithCard(workflow, gig, quote, workflow.WorkerID, "", workerCard)
	posterProjectionJSON, err := marshalWorkflowProjectionJSON(posterProjection)
	if err != nil {
		return fmt.Errorf("marshal poster workflow projection: %w", err)
	}
	workerProjectionJSON, err := marshalWorkflowProjectionJSON(workerProjection)
	if err != nil {
		return fmt.Errorf("marshal worker workflow projection: %w", err)
	}
	milestoneCardJSON, err := marshalWorkflowCardJSON(intent.Milestone)
	if err != nil {
		return fmt.Errorf("marshal milestone workflow card: %w", err)
	}
	eventPayload, err := json.Marshal(workflowEventSnapshot{
		WorkflowInstanceID:   workflow.ID.String(),
		GigID:                gig.ID.String(),
		QuoteID:              quote.ID.String(),
		ConversationID:       workflow.ConversationID.String(),
		EventType:            strings.TrimSpace(intent.EventType),
		WorkflowVersion:      workflow.Version,
		WorkflowState:        workflow.State,
		ActorID:              intent.ActorID.String(),
		PosterID:             workflow.PosterID.String(),
		WorkerID:             workflow.WorkerID.String(),
		GigTitle:             gig.Title,
		Price:                quote.Amount,
		Currency:             quote.Currency,
		ContentID:            gig.ContentID.String(),
		PosterProjectionJSON: posterProjectionJSON,
		WorkerProjectionJSON: workerProjectionJSON,
		MilestoneCardJSON:    milestoneCardJSON,
		GigEvent:             intent.GigEvent,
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

	if posterProjection != nil {
		posterProjection.SourceEventId = event.ID.String()
	}
	if workerProjection != nil {
		workerProjection.SourceEventId = event.ID.String()
	}
	if err := s.enqueueWorkflowProjectionTxForViewer(ctx, tx, event, intent.ActorID, posterProjection); err != nil {
		return err
	}
	if err := s.enqueueWorkflowProjectionTxForViewer(ctx, tx, event, intent.ActorID, workerProjection); err != nil {
		return err
	}
	if intent.Milestone != nil {
		if err := s.enqueueWorkflowMilestoneTx(ctx, tx, event, intent.ActorID, intent.Milestone); err != nil {
			return err
		}
	}
	if intent.GigEvent != nil {
		gigEvent := *intent.GigEvent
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

func marshalWorkflowProjectionJSON(projection *chatv1.ConversationWorkflowProjection) (json.RawMessage, error) {
	if projection == nil {
		return nil, nil
	}
	projectionJSON, err := protojson.Marshal(projection)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(projectionJSON), nil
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

func (s *GigService) enqueueWorkflowProjectionTxForViewer(ctx context.Context, tx *sqlx.Tx, event *models.GigWorkflowEvent, actorID uuid.UUID, projection *chatv1.ConversationWorkflowProjection) error {
	if event == nil || projection == nil {
		return nil
	}
	projectionJSON, err := protojson.Marshal(projection)
	if err != nil {
		return fmt.Errorf("marshal workflow projection: %w", err)
	}
	encoded, err := json.Marshal(chatWorkflowProjectionOutboxPayload{
		EventID:        event.ID.String(),
		ActorID:        actorID.String(),
		ProjectionJSON: projectionJSON,
	})
	if err != nil {
		return fmt.Errorf("marshal workflow projection outbox payload: %w", err)
	}
	_, err = s.outboxRepo.EnqueueTx(ctx, tx, &models.GigOutboxEvent{
		WorkflowEventID: event.ID,
		Destination:     models.WorkflowOutboxDestinationChat,
		Operation:       models.WorkflowOutboxOperationWorkflowProjectionUpsert,
		IdempotencyKey:  fmt.Sprintf("workflow:%s:event:%s:viewer:%s:projection", nullUUIDString(event.WorkflowInstanceID), event.ID, strings.TrimSpace(projection.GetViewerId())),
		Payload:         models.JSONB(encoded),
	})
	return err
}

func (s *GigService) enqueueWorkflowMilestoneTx(ctx context.Context, tx *sqlx.Tx, event *models.GigWorkflowEvent, actorID uuid.UUID, card *gigv1.WorkflowCard) error {
	if event == nil || card == nil {
		return nil
	}
	cardJSON, err := protojson.Marshal(card)
	if err != nil {
		return fmt.Errorf("marshal workflow milestone card: %w", err)
	}
	encoded, err := json.Marshal(chatWorkflowProjectionOutboxPayload{
		EventID:       event.ID.String(),
		ActorID:       actorID.String(),
		MilestoneJSON: cardJSON,
	})
	if err != nil {
		return fmt.Errorf("marshal workflow milestone outbox payload: %w", err)
	}
	_, err = s.outboxRepo.EnqueueTx(ctx, tx, &models.GigOutboxEvent{
		WorkflowEventID: event.ID,
		Destination:     models.WorkflowOutboxDestinationChat,
		Operation:       models.WorkflowOutboxOperationMilestoneUpsert,
		IdempotencyKey:  fmt.Sprintf("workflow:%s:event:%s:milestone", nullUUIDString(event.WorkflowInstanceID), event.ID),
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
	if len(snapshot.PosterProjectionJSON) > 0 {
		projection := &chatv1.ConversationWorkflowProjection{}
		if err := protojson.Unmarshal(snapshot.PosterProjectionJSON, projection); err != nil {
			return fmt.Errorf("decode poster projection: %w", err)
		}
		projection.SourceEventId = event.ID.String()
		if err := s.enqueueWorkflowProjectionTxForViewer(ctx, tx, event, actorID, projection); err != nil {
			return err
		}
	}
	if len(snapshot.WorkerProjectionJSON) > 0 {
		projection := &chatv1.ConversationWorkflowProjection{}
		if err := protojson.Unmarshal(snapshot.WorkerProjectionJSON, projection); err != nil {
			return fmt.Errorf("decode worker projection: %w", err)
		}
		projection.SourceEventId = event.ID.String()
		if err := s.enqueueWorkflowProjectionTxForViewer(ctx, tx, event, actorID, projection); err != nil {
			return err
		}
	}
	if len(snapshot.MilestoneCardJSON) > 0 {
		card := &gigv1.WorkflowCard{}
		if err := protojson.Unmarshal(snapshot.MilestoneCardJSON, card); err != nil {
			return fmt.Errorf("decode milestone card: %w", err)
		}
		if err := s.enqueueWorkflowMilestoneTx(ctx, tx, event, actorID, card); err != nil {
			return err
		}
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
