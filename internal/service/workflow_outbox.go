package service

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	jobv1 "git.xsenth.com/neosenth/vihi-gen-go/job/v1"
	"git.xsenth.com/neosenth/vihi-job-service/internal/models"
	natspkg "git.xsenth.com/neosenth/vihi-job-service/pkg/nats"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"google.golang.org/protobuf/encoding/protojson"
)

type workflowEventSnapshot struct {
	WorkflowInstanceID string                   `json:"workflow_instance_id"`
	JobID              string                   `json:"job_id"`
	BidID              string                   `json:"bid_id"`
	ConversationID     string                   `json:"conversation_id"`
	EventType          string                   `json:"event_type"`
	WorkflowVersion    int64                    `json:"workflow_version"`
	WorkflowState      string                   `json:"workflow_state"`
	ActorID            string                   `json:"actor_id"`
	PosterID           string                   `json:"poster_id"`
	WorkerID           string                   `json:"worker_id"`
	JobTitle           string                   `json:"job_title"`
	Price              int64                    `json:"price"`
	Currency           string                   `json:"currency"`
	ContentID          string                   `json:"content_id"`
	PosterCardJSON     json.RawMessage          `json:"poster_card_json,omitempty"`
	WorkerCardJSON     json.RawMessage          `json:"worker_card_json,omitempty"`
	MilestoneCardJSON  json.RawMessage          `json:"milestone_card_json,omitempty"`
	JobEvent           *natspkg.JobEventPayload `json:"job_event,omitempty"`
}

const (
	workflowEventTypeBidAccepted          = "workflow.bid_accepted"
	workflowEventTypeBidRejected          = "workflow.bid_rejected"
	workflowEventTypeWorkerHired          = "workflow.worker_hired"
	workflowEventTypeWorkflowSuperseded   = "workflow.superseded"
	workflowEventTypeStartRequested       = "workflow.start_requested"
	workflowEventTypeStartApproved        = "workflow.start_approved"
	workflowEventTypeCompletionRequested  = "workflow.completion_requested"
	workflowEventTypeHappyCodeIssued      = "workflow.happy_code_issued"
	workflowEventTypeHappyCodeRegenerated = "workflow.happy_code_regenerated"
	workflowEventTypeHappyCodeResent      = "workflow.happy_code_resent"
	workflowEventTypeWorkflowCompleted    = "workflow.completed"
	workflowEventTypeRatingSubmitted      = "workflow.rating_submitted"
	workflowEventTypeCancelledByPoster    = "workflow.cancelled_by_poster"
	workflowEventTypeCancelledByWorker    = "workflow.cancelled_by_worker"
	workflowEventTypeCancellationRequest  = "workflow.cancellation_requested"
	workflowEventTypeBidWithdrawn         = "workflow.bid_withdrawn"
)

type chatSmartCardOutboxPayload struct {
	EventID            string          `json:"event_id"`
	ConversationID     string          `json:"conversation_id"`
	ActorID            string          `json:"actor_id"`
	RecipientID        string          `json:"recipient_id"`
	JobID              string          `json:"job_id"`
	WorkflowInstanceID string          `json:"workflow_instance_id"`
	SmartProjectionKey string          `json:"smart_projection_key"`
	SmartVersion       int64           `json:"smart_version"`
	VisibleToUserID    string          `json:"visible_to_user_id,omitempty"`
	SmartCardJSON      json.RawMessage `json:"smart_card_json"`
}

type natsJobEventOutboxPayload struct {
	Event natspkg.JobEventPayload `json:"event"`
}

type workflowProjectionIntent struct {
	EventType string
	ActorID   uuid.UUID
	Workflow  *models.JobWorkflowInstance
	Job       *models.Job
	Bid       *models.Bid
	Milestone *jobv1.WorkflowCard
	JobEvent  *natspkg.JobEventPayload
}

type jobLifecycleOutboxPayload struct {
	EventType string `json:"event_type,omitempty"`
	JobID     string `json:"job_id"`
}

func (s *JobService) enqueueJobLifecycleOutboxTx(ctx context.Context, tx *sqlx.Tx, job *models.Job, bid *models.Bid, actorID uuid.UUID, payload natspkg.JobEventPayload) error {
	if tx == nil || s.workflowEventRepo == nil || s.outboxRepo == nil || job == nil {
		return nil
	}
	payload.Event = strings.TrimSpace(payload.Event)
	if payload.Event == "" {
		return fmt.Errorf("job lifecycle event type is required")
	}
	payload.JobID = job.ID.String()
	if strings.TrimSpace(payload.PosterID) == "" {
		payload.PosterID = job.PosterID.String()
	}
	if strings.TrimSpace(payload.JobTitle) == "" {
		payload.JobTitle = job.Title
	}
	bidID := uuid.NullUUID{}
	conversationID := uuid.NullUUID{}
	price := int64(0)
	currency := job.Currency
	if bid != nil {
		bidID = uuid.NullUUID{UUID: bid.ID, Valid: true}
		price = bid.Amount
		if bid.Currency != "" {
			currency = bid.Currency
		}
		if bid.ConversationID.Valid {
			conversationID = uuid.NullUUID{UUID: bid.ConversationID.UUID, Valid: true}
		}
		if strings.TrimSpace(payload.BidID) == "" {
			payload.BidID = bid.ID.String()
		}
		if strings.TrimSpace(payload.BidderID) == "" && bid.BidderID != uuid.Nil {
			payload.BidderID = bid.BidderID.String()
		}
		if strings.TrimSpace(payload.ConversationID) == "" && bid.ConversationID.Valid {
			payload.ConversationID = bid.ConversationID.UUID.String()
		}
	}
	if price == 0 {
		if job.AcceptedPrice.Valid {
			price = job.AcceptedPrice.Int64
		} else if job.EstimatedPrice.Valid {
			price = job.EstimatedPrice.Int64
		}
	}

	snapshotBytes, err := json.Marshal(workflowEventSnapshot{
		JobID:           job.ID.String(),
		BidID:           nullUUIDString(bidID),
		ConversationID:  nullUUIDString(conversationID),
		EventType:       payload.Event,
		WorkflowVersion: 0,
		WorkflowState:   job.Status,
		ActorID:         actorID.String(),
		JobTitle:        job.Title,
		Price:           price,
		Currency:        currency,
		ContentID:       job.ContentID.String(),
		JobEvent:        &payload,
	})
	if err != nil {
		return fmt.Errorf("marshal job lifecycle snapshot: %w", err)
	}

	event, err := s.workflowEventRepo.CreateTx(ctx, tx, &models.JobWorkflowEvent{
		JobID:           job.ID,
		BidID:           bidID,
		ConversationID:  conversationID,
		EventType:       payload.Event,
		WorkflowVersion: 0,
		WorkflowState:   job.Status,
		ActorID:         actorID,
		Payload:         models.JSONB(snapshotBytes),
	})
	if err != nil {
		return err
	}

	payload.EventID = event.ID.String()
	natsEncoded, err := json.Marshal(natsJobEventOutboxPayload{Event: payload})
	if err != nil {
		return fmt.Errorf("marshal lifecycle nats payload: %w", err)
	}
	if _, err := s.outboxRepo.EnqueueTx(ctx, tx, &models.JobOutboxEvent{
		WorkflowEventID: event.ID,
		Destination:     models.WorkflowOutboxDestinationNATS,
		Operation:       models.WorkflowOutboxOperationJobEventPublish,
		IdempotencyKey:  fmt.Sprintf("job:%s:event:%s:nats", job.ID, event.ID),
		Payload:         models.JSONB(natsEncoded),
	}); err != nil {
		return err
	}

	contentEncoded, err := json.Marshal(jobLifecycleOutboxPayload{
		EventType: payload.Event,
		JobID:     job.ID.String(),
	})
	if err != nil {
		return fmt.Errorf("marshal lifecycle content payload: %w", err)
	}
	if _, err := s.outboxRepo.EnqueueTx(ctx, tx, &models.JobOutboxEvent{
		WorkflowEventID: event.ID,
		Destination:     models.WorkflowOutboxDestinationContent,
		Operation:       models.WorkflowOutboxOperationJobContentSync,
		IdempotencyKey:  fmt.Sprintf("job:%s:event:%s:content", job.ID, event.ID),
		Payload:         models.JSONB(contentEncoded),
	}); err != nil {
		return err
	}
	return nil
}

func (s *JobService) enqueueWorkflowProjectionTx(ctx context.Context, tx *sqlx.Tx, intent workflowProjectionIntent) error {
	if tx == nil || s.workflowEventRepo == nil || s.outboxRepo == nil {
		return nil
	}
	if intent.Workflow == nil || intent.Job == nil || intent.Bid == nil {
		return nil
	}
	workflow := intent.Workflow
	job := intent.Job
	bid := intent.Bid
	if workflow.ConversationID == uuid.Nil {
		return fmt.Errorf("workflow %s is missing conversation_id", workflow.ID)
	}
	posterCard := s.buildWorkflowCardForViewerWithThumbnail(ctx, workflow, job, bid, workflow.PosterID, "")
	workerCard := s.buildWorkflowCardForViewerWithThumbnail(ctx, workflow, job, bid, workflow.WorkerID, "")
	posterCardJSON, err := marshalWorkflowCardJSON(posterCard)
	if err != nil {
		return fmt.Errorf("marshal poster workflow card: %w", err)
	}
	workerCardJSON, err := marshalWorkflowCardJSON(workerCard)
	if err != nil {
		return fmt.Errorf("marshal worker workflow card: %w", err)
	}
	milestoneCardJSON, err := marshalWorkflowCardJSON(intent.Milestone)
	if err != nil {
		return fmt.Errorf("marshal milestone workflow card: %w", err)
	}
	eventPayload, err := json.Marshal(workflowEventSnapshot{
		WorkflowInstanceID: workflow.ID.String(),
		JobID:              job.ID.String(),
		BidID:              bid.ID.String(),
		ConversationID:     workflow.ConversationID.String(),
		EventType:          strings.TrimSpace(intent.EventType),
		WorkflowVersion:    workflow.Version,
		WorkflowState:      workflow.State,
		ActorID:            intent.ActorID.String(),
		PosterID:           workflow.PosterID.String(),
		WorkerID:           workflow.WorkerID.String(),
		JobTitle:           job.Title,
		Price:              bid.Amount,
		Currency:           bid.Currency,
		ContentID:          job.ContentID.String(),
		PosterCardJSON:     posterCardJSON,
		WorkerCardJSON:     workerCardJSON,
		MilestoneCardJSON:  milestoneCardJSON,
		JobEvent:           intent.JobEvent,
	})
	if err != nil {
		return fmt.Errorf("marshal workflow event payload: %w", err)
	}

	event, err := s.workflowEventRepo.CreateTx(ctx, tx, &models.JobWorkflowEvent{
		WorkflowInstanceID: uuid.NullUUID{UUID: workflow.ID, Valid: true},
		JobID:              job.ID,
		BidID:              uuid.NullUUID{UUID: bid.ID, Valid: true},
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

	if err := s.enqueueWorkflowCardTx(ctx, tx, event, workflow.PosterID, intent.ActorID, posterCard); err != nil {
		return err
	}
	if err := s.enqueueWorkflowCardTx(ctx, tx, event, workflow.WorkerID, intent.ActorID, workerCard); err != nil {
		return err
	}
	if intent.Milestone != nil {
		if err := s.enqueueWorkflowMilestoneTx(ctx, tx, event, intent.ActorID, intent.Milestone); err != nil {
			return err
		}
	}
	if intent.JobEvent != nil {
		jobEvent := *intent.JobEvent
		jobEvent.EventID = event.ID.String()
		encoded, err := json.Marshal(natsJobEventOutboxPayload{Event: jobEvent})
		if err != nil {
			return fmt.Errorf("marshal nats outbox payload: %w", err)
		}
		_, err = s.outboxRepo.EnqueueTx(ctx, tx, &models.JobOutboxEvent{
			WorkflowEventID: event.ID,
			Destination:     models.WorkflowOutboxDestinationNATS,
			Operation:       models.WorkflowOutboxOperationJobEventPublish,
			IdempotencyKey:  fmt.Sprintf("workflow:%s:event:%s:nats", workflow.ID, event.ID),
			Payload:         models.JSONB(encoded),
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func marshalWorkflowCardJSON(card *jobv1.WorkflowCard) (json.RawMessage, error) {
	if card == nil {
		return nil, nil
	}
	cardJSON, err := protojson.Marshal(card)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(cardJSON), nil
}

func decodeWorkflowEventSnapshot(event *models.JobWorkflowEvent) (*workflowEventSnapshot, error) {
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

func (s *JobService) enqueueWorkflowCardTx(ctx context.Context, tx *sqlx.Tx, event *models.JobWorkflowEvent, viewerID, actorID uuid.UUID, card *jobv1.WorkflowCard) error {
	if event == nil || card == nil {
		return nil
	}
	cardJSON, err := protojson.Marshal(card)
	if err != nil {
		return fmt.Errorf("marshal workflow card: %w", err)
	}
	encoded, err := json.Marshal(chatSmartCardOutboxPayload{
		EventID:            event.ID.String(),
		ConversationID:     nullUUIDString(event.ConversationID),
		ActorID:            actorID.String(),
		RecipientID:        viewerID.String(),
		JobID:              event.JobID.String(),
		WorkflowInstanceID: nullUUIDString(event.WorkflowInstanceID),
		SmartProjectionKey: strings.TrimSpace(card.GetProjectionKey()),
		SmartVersion:       card.GetVersion(),
		VisibleToUserID:    viewerID.String(),
		SmartCardJSON:      cardJSON,
	})
	if err != nil {
		return fmt.Errorf("marshal smart card outbox payload: %w", err)
	}
	_, err = s.outboxRepo.EnqueueTx(ctx, tx, &models.JobOutboxEvent{
		WorkflowEventID: event.ID,
		Destination:     models.WorkflowOutboxDestinationChat,
		Operation:       models.WorkflowOutboxOperationSmartCardUpsert,
		IdempotencyKey:  fmt.Sprintf("workflow:%s:event:%s:viewer:%s:card", nullUUIDString(event.WorkflowInstanceID), event.ID, viewerID),
		Payload:         models.JSONB(encoded),
	})
	return err
}

func (s *JobService) enqueueWorkflowMilestoneTx(ctx context.Context, tx *sqlx.Tx, event *models.JobWorkflowEvent, actorID uuid.UUID, card *jobv1.WorkflowCard) error {
	if event == nil || card == nil {
		return nil
	}
	cardJSON, err := protojson.Marshal(card)
	if err != nil {
		return fmt.Errorf("marshal workflow milestone card: %w", err)
	}
	encoded, err := json.Marshal(chatSmartCardOutboxPayload{
		EventID:            event.ID.String(),
		ConversationID:     nullUUIDString(event.ConversationID),
		ActorID:            actorID.String(),
		JobID:              event.JobID.String(),
		WorkflowInstanceID: nullUUIDString(event.WorkflowInstanceID),
		SmartProjectionKey: strings.TrimSpace(card.GetProjectionKey()),
		SmartVersion:       card.GetVersion(),
		SmartCardJSON:      cardJSON,
	})
	if err != nil {
		return fmt.Errorf("marshal workflow milestone outbox payload: %w", err)
	}
	_, err = s.outboxRepo.EnqueueTx(ctx, tx, &models.JobOutboxEvent{
		WorkflowEventID: event.ID,
		Destination:     models.WorkflowOutboxDestinationChat,
		Operation:       models.WorkflowOutboxOperationMilestoneUpsert,
		IdempotencyKey:  fmt.Sprintf("workflow:%s:event:%s:milestone", nullUUIDString(event.WorkflowInstanceID), event.ID),
		Payload:         models.JSONB(encoded),
	})
	return err
}

func (s *JobService) rebuildWorkflowOutboxFromEventTx(ctx context.Context, tx *sqlx.Tx, event *models.JobWorkflowEvent) error {
	if tx == nil || event == nil || s.outboxRepo == nil {
		return nil
	}
	if !event.WorkflowInstanceID.Valid {
		return s.rebuildJobLifecycleOutboxFromEventTx(ctx, tx, event)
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
	if posterID := strings.TrimSpace(snapshot.PosterID); posterID != "" && len(snapshot.PosterCardJSON) > 0 {
		viewerID, parseErr := uuid.Parse(posterID)
		if parseErr != nil {
			return fmt.Errorf("parse poster_id: %w", parseErr)
		}
		card := &jobv1.WorkflowCard{}
		if err := protojson.Unmarshal(snapshot.PosterCardJSON, card); err != nil {
			return fmt.Errorf("decode poster card: %w", err)
		}
		if err := s.enqueueWorkflowCardTx(ctx, tx, event, viewerID, actorID, card); err != nil {
			return err
		}
	}
	if workerIDText := strings.TrimSpace(snapshot.WorkerID); workerIDText != "" && len(snapshot.WorkerCardJSON) > 0 {
		viewerID, parseErr := uuid.Parse(workerIDText)
		if parseErr != nil {
			return fmt.Errorf("parse worker_id: %w", parseErr)
		}
		card := &jobv1.WorkflowCard{}
		if err := protojson.Unmarshal(snapshot.WorkerCardJSON, card); err != nil {
			return fmt.Errorf("decode worker card: %w", err)
		}
		if err := s.enqueueWorkflowCardTx(ctx, tx, event, viewerID, actorID, card); err != nil {
			return err
		}
	}
	if len(snapshot.MilestoneCardJSON) > 0 {
		card := &jobv1.WorkflowCard{}
		if err := protojson.Unmarshal(snapshot.MilestoneCardJSON, card); err != nil {
			return fmt.Errorf("decode milestone card: %w", err)
		}
		if err := s.enqueueWorkflowMilestoneTx(ctx, tx, event, actorID, card); err != nil {
			return err
		}
	}
	if snapshot.JobEvent != nil {
		jobEvent := *snapshot.JobEvent
		jobEvent.EventID = event.ID.String()
		encoded, err := json.Marshal(natsJobEventOutboxPayload{Event: jobEvent})
		if err != nil {
			return fmt.Errorf("marshal rebuilt nats outbox payload: %w", err)
		}
		_, err = s.outboxRepo.EnqueueTx(ctx, tx, &models.JobOutboxEvent{
			WorkflowEventID: event.ID,
			Destination:     models.WorkflowOutboxDestinationNATS,
			Operation:       models.WorkflowOutboxOperationJobEventPublish,
			IdempotencyKey:  fmt.Sprintf("workflow:%s:event:%s:nats", nullUUIDString(event.WorkflowInstanceID), event.ID),
			Payload:         models.JSONB(encoded),
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *JobService) rebuildJobLifecycleOutboxFromEventTx(ctx context.Context, tx *sqlx.Tx, event *models.JobWorkflowEvent) error {
	if tx == nil || event == nil || s.outboxRepo == nil {
		return nil
	}
	snapshot, err := decodeWorkflowEventSnapshot(event)
	if err != nil {
		return err
	}
	jobID := strings.TrimSpace(snapshot.JobID)
	if jobID == "" {
		jobID = event.JobID.String()
	}
	if jobID == "" {
		return fmt.Errorf("job lifecycle event %s missing job_id", event.ID)
	}
	if snapshot.JobEvent != nil {
		jobEvent := *snapshot.JobEvent
		jobEvent.EventID = event.ID.String()
		encoded, err := json.Marshal(natsJobEventOutboxPayload{Event: jobEvent})
		if err != nil {
			return fmt.Errorf("marshal lifecycle nats rebuild payload: %w", err)
		}
		if _, err := s.outboxRepo.EnqueueTx(ctx, tx, &models.JobOutboxEvent{
			WorkflowEventID: event.ID,
			Destination:     models.WorkflowOutboxDestinationNATS,
			Operation:       models.WorkflowOutboxOperationJobEventPublish,
			IdempotencyKey:  fmt.Sprintf("job:%s:event:%s:nats", jobID, event.ID),
			Payload:         models.JSONB(encoded),
		}); err != nil {
			return err
		}
	}
	contentPayload, err := json.Marshal(jobLifecycleOutboxPayload{
		EventType: firstNonEmpty(strings.TrimSpace(snapshot.EventType), event.EventType),
		JobID:     jobID,
	})
	if err != nil {
		return fmt.Errorf("marshal lifecycle content rebuild payload: %w", err)
	}
	_, err = s.outboxRepo.EnqueueTx(ctx, tx, &models.JobOutboxEvent{
		WorkflowEventID: event.ID,
		Destination:     models.WorkflowOutboxDestinationContent,
		Operation:       models.WorkflowOutboxOperationJobContentSync,
		IdempotencyKey:  fmt.Sprintf("job:%s:event:%s:content", jobID, event.ID),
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
