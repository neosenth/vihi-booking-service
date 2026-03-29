package service

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"math/rand"
	"strings"
	"time"

	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
)

const (
	defaultOutboxBatchSize   = 50
	defaultOutboxPollEvery   = 250 * time.Millisecond
	defaultOutboxLease       = 30 * time.Second
	defaultOutboxRetryBase   = 2 * time.Second
	defaultOutboxRetryMax    = 5 * time.Minute
	defaultOutboxMaxAttempts = 25
	defaultOutboxStatsEvery  = 1 * time.Minute
)

var workflowOutboxJitter = rand.New(rand.NewSource(time.Now().UnixNano()))

func (s *GigService) StartWorkflowOutboxDispatcher(ctx context.Context) {
	if s == nil || s.outboxRepo == nil {
		return
	}
	workerID := fmt.Sprintf("%s:%d", strings.TrimSpace(s.cfg.Service.Name), time.Now().UnixNano())
	ticker := time.NewTicker(defaultOutboxPollEvery)
	statsTicker := time.NewTicker(defaultOutboxStatsEvery)
	defer ticker.Stop()
	defer statsTicker.Stop()

	log.Printf("[workflow-outbox] dispatcher started worker=%s", workerID)
	for {
		select {
		case <-ctx.Done():
			log.Printf("[workflow-outbox] dispatcher stopped worker=%s", workerID)
			return
		case <-ticker.C:
			s.runWorkflowOutboxPass(ctx, workerID)
		case <-statsTicker.C:
			s.logWorkflowOutboxStats(ctx)
		}
	}
}

func (s *GigService) runWorkflowOutboxPass(ctx context.Context, workerID string) {
	events, err := s.outboxRepo.LeasePending(ctx, workerID, defaultOutboxBatchSize, defaultOutboxLease)
	if err != nil {
		log.Printf("[workflow-outbox] lease failed worker=%s: %v", workerID, err)
		return
	}
	if len(events) == 0 {
		return
	}

	for _, event := range events {
		if event == nil {
			continue
		}
		err := s.dispatchOutboxEvent(ctx, event)
		if err == nil {
			if markErr := s.outboxRepo.MarkDispatched(ctx, event.ID); markErr != nil {
				log.Printf("[workflow-outbox] mark dispatched failed id=%s dest=%s op=%s: %v", event.ID, event.Destination, event.Operation, markErr)
			}
			continue
		}

		attempts := event.AttemptCount
		deadLetter := attempts >= defaultOutboxMaxAttempts
		nextRun := time.Now().UTC()
		if !deadLetter {
			nextRun = nextRun.Add(nextOutboxRetryDelay(attempts))
		}
		if retryErr := s.outboxRepo.MarkRetry(ctx, event.ID, nextRun, err.Error(), deadLetter); retryErr != nil {
			log.Printf("[workflow-outbox] mark retry failed id=%s dest=%s op=%s err=%v retryErr=%v", event.ID, event.Destination, event.Operation, err, retryErr)
			continue
		}
		log.Printf("[workflow-outbox] dispatch failed id=%s dest=%s op=%s attempts=%d dead_letter=%t err=%v", event.ID, event.Destination, event.Operation, attempts, deadLetter, err)
	}
}

func nextOutboxRetryDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	backoff := float64(defaultOutboxRetryBase) * math.Pow(2, float64(attempt-1))
	if backoff > float64(defaultOutboxRetryMax) {
		backoff = float64(defaultOutboxRetryMax)
	}
	jitter := time.Duration(workflowOutboxJitter.Int63n(int64(defaultOutboxRetryBase)))
	return time.Duration(backoff) + jitter
}

func (s *GigService) dispatchOutboxEvent(ctx context.Context, event *models.GigOutboxEvent) error {
	switch event.Destination {
	case models.WorkflowOutboxDestinationContent:
		return s.dispatchContentOutboxEvent(ctx, event)
	case models.WorkflowOutboxDestinationChat:
		return s.dispatchChatOutboxEvent(ctx, event)
	case models.WorkflowOutboxDestinationNATS:
		return s.dispatchNATSOutboxEvent(ctx, event)
	default:
		return fmt.Errorf("unsupported outbox destination %q", event.Destination)
	}
}

func (s *GigService) dispatchContentOutboxEvent(ctx context.Context, event *models.GigOutboxEvent) error {
	if s.contentClient == nil {
		return nil
	}
	var payload gigLifecycleOutboxPayload
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return fmt.Errorf("decode content outbox payload: %w", err)
	}
	gigID, err := uuid.Parse(strings.TrimSpace(payload.GigID))
	if err != nil {
		return fmt.Errorf("parse content outbox gig_id: %w", err)
	}
	if err := s.syncGigContentProjectionByGigID(ctx, gigID); err != nil {
		return fmt.Errorf("dispatch content outbox (%s): %w", event.Operation, err)
	}
	return nil
}

func (s *GigService) dispatchChatOutboxEvent(ctx context.Context, event *models.GigOutboxEvent) error {
	if s.chatClient == nil {
		return fmt.Errorf("chat client unavailable")
	}
	var payload chatWorkflowEventOutboxPayload
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return fmt.Errorf("decode chat outbox payload: %w", err)
	}
	req := &chatv1.ApplyWorkflowEventRequest{
		EventId: strings.TrimSpace(payload.EventID),
	}
	if len(payload.PosterViewJSON) > 0 {
		req.PosterView = &chatv1.ConversationWorkflowView{}
		if err := protojson.Unmarshal(payload.PosterViewJSON, req.PosterView); err != nil {
			return fmt.Errorf("decode poster workflow view: %w", err)
		}
	}
	if len(payload.WorkerViewJSON) > 0 {
		req.WorkerView = &chatv1.ConversationWorkflowView{}
		if err := protojson.Unmarshal(payload.WorkerViewJSON, req.WorkerView); err != nil {
			return fmt.Errorf("decode worker workflow view: %w", err)
		}
	}
	if len(payload.MilestoneJSON) > 0 {
		card := &gigv1.WorkflowCard{}
		if err := protojson.Unmarshal(payload.MilestoneJSON, card); err != nil {
			return fmt.Errorf("decode workflow milestone: %w", err)
		}
		req.Milestone = &chatv1.WorkflowTimelineMessageEnvelope{
			WorkflowCardSnapshot: card,
			WorkflowEventType:    strings.TrimSpace(payload.MilestoneEventType),
		}
	}
	_, err := s.chatClient.ApplyWorkflowEvent(ctx, payload.ActorID, req)
	if err != nil {
		return fmt.Errorf("dispatch chat outbox (%s): %w", event.Operation, err)
	}
	return nil
}

func (s *GigService) dispatchNATSOutboxEvent(ctx context.Context, event *models.GigOutboxEvent) error {
	if s.gigProducer == nil {
		return nil
	}
	var payload natsGigEventOutboxPayload
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return fmt.Errorf("decode nats outbox payload: %w", err)
	}
	publishCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := s.gigProducer.Publish(publishCtx, payload.Event); err != nil {
		return fmt.Errorf("dispatch nats outbox: %w", err)
	}
	return nil
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			return value
		}
	}
	return ""
}

func (s *GigService) logWorkflowOutboxStats(ctx context.Context) {
	if s == nil || s.outboxRepo == nil {
		return
	}
	pending, dead, oldest, err := s.outboxRepo.Stats(ctx)
	if err != nil {
		log.Printf("[workflow-outbox] stats failed: %v", err)
		return
	}
	oldestText := ""
	if oldest.Valid {
		oldestText = oldest.Time.UTC().Format(time.RFC3339)
	}
	log.Printf("[workflow-outbox] stats pending=%d dead_letter=%d oldest_pending=%s", pending, dead, oldestText)
}
