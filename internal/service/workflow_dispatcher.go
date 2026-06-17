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
	"git.xsenth.com/neosenth/vihi-gig-service/internal/client"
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
	paymentDispatchTimeout   = 5 * time.Second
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
	case models.WorkflowOutboxDestinationPayment:
		return s.dispatchPaymentOutboxEvent(ctx, event)
	default:
		return fmt.Errorf("unsupported outbox destination %q", event.Destination)
	}
}

// dispatchPaymentOutboxEvent is the gig->payment leg of the escrow saga: it
// decodes the payment instruction, calls InternalPaymentService idempotently
// (the outbox idempotency key is the money idempotency key), and persists the
// returned opaque refs + escrow_status onto the workflow. Authoritative money
// state still flows back via the NATS payment-events consumer; this only records
// the synchronous ack so the UI reflects "pending"/"refunded" promptly.
func (s *GigService) dispatchPaymentOutboxEvent(ctx context.Context, event *models.GigOutboxEvent) error {
	if s.paymentClient == nil {
		// No payment client configured: leave the row to retry rather than
		// silently dropping a money op.
		return fmt.Errorf("payment client unavailable")
	}
	var payload paymentOutboxPayload
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return fmt.Errorf("decode payment outbox payload: %w", err)
	}
	idemKey := firstNonEmpty(payload.IdempotencyKey, event.IdempotencyKey)
	callCtx, cancel := context.WithTimeout(ctx, paymentDispatchTimeout)
	defer cancel()

	switch payload.Operation {
	case models.WorkflowOutboxOperationPaymentCreateIntent:
		res, err := s.paymentClient.CreateAdvanceIntent(callCtx, client.CreateAdvanceIntentRequest{
			IdempotencyKey:     idemKey,
			BookingID:          payload.BookingID,
			GigID:              payload.GigID,
			WorkflowInstanceID: payload.WorkflowInstanceID,
			PayerID:            payload.PayerID,
			PayeeID:            payload.PayeeID,
			ServiceAmountMinor: payload.ServiceAmountMinor,
			PlatformFeeMinor:   payload.PlatformFeeMinor,
			Currency:           payload.Currency,
		})
		if err != nil {
			return fmt.Errorf("dispatch payment create-intent: %w", err)
		}
		return s.persistPaymentDispatchResult(ctx, payload.WorkflowInstanceID, res.PaymentID, firstNonEmpty(res.Status, models.EscrowStatusPending))
	case models.WorkflowOutboxOperationPaymentConfirm:
		res, err := s.paymentClient.ConfirmEscrow(callCtx, client.ConfirmEscrowRequest{
			IdempotencyKey:      idemKey,
			PaymentID:           payload.PaymentIntentID,
			CheckoutReturnToken: payload.CheckoutReturnToken,
		})
		if err != nil {
			return fmt.Errorf("dispatch payment confirm: %w", err)
		}
		return s.persistPaymentDispatchResult(ctx, payload.WorkflowInstanceID, res.PaymentID, firstNonEmpty(res.Status, models.EscrowStatusHeld))
	case models.WorkflowOutboxOperationPaymentRelease:
		res, err := s.paymentClient.ReleaseEscrow(callCtx, client.ReleaseEscrowRequest{
			IdempotencyKey:   idemKey,
			BookingID:        payload.BookingID,
			PlatformFeeMinor: payload.PlatformFeeMinor,
		})
		if err != nil {
			return fmt.Errorf("dispatch payment release: %w", err)
		}
		return s.persistPaymentDispatchResult(ctx, payload.WorkflowInstanceID, "", firstNonEmpty(res.Status, models.EscrowStatusReleased))
	case models.WorkflowOutboxOperationPaymentRefund:
		res, err := s.paymentClient.RefundPayment(callCtx, client.RefundPaymentRequest{
			IdempotencyKey: idemKey,
			BookingID:      payload.BookingID,
			AmountMinor:    payload.RefundAmountMinor,
			Reason:         payload.Reason,
		})
		if err != nil {
			return fmt.Errorf("dispatch payment refund: %w", err)
		}
		return s.persistPaymentDispatchResult(ctx, payload.WorkflowInstanceID, "", firstNonEmpty(res.Status, models.EscrowStatusRefunded))
	default:
		return fmt.Errorf("unsupported payment outbox operation %q", payload.Operation)
	}
}

// persistPaymentDispatchResult records the synchronous payment ack onto the
// workflow without bumping the version (a money ack must not invalidate client
// snapshots; the authoritative transition arrives via the NATS consumer). It
// updates advance_payment_id (when newly known) and escrow_status.
func (s *GigService) persistPaymentDispatchResult(ctx context.Context, workflowInstanceID, paymentID, escrowStatus string) error {
	id, err := uuid.Parse(strings.TrimSpace(workflowInstanceID))
	if err != nil || id == uuid.Nil {
		return nil
	}
	var intentID uuid.NullUUID
	if parsed, parseErr := uuid.Parse(strings.TrimSpace(paymentID)); parseErr == nil && parsed != uuid.Nil {
		intentID = uuid.NullUUID{UUID: parsed, Valid: true}
	}
	if err := s.workflowRepo.UpdatePaymentDispatchResult(ctx, id, intentID, strings.TrimSpace(escrowStatus)); err != nil {
		return fmt.Errorf("persist payment dispatch result: %w", err)
	}
	return nil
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
	if len(payload.ClientViewJSON) > 0 {
		req.ClientView = &chatv1.ConversationWorkflowView{}
		if err := protojson.Unmarshal(payload.ClientViewJSON, req.ClientView); err != nil {
			return fmt.Errorf("decode client workflow view: %w", err)
		}
	}
	if len(payload.ProViewJSON) > 0 {
		req.ProView = &chatv1.ConversationWorkflowView{}
		if err := protojson.Unmarshal(payload.ProViewJSON, req.ProView); err != nil {
			return fmt.Errorf("decode pro workflow view: %w", err)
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
