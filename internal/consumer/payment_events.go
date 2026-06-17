package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/service"
	"github.com/nats-io/nats.go"
)

const (
	defaultPaymentEventsStream  = "PAYMENT_EVENTS"
	defaultPaymentEventsDurable = "vihi-gig-service-payment-events"
)

// EscrowEventApplier is the subset of GigService the consumer needs. Narrowing
// it makes the consumer unit-testable with a fake.
type EscrowEventApplier interface {
	ApplyEscrowEvent(ctx context.Context, evt service.EscrowEvent) (bool, error)
}

// PaymentEventsConsumer is a JetStream durable pull-subscriber (modeled on the
// account-deletion worker) that applies payment-service InternalEvents to the
// gig workflow: EscrowHeld advances awaiting_advance_payment -> awaiting_pro_start,
// the rest finalize the escrow mirror. Exactly-once application is guaranteed by
// ApplyEscrowEvent's EventID dedupe + version CAS; this layer only delivers.
type PaymentEventsConsumer struct {
	applier EscrowEventApplier
	servers []string
	token   string
	subject string
	stream  string
	durable string
	nc      *nats.Conn
	sub     *nats.Subscription
}

func NewPaymentEventsConsumer(applier EscrowEventApplier, servers []string, token, subject, stream string) *PaymentEventsConsumer {
	if strings.TrimSpace(stream) == "" {
		stream = defaultPaymentEventsStream
	}
	return &PaymentEventsConsumer{
		applier: applier,
		servers: servers,
		token:   token,
		subject: subject,
		stream:  stream,
		durable: defaultPaymentEventsDurable,
	}
}

func (c *PaymentEventsConsumer) Start(ctx context.Context) error {
	if c == nil || c.applier == nil || len(c.servers) == 0 ||
		strings.TrimSpace(c.token) == "" || strings.TrimSpace(c.subject) == "" {
		return nil
	}
	nc, err := nats.Connect(strings.Join(c.servers, ","), nats.Token(c.token), nats.Name(c.durable))
	if err != nil {
		return fmt.Errorf("connect nats: %w", err)
	}
	js, err := nc.JetStream()
	if err != nil {
		nc.Close()
		return fmt.Errorf("jetstream: %w", err)
	}
	sub, err := js.PullSubscribe(c.subject, c.durable, nats.BindStream(c.stream), nats.ManualAck())
	if err != nil {
		nc.Close()
		return fmt.Errorf("subscribe: %w", err)
	}
	c.nc = nc
	c.sub = sub
	go c.run(ctx)
	go func() {
		<-ctx.Done()
		c.Stop()
	}()
	return nil
}

func (c *PaymentEventsConsumer) Stop() {
	if c.sub != nil {
		_ = c.sub.Drain()
	}
	if c.nc != nil {
		c.nc.Close()
	}
}

func (c *PaymentEventsConsumer) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		fetchCtx, cancel := context.WithTimeout(ctx, time.Second)
		msgs, err := c.sub.Fetch(1, nats.Context(fetchCtx))
		cancel()
		if err != nil {
			if errors.Is(err, nats.ErrTimeout) || errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "timeout") {
				continue
			}
			log.Printf("payment events fetch failed: %v", err)
			time.Sleep(time.Second)
			continue
		}
		for _, msg := range msgs {
			if err := c.handleMessage(ctx, msg); err != nil {
				// Nak so the event is redelivered; ApplyEscrowEvent is idempotent
				// (EventID dedupe + version CAS), so redelivery is safe.
				log.Printf("payment event apply failed: %v", err)
				_ = msg.Nak()
				continue
			}
			_ = msg.Ack()
		}
	}
}

// internalPaymentEvent is the JSON shape published by payment-service on
// vihi.payment.events (§2.5). Only the fields the gig side reacts to are decoded.
type internalPaymentEvent struct {
	Type               string `json:"type"`
	EventID            string `json:"event_id"`
	PaymentIntentID    string `json:"payment_intent_id"`
	WorkflowInstanceID string `json:"workflow_instance_id"`
	ProviderRef        string `json:"provider_ref"`
	NewStatus          string `json:"new_status"`
	FailureReason      string `json:"failure_reason"`
}

func (c *PaymentEventsConsumer) handleMessage(ctx context.Context, msg *nats.Msg) error {
	evt, err := decodePaymentEvent(msg.Data)
	if err != nil {
		// A malformed payload will never succeed; log + Ack-via-nil to avoid a
		// poison-message loop (the dedupe layer is not even reached).
		log.Printf("payment event decode failed (dropping): %v", err)
		return nil
	}
	if strings.TrimSpace(evt.EventID) == "" || strings.TrimSpace(evt.WorkflowInstanceID) == "" {
		log.Printf("payment event missing event_id/workflow_instance_id (dropping)")
		return nil
	}
	_, err = c.applier.ApplyEscrowEvent(ctx, evt)
	return err
}

// decodePaymentEvent tolerates both a bare InternalEvent JSON and a CloudEvents
// envelope wrapping it under "data", matching how other ViHi NATS publishers
// frame events.
func decodePaymentEvent(raw []byte) (service.EscrowEvent, error) {
	var direct internalPaymentEvent
	if err := json.Unmarshal(raw, &direct); err != nil {
		return service.EscrowEvent{}, fmt.Errorf("unmarshal payment event: %w", err)
	}
	if direct.Type == "" && direct.EventID == "" {
		// Maybe a CloudEvents envelope.
		var envelope struct {
			Data json.RawMessage `json:"data"`
		}
		if err := json.Unmarshal(raw, &envelope); err == nil && len(envelope.Data) > 0 {
			if err := json.Unmarshal(envelope.Data, &direct); err != nil {
				return service.EscrowEvent{}, fmt.Errorf("unmarshal payment event data: %w", err)
			}
		}
	}
	return service.EscrowEvent{
		Type:               strings.TrimSpace(direct.Type),
		EventID:            strings.TrimSpace(direct.EventID),
		WorkflowInstanceID: strings.TrimSpace(direct.WorkflowInstanceID),
		PaymentIntentID:    strings.TrimSpace(direct.PaymentIntentID),
		ProviderRef:        strings.TrimSpace(direct.ProviderRef),
		NewStatus:          strings.TrimSpace(direct.NewStatus),
		FailureReason:      strings.TrimSpace(direct.FailureReason),
	}, nil
}
