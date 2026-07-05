// Package nats publishes provider-agnostic payment InternalEvents to NATS
// JetStream. booking-service consumes the subject (vihi.payment.events) to drive
// workflow transitions. Mirrors vihi-booking-service/pkg/nats/producer.go.
package nats

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"git.xsenth.com/neosenth/vihi-booking-service/internal/payment"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
)

// Producer publishes payment InternalEvents to NATS.
type Producer struct {
	nc      *nats.Conn
	js      nats.JetStreamContext
	subject string
}

// NewProducer connects to NATS and prepares the JetStream publisher.
func NewProducer(servers []string, authToken, subject string) (*Producer, error) {
	if len(servers) == 0 || strings.TrimSpace(subject) == "" {
		return nil, fmt.Errorf("NATS server URL and subject required")
	}
	natsServers := strings.Join(servers, ",")
	if natsServers == "" {
		return nil, fmt.Errorf("NATS server URL is empty")
	}
	if strings.TrimSpace(authToken) == "" {
		return nil, fmt.Errorf("NATS auth token is empty")
	}
	nc, err := nats.Connect(natsServers, nats.Token(authToken), nats.Name("vihi-payment-service-producer"))
	if err != nil {
		return nil, fmt.Errorf("connect NATS: %w", err)
	}
	js, err := nc.JetStream()
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("create JetStream context: %w", err)
	}
	return &Producer{nc: nc, js: js, subject: subject}, nil
}

// Publish sends one payment InternalEvent. The EventID is the NATS dedup id
// (Nats-Msg-Id) so a redelivery does not double-apply downstream — this is the
// at-least-once / exactly-applied contract the consumer relies on
// (PIVOT_IMPLEMENTATION_PLAN.md §2.5). A nil Producer is a no-op (NATS optional
// in dev).
func (p *Producer) Publish(ctx context.Context, event payment.InternalEvent) error {
	if p == nil || p.js == nil {
		return nil
	}
	event = decorateEvent(event)
	value, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal payment event %s: %w", event.Type, err)
	}
	msg := &nats.Msg{
		Subject: p.subject,
		Data:    value,
		Header: nats.Header{
			"X-Message-Key": []string{aggregateKey(event)},
			"Nats-Msg-Id":   []string{event.EventID},
		},
	}
	if _, err := p.js.PublishMsg(msg, nats.Context(ctx)); err != nil {
		return fmt.Errorf("publish payment event type=%s event_id=%s: %w", event.Type, event.EventID, err)
	}
	return nil
}

// EmitFunc returns a payment.EmitFunc that publishes to NATS with a background
// context. Errors are logged by the caller's wrapper; emission is best-effort
// from inside a provider call (the authoritative state is already persisted).
func (p *Producer) EmitFunc() payment.EmitFunc {
	return func(e payment.InternalEvent) {
		_ = p.Publish(context.Background(), e)
	}
}

// Close closes the NATS connection.
func (p *Producer) Close() error {
	if p == nil || p.nc == nil {
		return nil
	}
	p.nc.Close()
	return nil
}

func decorateEvent(e payment.InternalEvent) payment.InternalEvent {
	e.EventID = strings.TrimSpace(e.EventID)
	if e.EventID == "" {
		e.EventID = eventID(e)
	}
	return e
}

func aggregateKey(e payment.InternalEvent) string {
	if e.BookingID != "" {
		return "booking:" + e.BookingID
	}
	if e.PaymentIntentID != "" {
		return "payment:" + e.PaymentIntentID
	}
	return "payment:unknown"
}

func eventID(e payment.InternalEvent) string {
	if e.PaymentIntentID != "" {
		return fmt.Sprintf("payment:%s:%s", e.PaymentIntentID, e.Type)
	}
	if e.BookingID != "" {
		return fmt.Sprintf("booking:%s:%s", e.BookingID, e.Type)
	}
	return uuid.NewString() + ":" + string(e.Type)
}
