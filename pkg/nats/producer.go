package nats

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
)

// Event types for vihi.gig.events.v1 (consumed by notification-service)
const (
	EventCreated        = "gig.created"
	EventUpdated        = "gig.updated"
	EventQuotePlaced    = "gig.quote.placed"
	EventQuoteAccepted  = "gig.quote.accepted"
	EventQuoteRejected  = "gig.quote.rejected"
	EventHired          = "gig.hired"
	EventCompleted      = "gig.completed"
	EventCancelled      = "gig.cancelled"
	EventQuotaRefunded  = "gig.quota_refunded"
	EventQuoteWithdrawn = "gig.quote.withdrawn"
)

// GigEventPayload is the JSON payload for gig events (must match notification-service consumer)
type GigEventPayload struct {
	Event              string   `json:"event"`
	EventID            string   `json:"event_id,omitempty"`
	AggregateKey       string   `json:"aggregate_key,omitempty"`
	WorkflowInstanceID string   `json:"workflow_instance_id,omitempty"`
	GigID              string   `json:"gig_id,omitempty"`
	QuoteID            string   `json:"quote_id,omitempty"`
	ConversationID     string   `json:"conversation_id,omitempty"`
	ActorID            string   `json:"-"`
	ActorUsername      string   `json:"actor_username,omitempty"`
	ActorAvatarURL     string   `json:"actor_avatar_url,omitempty"`
	ThumbnailURL       string   `json:"thumbnail_url,omitempty"`
	ClientID           string   `json:"client_id,omitempty"`
	QuoterID           string   `json:"quoter_id,omitempty"`
	HiredUserID        string   `json:"hired_user_id,omitempty"`
	ProID              string   `json:"pro_id,omitempty"`
	GigTitle           string   `json:"gig_title,omitempty"`
	Amount             int64    `json:"amount,omitempty"`
	Currency           string   `json:"currency,omitempty"`
	QuotaRefunded      bool     `json:"quota_refunded,omitempty"`
	RejectedQuoterIDs  []string `json:"rejected_quoter_ids,omitempty"`
	CancelledBy        string   `json:"cancelled_by,omitempty"`
}

// Producer publishes gig events to NATS for notification (and future feed) consumers
type Producer struct {
	nc                  *nats.Conn
	js                  nats.JetStreamContext
	subject             string
	localizationSubject string
}

// NewProducer creates a NATS producer for gig events
func NewProducer(servers []string, authToken, subject, localizationSubject string) (*Producer, error) {
	if len(servers) == 0 || subject == "" {
		return nil, fmt.Errorf("NATS server URL and subject required")
	}
	natsServers := strings.Join(servers, ",")
	if natsServers == "" {
		return nil, fmt.Errorf("NATS server URL is empty")
	}
	if strings.TrimSpace(authToken) == "" {
		return nil, fmt.Errorf("NATS auth token is empty")
	}
	nc, err := nats.Connect(natsServers, nats.Token(authToken), nats.Name("vihi-gig-service-producer"))
	if err != nil {
		return nil, fmt.Errorf("connect NATS: %w", err)
	}
	js, err := nc.JetStream()
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("create JetStream context: %w", err)
	}
	return &Producer{
		nc:                  nc,
		js:                  js,
		subject:             subject,
		localizationSubject: localizationSubject,
	}, nil
}

// Publish sends a gig event to NATS.
func (p *Producer) Publish(ctx context.Context, payload GigEventPayload) error {
	if p == nil || p.js == nil {
		return nil
	}
	payload = decorateGigEventPayload(payload)
	value, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal event %s: %w", payload.Event, err)
	}
	natsMsg := &nats.Msg{
		Subject: p.subject,
		Data:    value,
		Header: nats.Header{
			"X-Message-Key": []string{payload.AggregateKey},
			"Nats-Msg-Id":   []string{payload.EventID},
		},
	}
	if _, err := p.js.PublishMsg(natsMsg, nats.Context(ctx)); err != nil {
		return fmt.Errorf("publish %s event_id=%s aggregate_key=%s: %w", payload.Event, payload.EventID, payload.AggregateKey, err)
	}
	return nil
}

type LocalizationTextUpsertPayload struct {
	ResourceType string `json:"resource_type"`
	ResourceID   string `json:"resource_id"`
	FieldName    string `json:"field_name"`
	OwnerService string `json:"owner_service"`
	SourceLocale string `json:"source_locale"`
	SourceText   string `json:"source_text"`
}

type CloudEventEnvelope struct {
	SpecVersion string          `json:"specversion"`
	Type        string          `json:"type"`
	Source      string          `json:"source"`
	ID          string          `json:"id"`
	Time        time.Time       `json:"time"`
	Data        json.RawMessage `json:"data"`
}

func (p *Producer) PublishLocalizationTextUpsert(ctx context.Context, payload LocalizationTextUpsertPayload) error {
	if p == nil || p.js == nil || strings.TrimSpace(p.localizationSubject) == "" || strings.TrimSpace(payload.SourceText) == "" {
		return nil
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal localization payload: %w", err)
	}
	ce := CloudEventEnvelope{
		SpecVersion: "1.0",
		Type:        "vihi.localization.text.upserted.v1",
		Source:      "/services/gig-service",
		ID:          uuid.NewString(),
		Time:        time.Now(),
		Data:        body,
	}
	value, err := json.Marshal(ce)
	if err != nil {
		return fmt.Errorf("marshal localization cloudevent: %w", err)
	}
	msg := &nats.Msg{
		Subject: p.localizationSubject,
		Data:    value,
		Header: nats.Header{
			"X-Message-Key": []string{payload.ResourceType + ":" + payload.ResourceID + ":" + payload.FieldName},
			"Nats-Msg-Id":   []string{ce.ID},
		},
	}
	if _, err := p.js.PublishMsg(msg, nats.Context(ctx)); err != nil {
		return fmt.Errorf("publish localization text upsert: %w", err)
	}
	return nil
}

// Close closes the NATS connection
func (p *Producer) Close() error {
	if p == nil || p.nc == nil {
		return nil
	}
	p.nc.Close()
	return nil
}

func decorateGigEventPayload(payload GigEventPayload) GigEventPayload {
	payload.WorkflowInstanceID = strings.TrimSpace(payload.WorkflowInstanceID)
	payload.GigID = strings.TrimSpace(payload.GigID)
	payload.QuoteID = strings.TrimSpace(payload.QuoteID)
	payload.ConversationID = strings.TrimSpace(payload.ConversationID)
	payload.AggregateKey = strings.TrimSpace(payload.AggregateKey)
	payload.EventID = strings.TrimSpace(payload.EventID)

	if payload.AggregateKey == "" {
		payload.AggregateKey = gigAggregateKey(payload.GigID, payload.ConversationID)
	}
	if payload.EventID == "" {
		payload.EventID = gigEventID(payload.Event, payload.GigID, payload.QuoteID, payload.ConversationID)
	}
	return payload
}

func gigAggregateKey(gigID, conversationID string) string {
	if conversationID != "" {
		return "conversation:" + conversationID
	}
	if gigID != "" {
		return "gig:" + gigID
	}
	return "gig:unknown"
}

func gigEventID(event, gigID, quoteID, conversationID string) string {
	event = strings.TrimSpace(event)
	if quoteID != "" {
		if conversationID != "" {
			return fmt.Sprintf("conversation:%s:quote:%s:%s", conversationID, quoteID, event)
		}
		if gigID != "" {
			return fmt.Sprintf("gig:%s:quote:%s:%s", gigID, quoteID, event)
		}
		return fmt.Sprintf("quote:%s:%s", quoteID, event)
	}
	if conversationID != "" {
		return fmt.Sprintf("conversation:%s:%s", conversationID, event)
	}
	if gigID != "" {
		return fmt.Sprintf("gig:%s:%s", gigID, event)
	}
	return uuid.NewString() + ":" + event
}
