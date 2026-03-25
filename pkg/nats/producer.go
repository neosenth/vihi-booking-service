package nats

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
)

// Event types for vihi.job.events.v1 (consumed by notification-service)
const (
	EventCreated       = "job.created"
	EventUpdated       = "job.updated"
	EventBidPlaced     = "job.bid.placed"
	EventBidAccepted   = "job.bid.accepted"
	EventBidRejected   = "job.bid.rejected"
	EventHired         = "job.hired"
	EventCompleted     = "job.completed"
	EventCancelled     = "job.cancelled"
	EventQuotaRefunded = "job.quota_refunded"
	EventBidWithdrawn  = "job.bid.withdrawn"
)

// JobEventPayload is the JSON payload for job events (must match notification-service consumer)
type JobEventPayload struct {
	Event             string   `json:"event"`
	EventID           string   `json:"event_id,omitempty"`
	AggregateKey      string   `json:"aggregate_key,omitempty"`
	JobID             string   `json:"job_id,omitempty"`
	BidID             string   `json:"bid_id,omitempty"`
	ConversationID    string   `json:"conversation_id,omitempty"`
	ActorID           string   `json:"-"`
	ActorUsername     string   `json:"actor_username,omitempty"`
	ActorAvatarURL    string   `json:"actor_avatar_url,omitempty"`
	ThumbnailURL      string   `json:"thumbnail_url,omitempty"`
	PosterID          string   `json:"poster_id,omitempty"`
	BidderID          string   `json:"bidder_id,omitempty"`
	HiredUserID       string   `json:"hired_user_id,omitempty"`
	WorkerID          string   `json:"worker_id,omitempty"`
	JobTitle          string   `json:"job_title,omitempty"`
	Amount            int64    `json:"amount,omitempty"`
	QuotaRefunded     bool     `json:"quota_refunded,omitempty"`
	RejectedBidderIDs []string `json:"rejected_bidder_ids,omitempty"`
	CancelledBy       string   `json:"cancelled_by,omitempty"`
}

// Producer publishes job events to NATS for notification (and future feed) consumers
type Producer struct {
	nc      *nats.Conn
	js      nats.JetStreamContext
	subject string
}

// NewProducer creates a NATS producer for job events
func NewProducer(servers []string, authToken, subject string) (*Producer, error) {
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
	nc, err := nats.Connect(natsServers, nats.Token(authToken), nats.Name("vihi-job-service-producer"))
	if err != nil {
		return nil, fmt.Errorf("connect NATS: %w", err)
	}
	js, err := nc.JetStream()
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("create JetStream context: %w", err)
	}
	return &Producer{
		nc:      nc,
		js:      js,
		subject: subject,
	}, nil
}

// Publish sends a job event to NATS. Failures are logged but not returned (best-effort).
func (p *Producer) Publish(ctx context.Context, payload JobEventPayload) {
	if p == nil || p.js == nil {
		return
	}
	payload = decorateJobEventPayload(payload)
	value, err := json.Marshal(payload)
	if err != nil {
		log.Printf("[job-nats] marshal event %s: %v", payload.Event, err)
		return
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
		log.Printf("[job-nats] publish %s event_id=%s aggregate_key=%s: %v", payload.Event, payload.EventID, payload.AggregateKey, err)
	}
}

// Close closes the NATS connection
func (p *Producer) Close() error {
	if p == nil || p.nc == nil {
		return nil
	}
	p.nc.Close()
	return nil
}

func decorateJobEventPayload(payload JobEventPayload) JobEventPayload {
	payload.JobID = strings.TrimSpace(payload.JobID)
	payload.BidID = strings.TrimSpace(payload.BidID)
	payload.ConversationID = strings.TrimSpace(payload.ConversationID)
	payload.AggregateKey = strings.TrimSpace(payload.AggregateKey)
	payload.EventID = strings.TrimSpace(payload.EventID)

	if payload.AggregateKey == "" {
		payload.AggregateKey = jobAggregateKey(payload.JobID, payload.ConversationID)
	}
	if payload.EventID == "" {
		payload.EventID = jobEventID(payload.Event, payload.JobID, payload.BidID, payload.ConversationID)
	}
	return payload
}

func jobAggregateKey(jobID, conversationID string) string {
	if conversationID != "" {
		return "conversation:" + conversationID
	}
	if jobID != "" {
		return "job:" + jobID
	}
	return "job:unknown"
}

func jobEventID(event, jobID, bidID, conversationID string) string {
	event = strings.TrimSpace(event)
	if bidID != "" {
		if conversationID != "" {
			return fmt.Sprintf("conversation:%s:bid:%s:%s", conversationID, bidID, event)
		}
		if jobID != "" {
			return fmt.Sprintf("job:%s:bid:%s:%s", jobID, bidID, event)
		}
		return fmt.Sprintf("bid:%s:%s", bidID, event)
	}
	if conversationID != "" {
		return fmt.Sprintf("conversation:%s:%s", conversationID, event)
	}
	if jobID != "" {
		return fmt.Sprintf("job:%s:%s", jobID, event)
	}
	return uuid.NewString() + ":" + event
}
