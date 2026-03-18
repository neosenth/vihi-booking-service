package nats

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"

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
	JobID             string   `json:"job_id"`
	BidID             string   `json:"bid_id,omitempty"`
	ConversationID    string   `json:"conversation_id,omitempty"`
	ActorID           string   `json:"-"`
	ActorUsername     string   `json:"actor_username,omitempty"`
	ActorAvatarURL    string   `json:"actor_avatar_url,omitempty"`
	ThumbnailURL      string   `json:"thumbnail_url,omitempty"`
	PosterID          string   `json:"poster_id"`
	BidderID          string   `json:"bidder_id"`
	HiredUserID       string   `json:"hired_user_id"`
	WorkerID          string   `json:"worker_id"`
	JobTitle          string   `json:"job_title"`
	Amount            int64    `json:"amount"`
	QuotaRefunded     bool     `json:"quota_refunded"`
	RejectedBidderIDs []string `json:"rejected_bidder_ids"`
	CancelledBy       string   `json:"cancelled_by"`
}

// Producer publishes job events to NATS for notification (and future feed) consumers
type Producer struct {
	nc    *nats.Conn
	js    nats.JetStreamContext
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
		nc:    nc,
		js:    js,
		subject: subject,
	}, nil
}

// Publish sends a job event to NATS. Failures are logged but not returned (best-effort).
func (p *Producer) Publish(ctx context.Context, payload JobEventPayload) {
	if p == nil || p.js == nil {
		return
	}
	value, err := json.Marshal(payload)
	if err != nil {
		log.Printf("[job-nats] marshal event %s: %v", payload.Event, err)
		return
	}
	natsMsg := &nats.Msg{
		Subject: p.subject,
		Data:    value,
		Header: nats.Header{
			"X-Message-Key": []string{payload.JobID},
		},
	}
	if _, err := p.js.PublishMsg(natsMsg, nats.Context(ctx)); err != nil {
		log.Printf("[job-nats] publish %s job_id=%s: %v", payload.Event, payload.JobID, err)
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
