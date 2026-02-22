package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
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

// Producer publishes job events to Kafka for notification (and future feed) consumers
type Producer struct {
	writer *kafka.Writer
	topic  string
}

// NewProducer creates a Kafka producer for job events
func NewProducer(brokers []string, topic string) (*Producer, error) {
	if len(brokers) == 0 || topic == "" {
		return nil, fmt.Errorf("kafka brokers and topic required")
	}
	return &Producer{
		writer: &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Topic:        topic,
			Balancer:     &kafka.LeastBytes{},
			BatchTimeout: 10 * time.Millisecond,
		},
		topic: topic,
	}, nil
}

// Publish sends a job event to Kafka. Failures are logged but not returned (best-effort).
func (p *Producer) Publish(ctx context.Context, payload JobEventPayload) {
	if p == nil || p.writer == nil {
		return
	}
	value, err := json.Marshal(payload)
	if err != nil {
		log.Printf("[job-kafka] marshal event %s: %v", payload.Event, err)
		return
	}
	msg := kafka.Message{
		Key:   []byte(payload.JobID),
		Value: value,
	}
	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		log.Printf("[job-kafka] publish %s job_id=%s: %v", payload.Event, payload.JobID, err)
	}
}

// Close closes the Kafka writer
func (p *Producer) Close() error {
	if p == nil || p.writer == nil {
		return nil
	}
	return p.writer.Close()
}
