package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"time"

	"git.xsenth.com/neosenth/vihi-job-service/internal/config"
	"git.xsenth.com/neosenth/vihi-job-service/internal/service"
	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
)

type cloudEventEnvelope struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

type videoDeletedEvent struct {
	VideoID string `json:"video_id"`
	UserID  string `json:"user_id"`
}

type EventsConsumer struct {
	reader     *kafka.Reader
	jobService *service.JobService
	stopChan   chan struct{}
}

func NewEventsConsumer(cfg *config.KafkaConfig, jobService *service.JobService) *EventsConsumer {
	return &EventsConsumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:        cfg.Brokers,
			GroupID:        cfg.ConsumerGroup,
			Topic:          cfg.Topics.VideoLifecycleRaw,
			CommitInterval: time.Second,
			StartOffset:    kafka.FirstOffset,
		}),
		jobService: jobService,
		stopChan:   make(chan struct{}),
	}
}

func (c *EventsConsumer) Start() {
	go c.consumeLoop()
}

func (c *EventsConsumer) Stop() error {
	close(c.stopChan)
	return c.reader.Close()
}

func (c *EventsConsumer) consumeLoop() {
	for {
		select {
		case <-c.stopChan:
			return
		default:
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			msg, err := c.reader.FetchMessage(ctx)
			cancel()
			if err != nil {
				if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
					continue
				}
				log.Printf("[JobConsumer] fetch message error: %v", err)
				time.Sleep(2 * time.Second)
				continue
			}

			if err := c.handleCloudEvent(context.Background(), msg.Value); err != nil {
				log.Printf("[JobConsumer] event handling error (will retry): %v", err)
				time.Sleep(500 * time.Millisecond)
				continue
			}
			if err := c.reader.CommitMessages(context.Background(), msg); err != nil {
				log.Printf("[JobConsumer] commit error: %v", err)
			}
		}
	}
}

func (c *EventsConsumer) handleCloudEvent(ctx context.Context, raw []byte) error {
	var ce cloudEventEnvelope
	if err := json.Unmarshal(raw, &ce); err != nil {
		return err
	}
	switch ce.Type {
	case "video.deleted":
		var ev videoDeletedEvent
		if err := json.Unmarshal(ce.Data, &ev); err != nil {
			return err
		}
		videoID, err := uuid.Parse(ev.VideoID)
		if err != nil {
			return err
		}
		var actorID uuid.UUID
		if ev.UserID != "" {
			actorID, _ = uuid.Parse(ev.UserID)
		}
		return c.jobService.HandleVideoDeleted(ctx, videoID, actorID)
	default:
		return nil
	}
}
