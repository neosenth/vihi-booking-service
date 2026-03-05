package consumer

import (
	"context"
	"encoding/json"
	"log"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-job-service/internal/config"
	"git.xsenth.com/neosenth/vihi-job-service/internal/service"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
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
	nc         *nats.Conn
	sub        *nats.Subscription
	jobService *service.JobService
	stopChan   chan struct{}
}

func NewEventsConsumer(cfg *config.NATSConfig, jobService *service.JobService) *EventsConsumer {
	c := &EventsConsumer{
		jobService: jobService,
		stopChan:   make(chan struct{}),
	}
	if len(cfg.Servers) == 0 || strings.TrimSpace(strings.Join(cfg.Servers, ",")) == "" || strings.TrimSpace(cfg.AuthToken) == "" {
		return c
	}
	nc, err := nats.Connect(strings.Join(cfg.Servers, ","), nats.Token(cfg.AuthToken), nats.Name("vihi-job-service-consumer"))
	if err != nil {
		log.Printf("[JobConsumer] connect NATS failed: %v", err)
		return c
	}
	js, err := nc.JetStream()
	if err != nil {
		log.Printf("[JobConsumer] create JetStream context failed: %v", err)
		nc.Close()
		return c
	}
	durable := deriveDurableName(cfg.Durable, cfg.Subjects.VideoLifecycleRaw)
	sub, err := js.PullSubscribe(
		cfg.Subjects.VideoLifecycleRaw,
		durable,
		nats.BindStream("VIDEO_EVENTS"),
		nats.ManualAck(),
		nats.AckExplicit(),
		nats.AckWait(30*time.Second),
		nats.MaxDeliver(5),
	)
	if err != nil {
		log.Printf("[JobConsumer] pull subscribe failed: %v", err)
		nc.Close()
		return c
	}
	return &EventsConsumer{
		nc:         nc,
		sub:        sub,
		jobService: jobService,
		stopChan:   make(chan struct{}),
	}
}

func (c *EventsConsumer) Start() {
	if c.sub == nil {
		return
	}
	go c.consumeLoop()
}

func (c *EventsConsumer) Stop() error {
	close(c.stopChan)
	if c.sub != nil {
		_ = c.sub.Drain()
	}
	if c.nc != nil {
		c.nc.Close()
	}
	return nil
}

func (c *EventsConsumer) consumeLoop() {
	for {
		select {
		case <-c.stopChan:
			return
		default:
			msgs, err := c.sub.Fetch(1, nats.MaxWait(2*time.Second))
			if err != nil {
				if err == nats.ErrTimeout || err == context.DeadlineExceeded || err == context.Canceled {
					continue
				}
				log.Printf("[JobConsumer] fetch message error: %v", err)
				time.Sleep(2 * time.Second)
				continue
			}

			for _, msg := range msgs {
				if err := c.handleCloudEvent(context.Background(), msg.Data); err != nil {
					log.Printf("[JobConsumer] event handling error (will retry): %v", err)
					time.Sleep(500 * time.Millisecond)
					continue
				}
				if err := msg.Ack(); err != nil {
					log.Printf("[JobConsumer] ack error: %v", err)
				}
			}
		}
	}
}

func deriveDurableName(base, subject string) string {
	switch subject {
	case "vihi.user.events.v1":
		return base + "-user"
	case "vihi.chat.events.v1":
		return base + "-chat"
	case "vihi.job.events.v1":
		return base + "-job"
	default:
		return base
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
