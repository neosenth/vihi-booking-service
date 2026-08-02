package accountdeletion

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/nats-io/nats.go"
)

const (
	eventTypePurgeRequested   = "vihi.user.account_deletion.purge_requested"
	eventTypeCleanupCompleted = "vihi.user.account_deletion.cleanup_completed"
	serviceName               = "booking"
	userEventsStream          = "USER_CHAT_EVENTS"
)

type Worker struct {
	db                        *sqlx.DB
	servers                   []string
	token                     string
	subject                   string
	localizationDeleteSubject string
	durable                   string
	nc                        *nats.Conn
	sub                       *nats.Subscription
}

func NewWorker(db *sqlx.DB, servers []string, token, subject, localizationDeleteSubject string) *Worker {
	return &Worker{
		db:                        db,
		servers:                   servers,
		token:                     token,
		subject:                   subject,
		localizationDeleteSubject: localizationDeleteSubject,
		durable:                   "vihi-booking-service-account-deletion",
	}
}

func (w *Worker) Start(ctx context.Context) error {
	if w == nil || w.db == nil || len(w.servers) == 0 || strings.TrimSpace(w.subject) == "" {
		return nil
	}
	natsOpts := []nats.Option{nats.Name("vihi-booking-service-account-deletion")}
	if token := strings.TrimSpace(w.token); token != "" {
		natsOpts = append(natsOpts, nats.Token(token))
	}
	nc, err := nats.Connect(strings.Join(w.servers, ","), natsOpts...)
	if err != nil {
		return fmt.Errorf("connect nats: %w", err)
	}
	js, err := nc.JetStream()
	if err != nil {
		nc.Close()
		return fmt.Errorf("jetstream: %w", err)
	}
	sub, err := js.PullSubscribe(w.subject, w.durable, nats.BindStream(userEventsStream), nats.ManualAck())
	if err != nil {
		nc.Close()
		return fmt.Errorf("subscribe: %w", err)
	}
	w.nc = nc
	w.sub = sub
	go w.run(ctx, js)
	go func() {
		<-ctx.Done()
		w.Stop()
	}()
	return nil
}

func (w *Worker) Stop() {
	if w.sub != nil {
		_ = w.sub.Drain()
	}
	if w.nc != nil {
		w.nc.Close()
	}
}

func (w *Worker) run(ctx context.Context, js nats.JetStreamContext) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		fetchCtx, cancel := context.WithTimeout(ctx, time.Second)
		msgs, err := w.sub.Fetch(1, nats.Context(fetchCtx))
		cancel()
		if err != nil {
			if errors.Is(err, nats.ErrTimeout) || strings.Contains(err.Error(), "timeout") {
				continue
			}
			log.Printf("account deletion fetch failed: %v", err)
			time.Sleep(time.Second)
			continue
		}
		for _, msg := range msgs {
			done := make(chan struct{})
			go keepMessageInProgress(ctx, msg, done)
			err := w.handleMessage(ctx, js, msg)
			close(done)
			if err != nil {
				log.Printf("account deletion booking cleanup failed: %v", err)
				_ = msg.Nak()
				continue
			}
			_ = msg.Ack()
		}
	}
}

func keepMessageInProgress(ctx context.Context, msg *nats.Msg, done <-chan struct{}) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-done:
			return
		case <-ticker.C:
			_ = msg.InProgress()
		}
	}
}

type cloudEvent struct {
	SpecVersion string          `json:"specversion"`
	Type        string          `json:"type"`
	Source      string          `json:"source"`
	ID          string          `json:"id"`
	Time        time.Time       `json:"time"`
	Data        json.RawMessage `json:"data"`
}

type deletionPayload struct {
	UserID        string `json:"user_id"`
	DeletionJobID string `json:"deletion_job_id"`
}

func (w *Worker) handleMessage(ctx context.Context, js nats.JetStreamContext, msg *nats.Msg) error {
	var envelope cloudEvent
	if err := json.Unmarshal(msg.Data, &envelope); err != nil {
		return fmt.Errorf("unmarshal cloudevent: %w", err)
	}
	if envelope.Type != eventTypePurgeRequested {
		return nil
	}
	var payload deletionPayload
	if err := json.Unmarshal(envelope.Data, &payload); err != nil {
		return fmt.Errorf("unmarshal deletion payload: %w", err)
	}
	userID, err := uuid.Parse(payload.UserID)
	if err != nil {
		return fmt.Errorf("parse user_id: %w", err)
	}
	jobID, err := uuid.Parse(payload.DeletionJobID)
	if err != nil {
		return fmt.Errorf("parse deletion_job_id: %w", err)
	}
	if err := w.cleanupBookings(ctx, userID); err != nil {
		return err
	}
	return publishCleanupCompleted(ctx, js, w.subject, userID, jobID)
}

// cleanupBookings cancels the user's in-flight bookings, scrubs the address PII
// snapshot from their booking rows, anonymizes their ratings/review media, and
// removes a deleted provider's service packages. Catalog (service_categories)
// is a shared, PII-free taxonomy and is left intact.
func (w *Worker) cleanupBookings(ctx context.Context, userID uuid.UUID) error {
	tx, err := w.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Cancel any non-terminal bookings the user participates in (money settlement
	// is driven separately via the InternalBookingService staff path; this purge
	// only severs PII + moves the row to a terminal state).
	if _, err := tx.ExecContext(ctx, `
		UPDATE bookings
		SET status = CASE
		        WHEN client_id = $1 THEN 'cancelled_by_client'
		        ELSE 'cancelled_by_pro'
		    END,
		    version = version + 1,
		    updated_at = NOW()
		WHERE (client_id = $1 OR provider_id = $1)
		  AND status NOT IN (
		      'completed', 'released', 'cancelled_by_client', 'cancelled_by_pro',
		      'no_show', 'disputed', 'refunded'
		  )
	`, userID); err != nil {
		return err
	}
	// Scrub the address snapshot PII from every booking the user is the client on.
	if _, err := tx.ExecContext(ctx, `
		UPDATE bookings
		SET address_id = '',
		    address_label = '',
		    address_line = '',
		    address_lat = 0,
		    address_lng = 0,
		    updated_at = NOW()
		WHERE client_id = $1
	`, userID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM review_media
		WHERE rating_id IN (
			SELECT id FROM ratings WHERE rater_id = $1 OR rated_user_id = $1 OR deleted_by = $1
		)
	`, userID); err != nil {
		return err
	}
	statements := []string{
		`DELETE FROM review_media_uploads WHERE owner_user_id = $1`,
		`DELETE FROM rating_feedback_votes WHERE voter_id = $1`,
		// Pivot (celebrations): a deleted provider's service packages are
		// removed; service_categories is a shared catalog (no PII), left intact.
		`DELETE FROM service_packages WHERE provider_id = $1`,
	}
	for _, stmt := range statements {
		if _, err := tx.ExecContext(ctx, stmt, userID); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE ratings
		SET review_text = NULL,
		    deleted_at = COALESCE(deleted_at, NOW()),
		    deleted_by = NULL,
		    helpful_count = 0,
		    not_helpful_count = 0,
		    updated_at = NOW()
		WHERE rater_id = $1 OR rated_user_id = $1 OR deleted_by = $1
	`, userID); err != nil {
		return err
	}
	return tx.Commit()
}

func publishCleanupCompleted(ctx context.Context, js nats.JetStreamContext, subject string, userID, jobID uuid.UUID) error {
	eventID := uuid.NewString()
	aggregateKey := "account_deletion:" + jobID.String()
	data, err := json.Marshal(map[string]any{
		"event_id":        eventID,
		"aggregate_key":   aggregateKey,
		"user_id":         userID.String(),
		"deletion_job_id": jobID.String(),
		"service_name":    serviceName,
		"completed_at":    time.Now().UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return err
	}
	body, err := json.Marshal(cloudEvent{
		SpecVersion: "1.0",
		Type:        eventTypeCleanupCompleted,
		Source:      "/services/booking-service",
		ID:          eventID,
		Time:        time.Now().UTC(),
		Data:        data,
	})
	if err != nil {
		return err
	}
	_, err = js.PublishMsg(&nats.Msg{
		Subject: subject,
		Data:    body,
		Header: nats.Header{
			"X-Message-Key": []string{aggregateKey},
			"Nats-Msg-Id":   []string{eventID},
		},
	}, nats.Context(ctx))
	return err
}
