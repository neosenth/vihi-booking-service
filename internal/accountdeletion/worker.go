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
	eventTypeTextDeleted      = "vihi.localization.text.deleted.v1"
	serviceName               = "gig"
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
		durable:                   "vihi-gig-service-account-deletion",
	}
}

func (w *Worker) Start(ctx context.Context) error {
	if w == nil || w.db == nil || len(w.servers) == 0 || strings.TrimSpace(w.token) == "" || strings.TrimSpace(w.subject) == "" {
		return nil
	}
	nc, err := nats.Connect(strings.Join(w.servers, ","), nats.Token(w.token), nats.Name("vihi-gig-service-account-deletion"))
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
				log.Printf("account deletion gig cleanup failed: %v", err)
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
	clientGigIDs, err := w.cleanupGigs(ctx, userID)
	if err != nil {
		return err
	}
	for _, gigID := range clientGigIDs {
		if err := publishLocalizationTextDeleted(ctx, js, w.localizationDeleteSubject, "gig", gigID.String(), "title"); err != nil {
			return err
		}
		if err := publishLocalizationTextDeleted(ctx, js, w.localizationDeleteSubject, "gig", gigID.String(), "description"); err != nil {
			return err
		}
	}
	return publishCleanupCompleted(ctx, js, w.subject, userID, jobID)
}

func (w *Worker) cleanupGigs(ctx context.Context, userID uuid.UUID) ([]uuid.UUID, error) {
	tx, err := w.db.BeginTxx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var clientGigIDs []uuid.UUID
	if err := tx.SelectContext(ctx, &clientGigIDs, `SELECT id FROM gigs WHERE client_id = $1`, userID); err != nil {
		return nil, err
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE gig_orders
		SET status = CASE WHEN client_id = $1 THEN 'cancelled_by_client' ELSE 'cancelled_by_pro' END,
		    closed_at = COALESCE(closed_at, NOW()),
		    updated_at = NOW()
		WHERE (client_id = $1 OR pro_id = $1)
		  AND status = 'active'
	`, userID); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE gig_workflow_instances
		SET state = CASE WHEN state IN ('completed', 'cancelled') THEN state ELSE 'cancelled' END,
		    completion_summary = NULL,
		    cancellation_requested_by = NULL,
		    cancellation_reason = CASE WHEN state = 'completed' THEN cancellation_reason ELSE 'account_deleted' END,
		    cancelled_at = CASE WHEN state = 'completed' THEN cancelled_at ELSE COALESCE(cancelled_at, NOW()) END,
		    updated_at = NOW()
		WHERE client_id = $1 OR pro_id = $1 OR cancellation_requested_by = $1
	`, userID); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE gigs
		SET status = CASE WHEN status IN ('completed', 'expired') THEN status ELSE 'cancelled' END,
		    title = 'Deleted account gig',
		    description = NULL,
		    title_locale = '',
		    description_locale = '',
		    location = NULL,
		    location_lat = NULL,
		    location_lng = NULL,
		    location_name = NULL,
		    estimated_duration = NULL,
		    cancelled_at = CASE WHEN status = 'completed' THEN cancelled_at ELSE COALESCE(cancelled_at, NOW()) END,
		    updated_at = NOW()
		WHERE client_id = $1
	`, userID); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE gigs
		SET status = CASE WHEN status IN ('completed', 'expired') THEN status ELSE 'cancelled' END,
		    hired_quote_id = NULL,
		    hired_user_id = NULL,
		    accepted_price = NULL,
		    cancelled_at = CASE WHEN status = 'completed' THEN cancelled_at ELSE COALESCE(cancelled_at, NOW()) END,
		    updated_at = NOW()
		WHERE hired_user_id = $1
		  AND client_id <> $1
	`, userID); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE quotes
		SET status = CASE WHEN status IN ('pending', 'accepted', 'hired') THEN 'withdrawn' ELSE status END,
		    pitch = NULL,
		    start_date = NULL,
		    completion_date = NULL,
		    updated_at = NOW()
		WHERE quoter_id = $1
	`, userID); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM review_media
		WHERE rating_id IN (
			SELECT id FROM ratings WHERE rater_id = $1 OR rated_user_id = $1 OR deleted_by = $1
		)
	`, userID); err != nil {
		return nil, err
	}
	statements := []string{
		`DELETE FROM review_media_uploads WHERE owner_user_id = $1`,
		`DELETE FROM rating_feedback_votes WHERE voter_id = $1`,
		`DELETE FROM cancellation_records WHERE user_id = $1`,
		// Pivot (celebrations): a deleted provider's service packages are
		// removed; service_categories is a shared catalog (no PII), left intact.
		`DELETE FROM service_packages WHERE provider_id = $1`,
	}
	for _, stmt := range statements {
		if _, err := tx.ExecContext(ctx, stmt, userID); err != nil {
			return nil, err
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
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE gig_workflow_events
		SET payload = '{}'::jsonb
		WHERE actor_id = $1
	`, userID); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return clientGigIDs, nil
}

func publishLocalizationTextDeleted(ctx context.Context, js nats.JetStreamContext, subject, resourceType, resourceID, fieldName string) error {
	if strings.TrimSpace(subject) == "" {
		return nil
	}
	eventID := uuid.NewString()
	key := resourceType + ":" + resourceID + ":" + fieldName
	data, err := json.Marshal(map[string]string{
		"resource_type": resourceType,
		"resource_id":   resourceID,
		"field_name":    fieldName,
	})
	if err != nil {
		return err
	}
	body, err := json.Marshal(cloudEvent{
		SpecVersion: "1.0",
		Type:        eventTypeTextDeleted,
		Source:      "/services/gig-service",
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
			"X-Message-Key": []string{key},
			"Nats-Msg-Id":   []string{eventID},
		},
	}, nats.Context(ctx))
	return err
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
		Source:      "/services/gig-service",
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
