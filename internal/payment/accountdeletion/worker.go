// Package accountdeletion runs a JetStream durable pull-subscriber that REDACTS
// (never deletes) financial rows on a user account-deletion purge request, and
// deactivates the user's payout account. Financial records must be retained for
// audit/compliance — only PII-bearing free-text fields are nulled; amounts and
// ledger rows are kept. Mirrors vihi-booking-service/internal/accountdeletion/worker.go.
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
	serviceName               = "payment"
	userEventsStream          = "USER_CHAT_EVENTS"
)

// Worker is the account-deletion JetStream subscriber.
type Worker struct {
	db      *sqlx.DB
	servers []string
	token   string
	subject string
	durable string
	nc      *nats.Conn
	sub     *nats.Subscription
}

// NewWorker constructs a Worker.
func NewWorker(db *sqlx.DB, servers []string, token, subject string) *Worker {
	return &Worker{
		db:      db,
		servers: servers,
		token:   token,
		subject: subject,
		durable: "vihi-payment-service-account-deletion",
	}
}

// Start connects, subscribes, and runs the consume loop until ctx is cancelled.
// A missing NATS config is a no-op (returns nil) so dev without NATS still boots.
func (w *Worker) Start(ctx context.Context) error {
	if w == nil || w.db == nil || len(w.servers) == 0 || strings.TrimSpace(w.token) == "" || strings.TrimSpace(w.subject) == "" {
		return nil
	}
	nc, err := nats.Connect(strings.Join(w.servers, ","), nats.Token(w.token), nats.Name("vihi-payment-service-account-deletion"))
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

// Stop drains the subscription and closes the connection.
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
			if errors.Is(err, nats.ErrTimeout) || errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "timeout") {
				continue
			}
			log.Printf("payment account deletion fetch failed: %v", err)
			time.Sleep(time.Second)
			continue
		}
		for _, msg := range msgs {
			done := make(chan struct{})
			go keepMessageInProgress(ctx, msg, done)
			err := w.handleMessage(ctx, js, msg)
			close(done)
			if err != nil {
				log.Printf("payment account deletion cleanup failed: %v", err)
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
	if err := w.redactFinancials(ctx, userID); err != nil {
		return err
	}
	return publishCleanupCompleted(ctx, js, w.subject, userID, jobID)
}

// redactFinancials REDACTS (not deletes) the user's financial rows: nulls free-
// text PII and provider references, keeps amounts + ledger, and deactivates the
// payout account. This preserves the double-entry invariant and the audit trail.
func (w *Worker) redactFinancials(ctx context.Context, userID uuid.UUID) error {
	tx, err := w.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Redact PII-bearing fields on the user's intents (keep amounts/status).
	if _, err := tx.ExecContext(ctx, `
		UPDATE payment_intents
		SET last_error = NULL,
		    provider_metadata = NULL,
		    updated_at = NOW()
		WHERE payer_id = $1 OR payee_id = $1
	`, userID); err != nil {
		return fmt.Errorf("redact payment_intents: %w", err)
	}

	// Redact dispute free-text + evidence for disputes the user raised.
	if _, err := tx.ExecContext(ctx, `
		UPDATE disputes
		SET reason = NULL,
		    evidence_urls = '{}',
		    updated_at = NOW()
		WHERE raised_by = $1
	`, userID); err != nil {
		return fmt.Errorf("redact disputes: %w", err)
	}

	// Deactivate + clear the provider account ref (keep the row for audit).
	if _, err := tx.ExecContext(ctx, `
		UPDATE provider_payout_accounts
		SET internal_status = 'suspended',
		    provider_account_ref = NULL,
		    updated_at = NOW()
		WHERE user_id = $1
	`, userID); err != nil {
		return fmt.Errorf("deactivate payout account: %w", err)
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
		Source:      "/services/payment-service",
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
