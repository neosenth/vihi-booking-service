package repository

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
)

type WorkflowEventRepository struct {
	db *sqlx.DB
}

func NewWorkflowEventRepository(db *sqlx.DB) *WorkflowEventRepository {
	return &WorkflowEventRepository{db: db}
}

func (r *WorkflowEventRepository) Create(ctx context.Context, event *models.GigWorkflowEvent) (*models.GigWorkflowEvent, error) {
	return r.create(ctx, r.db, event)
}

func (r *WorkflowEventRepository) CreateTx(ctx context.Context, tx *sqlx.Tx, event *models.GigWorkflowEvent) (*models.GigWorkflowEvent, error) {
	return r.create(ctx, tx, event)
}

func (r *WorkflowEventRepository) create(ctx context.Context, exec dbExecutor, event *models.GigWorkflowEvent) (*models.GigWorkflowEvent, error) {
	if event == nil {
		return nil, fmt.Errorf("workflow event is required")
	}
	if event.ID == uuid.Nil {
		event.ID = uuid.New()
	}
	if event.Payload == nil {
		event.Payload = models.JSONB("{}")
	}
	const q = `
		INSERT INTO gig_workflow_events (
			id, workflow_instance_id, gig_id, quote_id, conversation_id, event_type,
			workflow_version, workflow_state, actor_id, payload
		) VALUES (
			$1, $2, $3, $4, $5, $6,
			$7, $8, $9, $10
		)
		RETURNING id, workflow_instance_id, gig_id, quote_id, conversation_id, event_type,
			workflow_version, workflow_state, actor_id, payload, created_at
	`
	out := &models.GigWorkflowEvent{}
	if err := exec.QueryRowxContext(
		ctx,
		q,
		event.ID,
		event.WorkflowInstanceID,
		event.GigID,
		event.QuoteID,
		event.ConversationID,
		event.EventType,
		event.WorkflowVersion,
		event.WorkflowState,
		event.ActorID,
		event.Payload,
	).StructScan(out); err != nil {
		return nil, fmt.Errorf("create workflow event: %w", err)
	}
	return out, nil
}

func (r *WorkflowEventRepository) ListByFilter(
	ctx context.Context,
	workflowID, gigID, conversationID uuid.UUID,
	from, to time.Time,
) ([]*models.GigWorkflowEvent, error) {
	query := `
		SELECT id, workflow_instance_id, gig_id, quote_id, conversation_id, event_type,
			workflow_version, workflow_state, actor_id, payload, created_at
		FROM gig_workflow_events
		WHERE 1 = 1
	`
	args := make([]interface{}, 0, 5)
	if workflowID != uuid.Nil {
		args = append(args, workflowID)
		query += fmt.Sprintf(" AND workflow_instance_id = $%d", len(args))
	}
	if gigID != uuid.Nil {
		args = append(args, gigID)
		query += fmt.Sprintf(" AND gig_id = $%d", len(args))
	}
	if conversationID != uuid.Nil {
		args = append(args, conversationID)
		query += fmt.Sprintf(" AND conversation_id = $%d", len(args))
	}
	if !from.IsZero() {
		args = append(args, from.UTC())
		query += fmt.Sprintf(" AND created_at >= $%d", len(args))
	}
	if !to.IsZero() {
		args = append(args, to.UTC())
		query += fmt.Sprintf(" AND created_at <= $%d", len(args))
	}
	query += " ORDER BY created_at ASC"
	var out []*models.GigWorkflowEvent
	if err := r.db.SelectContext(ctx, &out, query, args...); err != nil {
		return nil, fmt.Errorf("list workflow events: %w", err)
	}
	return out, nil
}

type WorkflowOutboxRepository struct {
	db *sqlx.DB
}

func NewWorkflowOutboxRepository(db *sqlx.DB) *WorkflowOutboxRepository {
	return &WorkflowOutboxRepository{db: db}
}

func (r *WorkflowOutboxRepository) Enqueue(ctx context.Context, event *models.GigOutboxEvent) (*models.GigOutboxEvent, error) {
	return r.enqueue(ctx, r.db, event)
}

func (r *WorkflowOutboxRepository) EnqueueTx(ctx context.Context, tx *sqlx.Tx, event *models.GigOutboxEvent) (*models.GigOutboxEvent, error) {
	return r.enqueue(ctx, tx, event)
}

func (r *WorkflowOutboxRepository) enqueue(ctx context.Context, exec dbExecutor, event *models.GigOutboxEvent) (*models.GigOutboxEvent, error) {
	if event == nil {
		return nil, fmt.Errorf("outbox event is required")
	}
	if event.ID == uuid.Nil {
		event.ID = uuid.New()
	}
	if event.Payload == nil {
		event.Payload = models.JSONB("{}")
	}
	if event.Status == "" {
		event.Status = models.WorkflowOutboxStatusPending
	}
	if event.AvailableAt.IsZero() {
		event.AvailableAt = time.Now().UTC()
	}
	const q = `
		INSERT INTO gig_outbox_events (
			id, workflow_event_id, destination, operation, idempotency_key, payload,
			status, attempt_count, available_at, lease_owner, lease_expires_at, last_error
		) VALUES (
			$1, $2, $3, $4, $5, $6,
			$7, $8, $9, $10, $11, $12
		)
		ON CONFLICT (destination, idempotency_key) DO UPDATE SET
			payload = EXCLUDED.payload,
			workflow_event_id = EXCLUDED.workflow_event_id,
			operation = EXCLUDED.operation
		RETURNING id, workflow_event_id, destination, operation, idempotency_key, payload,
			status, attempt_count, available_at, lease_owner, lease_expires_at, last_error,
			created_at, updated_at, dispatched_at
	`
	out := &models.GigOutboxEvent{}
	if err := exec.QueryRowxContext(
		ctx,
		q,
		event.ID,
		event.WorkflowEventID,
		event.Destination,
		event.Operation,
		event.IdempotencyKey,
		event.Payload,
		event.Status,
		event.AttemptCount,
		event.AvailableAt,
		event.LeaseOwner,
		event.LeaseExpiresAt,
		event.LastError,
	).StructScan(out); err != nil {
		return nil, fmt.Errorf("enqueue outbox event: %w", err)
	}
	return out, nil
}

func (r *WorkflowOutboxRepository) LeasePending(ctx context.Context, workerID string, batchSize int, leaseFor time.Duration) ([]*models.GigOutboxEvent, error) {
	if batchSize <= 0 {
		batchSize = 50
	}
	if leaseFor <= 0 {
		leaseFor = 30 * time.Second
	}
	now := time.Now().UTC()
	leaseUntil := now.Add(leaseFor)
	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin outbox lease tx: %w", err)
	}
	defer tx.Rollback()

	const q = `
		WITH claimable AS (
			SELECT id
			FROM gig_outbox_events
			WHERE (
				status = 'pending' AND available_at <= $1
			) OR (
				status = 'leased' AND lease_expires_at IS NOT NULL AND lease_expires_at <= $1
			)
			ORDER BY available_at ASC, created_at ASC
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		UPDATE gig_outbox_events o
		SET status = 'leased',
			attempt_count = o.attempt_count + 1,
			lease_owner = $3,
			lease_expires_at = $4,
			last_error = NULL,
			updated_at = NOW()
		FROM claimable
		WHERE o.id = claimable.id
		RETURNING o.id, o.workflow_event_id, o.destination, o.operation, o.idempotency_key, o.payload,
			o.status, o.attempt_count, o.available_at, o.lease_owner, o.lease_expires_at,
			o.last_error, o.created_at, o.updated_at, o.dispatched_at
	`
	var out []*models.GigOutboxEvent
	if err := tx.SelectContext(ctx, &out, q, now, batchSize, workerID, leaseUntil); err != nil {
		return nil, fmt.Errorf("lease outbox events: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit outbox lease tx: %w", err)
	}
	return out, nil
}

func (r *WorkflowOutboxRepository) MarkDispatched(ctx context.Context, id uuid.UUID) error {
	_, err := r.db.ExecContext(ctx, `
		UPDATE gig_outbox_events
		SET status = $2,
			dispatched_at = NOW(),
			lease_owner = NULL,
			lease_expires_at = NULL,
			last_error = NULL,
			updated_at = NOW()
		WHERE id = $1
	`, id, models.WorkflowOutboxStatusDispatched)
	if err != nil {
		return fmt.Errorf("mark outbox event dispatched: %w", err)
	}
	return nil
}

func (r *WorkflowOutboxRepository) MarkRetry(ctx context.Context, id uuid.UUID, next time.Time, lastError string, deadLetter bool) error {
	status := models.WorkflowOutboxStatusPending
	dispatchedAt := sql.NullTime{}
	if deadLetter {
		status = models.WorkflowOutboxStatusDeadLetter
		dispatchedAt = sql.NullTime{}
	}
	_, err := r.db.ExecContext(ctx, `
		UPDATE gig_outbox_events
		SET status = $2,
			available_at = $3,
			lease_owner = NULL,
			lease_expires_at = NULL,
			last_error = NULLIF($4, ''),
			dispatched_at = $5,
			updated_at = NOW()
		WHERE id = $1
	`, id, status, next.UTC(), lastError, dispatchedAt)
	if err != nil {
		return fmt.Errorf("mark outbox event retry: %w", err)
	}
	return nil
}

func (r *WorkflowOutboxRepository) RequeueDeadLetters(
	ctx context.Context,
	workflowID, gigID, conversationID uuid.UUID,
	from, to time.Time,
) (int64, error) {
	query := `
		UPDATE gig_outbox_events o
		SET status = 'pending',
			attempt_count = 0,
			available_at = NOW(),
			lease_owner = NULL,
			lease_expires_at = NULL,
			last_error = NULL,
			updated_at = NOW()
		FROM gig_workflow_events e
		WHERE o.workflow_event_id = e.id
		  AND o.status = 'dead_letter'
	`
	args := make([]interface{}, 0, 4)
	if workflowID != uuid.Nil {
		args = append(args, workflowID)
		query += fmt.Sprintf(" AND e.workflow_instance_id = $%d", len(args))
	}
	if gigID != uuid.Nil {
		args = append(args, gigID)
		query += fmt.Sprintf(" AND e.gig_id = $%d", len(args))
	}
	if conversationID != uuid.Nil {
		args = append(args, conversationID)
		query += fmt.Sprintf(" AND e.conversation_id = $%d", len(args))
	}
	if !from.IsZero() {
		args = append(args, from.UTC())
		query += fmt.Sprintf(" AND e.created_at >= $%d", len(args))
	}
	if !to.IsZero() {
		args = append(args, to.UTC())
		query += fmt.Sprintf(" AND e.created_at <= $%d", len(args))
	}
	result, err := r.db.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, fmt.Errorf("requeue dead letter outbox events: %w", err)
	}
	return rowsAffected(result), nil
}

func (r *WorkflowOutboxRepository) ReplayByFilter(
	ctx context.Context,
	workflowID, gigID, conversationID uuid.UUID,
	from, to time.Time,
) (int64, error) {
	query := `
		UPDATE gig_outbox_events o
		SET status = 'pending',
			attempt_count = 0,
			available_at = NOW(),
			lease_owner = NULL,
			lease_expires_at = NULL,
			last_error = NULL,
			dispatched_at = NULL,
			updated_at = NOW()
		FROM gig_workflow_events e
		WHERE o.workflow_event_id = e.id
	`
	args := make([]interface{}, 0, 5)
	if workflowID != uuid.Nil {
		args = append(args, workflowID)
		query += fmt.Sprintf(" AND e.workflow_instance_id = $%d", len(args))
	}
	if gigID != uuid.Nil {
		args = append(args, gigID)
		query += fmt.Sprintf(" AND e.gig_id = $%d", len(args))
	}
	if conversationID != uuid.Nil {
		args = append(args, conversationID)
		query += fmt.Sprintf(" AND e.conversation_id = $%d", len(args))
	}
	if !from.IsZero() {
		args = append(args, from.UTC())
		query += fmt.Sprintf(" AND e.created_at >= $%d", len(args))
	}
	if !to.IsZero() {
		args = append(args, to.UTC())
		query += fmt.Sprintf(" AND e.created_at <= $%d", len(args))
	}
	result, err := r.db.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, fmt.Errorf("replay outbox events by filter: %w", err)
	}
	return rowsAffected(result), nil
}

func (r *WorkflowOutboxRepository) ReplayChatApplyEventsByWorkflowEventIDs(
	ctx context.Context,
	workflowEventIDs []uuid.UUID,
) (int64, error) {
	if len(workflowEventIDs) == 0 {
		return 0, nil
	}
	eventIDs := make([]string, 0, len(workflowEventIDs))
	for _, eventID := range workflowEventIDs {
		if eventID == uuid.Nil {
			continue
		}
		eventIDs = append(eventIDs, eventID.String())
	}
	if len(eventIDs) == 0 {
		return 0, nil
	}
	result, err := r.db.ExecContext(ctx, `
		UPDATE gig_outbox_events
		SET status = 'pending',
			attempt_count = 0,
			available_at = NOW(),
			lease_owner = NULL,
			lease_expires_at = NULL,
			last_error = NULL,
			dispatched_at = NULL,
			updated_at = NOW()
		WHERE destination = $1
		  AND operation = $2
		  AND workflow_event_id = ANY($3::uuid[])
	`,
		models.WorkflowOutboxDestinationChat,
		models.WorkflowOutboxOperationApplyWorkflowEvent,
		pq.Array(eventIDs),
	)
	if err != nil {
		return 0, fmt.Errorf("replay workflow chat apply outbox events: %w", err)
	}
	return rowsAffected(result), nil
}

func (r *WorkflowOutboxRepository) Stats(ctx context.Context) (pending int64, dead int64, oldestPending sql.NullTime, err error) {
	if err = r.db.GetContext(ctx, &pending, `
		SELECT COUNT(*)
		FROM gig_outbox_events
		WHERE status = 'pending' AND available_at <= NOW()
	`); err != nil {
		err = fmt.Errorf("count pending outbox events: %w", err)
		return
	}
	if err = r.db.GetContext(ctx, &dead, `
		SELECT COUNT(*)
		FROM gig_outbox_events
		WHERE status = 'dead_letter'
	`); err != nil {
		err = fmt.Errorf("count dead-letter outbox events: %w", err)
		return
	}
	if err = r.db.GetContext(ctx, &oldestPending, `
		SELECT MIN(created_at)
		FROM gig_outbox_events
		WHERE status = 'pending'
	`); err != nil {
		err = fmt.Errorf("oldest pending outbox event: %w", err)
		return
	}
	return
}
