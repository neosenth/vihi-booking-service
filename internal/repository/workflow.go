package repository

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-job-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

type WorkflowRepository struct {
	db *sqlx.DB
}

func NewWorkflowRepository(db *sqlx.DB) *WorkflowRepository {
	return &WorkflowRepository{db: db}
}

func (r *WorkflowRepository) Create(ctx context.Context, wf *models.JobWorkflowInstance) (*models.JobWorkflowInstance, error) {
	return r.create(ctx, r.db, wf)
}

func (r *WorkflowRepository) CreateTx(ctx context.Context, tx *sqlx.Tx, wf *models.JobWorkflowInstance) (*models.JobWorkflowInstance, error) {
	return r.create(ctx, tx, wf)
}

func (r *WorkflowRepository) create(ctx context.Context, exec dbExecutor, wf *models.JobWorkflowInstance) (*models.JobWorkflowInstance, error) {
	const q = `
		INSERT INTO job_workflow_instances (
			job_id, bid_id, conversation_id, poster_id, worker_id, state, version,
			completion_summary, started_at, completion_requested_at, happy_code_issued_at,
			completed_at, cancelled_at, cancellation_requested_at, cancellation_requested_by,
			cancellation_reason
		) VALUES (
			$1, $2, $3, $4, $5, $6, COALESCE(NULLIF($7, 0), 1),
			$8, $9, $10, $11,
			$12, $13, $14, $15,
			$16
		)
		RETURNING id, job_id, bid_id, conversation_id, poster_id, worker_id, state, version,
			completion_summary, started_at, completion_requested_at, happy_code_issued_at,
			completed_at, cancelled_at, cancellation_requested_at, cancellation_requested_by,
			cancellation_reason, created_at, updated_at
	`
	out := &models.JobWorkflowInstance{}
	if err := exec.QueryRowxContext(
		ctx,
		q,
		wf.JobID,
		wf.BidID,
		wf.ConversationID,
		wf.PosterID,
		wf.WorkerID,
		wf.State,
		wf.Version,
		wf.CompletionSummary,
		wf.StartedAt,
		wf.CompletionRequestedAt,
		wf.HappyCodeIssuedAt,
		wf.CompletedAt,
		wf.CancelledAt,
		wf.CancellationRequestedAt,
		wf.CancellationRequestedBy,
		wf.CancellationReason,
	).StructScan(out); err != nil {
		return nil, fmt.Errorf("create workflow instance: %w", err)
	}
	return out, nil
}

func (r *WorkflowRepository) GetByID(ctx context.Context, id uuid.UUID) (*models.JobWorkflowInstance, error) {
	const q = `
		SELECT id, job_id, bid_id, conversation_id, poster_id, worker_id, state, version,
			completion_summary, started_at, completion_requested_at, happy_code_issued_at,
			completed_at, cancelled_at, cancellation_requested_at, cancellation_requested_by,
			cancellation_reason, created_at, updated_at
		FROM job_workflow_instances
		WHERE id = $1
	`
	out := &models.JobWorkflowInstance{}
	if err := r.db.GetContext(ctx, out, q, id); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get workflow instance by id: %w", err)
	}
	return out, nil
}

func (r *WorkflowRepository) GetLatestByJobID(ctx context.Context, jobID uuid.UUID) (*models.JobWorkflowInstance, error) {
	const q = `
		SELECT id, job_id, bid_id, conversation_id, poster_id, worker_id, state, version,
			completion_summary, started_at, completion_requested_at, happy_code_issued_at,
			completed_at, cancelled_at, cancellation_requested_at, cancellation_requested_by,
			cancellation_reason, created_at, updated_at
		FROM job_workflow_instances
		WHERE job_id = $1
		ORDER BY updated_at DESC, created_at DESC
		LIMIT 1
	`
	out := &models.JobWorkflowInstance{}
	if err := r.db.GetContext(ctx, out, q, jobID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get latest workflow by job id: %w", err)
	}
	return out, nil
}

func (r *WorkflowRepository) GetLatestActiveByBidID(ctx context.Context, bidID uuid.UUID) (*models.JobWorkflowInstance, error) {
	const q = `
		SELECT id, job_id, bid_id, conversation_id, poster_id, worker_id, state, version,
			completion_summary, started_at, completion_requested_at, happy_code_issued_at,
			completed_at, cancelled_at, cancellation_requested_at, cancellation_requested_by,
			cancellation_reason, created_at, updated_at
		FROM job_workflow_instances
		WHERE bid_id = $1
		  AND state NOT IN ('completed', 'cancelled_by_poster', 'cancelled_by_worker', 'superseded')
		ORDER BY created_at DESC
		LIMIT 1
	`
	out := &models.JobWorkflowInstance{}
	if err := r.db.GetContext(ctx, out, q, bidID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get workflow by bid id: %w", err)
	}
	return out, nil
}

func (r *WorkflowRepository) GetActiveHiredByJobID(ctx context.Context, jobID uuid.UUID) (*models.JobWorkflowInstance, error) {
	const q = `
		SELECT id, job_id, bid_id, conversation_id, poster_id, worker_id, state, version,
			completion_summary, started_at, completion_requested_at, happy_code_issued_at,
			completed_at, cancelled_at, cancellation_requested_at, cancellation_requested_by,
			cancellation_reason, created_at, updated_at
		FROM job_workflow_instances
	WHERE job_id = $1
		  AND state IN (
			'awaiting_worker_start',
			'awaiting_start_approval',
			'in_progress',
			'completion_requested',
			'happy_code_issued',
			'cancellation_requested_by_poster',
			'cancellation_requested_by_worker'
		  )
		ORDER BY created_at DESC
		LIMIT 1
	`
	out := &models.JobWorkflowInstance{}
	if err := r.db.GetContext(ctx, out, q, jobID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get active hired workflow by job id: %w", err)
	}
	return out, nil
}

func (r *WorkflowRepository) ListActiveByConversation(ctx context.Context, conversationID uuid.UUID) ([]*models.JobWorkflowInstance, error) {
	const q = `
		SELECT id, job_id, bid_id, conversation_id, poster_id, worker_id, state, version,
			completion_summary, started_at, completion_requested_at, happy_code_issued_at,
			completed_at, cancelled_at, cancellation_requested_at, cancellation_requested_by,
			cancellation_reason, created_at, updated_at
		FROM job_workflow_instances
		WHERE conversation_id = $1
		  AND state NOT IN ('completed', 'cancelled_by_poster', 'cancelled_by_worker', 'superseded')
		ORDER BY updated_at DESC, created_at DESC
	`
	var out []*models.JobWorkflowInstance
	if err := r.db.SelectContext(ctx, &out, q, conversationID); err != nil {
		return nil, fmt.Errorf("list workflows by conversation: %w", err)
	}
	return out, nil
}

func (r *WorkflowRepository) ListActiveByJobID(ctx context.Context, jobID uuid.UUID) ([]*models.JobWorkflowInstance, error) {
	const q = `
		SELECT id, job_id, bid_id, conversation_id, poster_id, worker_id, state, version,
			completion_summary, started_at, completion_requested_at, happy_code_issued_at,
			completed_at, cancelled_at, cancellation_requested_at, cancellation_requested_by,
			cancellation_reason, created_at, updated_at
		FROM job_workflow_instances
		WHERE job_id = $1
		  AND state NOT IN ('completed', 'cancelled_by_poster', 'cancelled_by_worker', 'superseded')
		ORDER BY updated_at DESC, created_at DESC
	`
	var out []*models.JobWorkflowInstance
	if err := r.db.SelectContext(ctx, &out, q, jobID); err != nil {
		return nil, fmt.Errorf("list workflows by job: %w", err)
	}
	return out, nil
}

func (r *WorkflowRepository) UpdateState(ctx context.Context, id uuid.UUID, expectedVersion int64, next *models.JobWorkflowInstance) (*models.JobWorkflowInstance, error) {
	return r.updateState(ctx, r.db, id, expectedVersion, next)
}

func (r *WorkflowRepository) UpdateStateTx(ctx context.Context, tx *sqlx.Tx, id uuid.UUID, expectedVersion int64, next *models.JobWorkflowInstance) (*models.JobWorkflowInstance, error) {
	return r.updateState(ctx, tx, id, expectedVersion, next)
}

func (r *WorkflowRepository) updateState(ctx context.Context, exec dbExecutor, id uuid.UUID, expectedVersion int64, next *models.JobWorkflowInstance) (*models.JobWorkflowInstance, error) {
	const q = `
		UPDATE job_workflow_instances
		SET state = $2,
		    version = version + 1,
		    completion_summary = $3,
		    started_at = $4,
		    completion_requested_at = $5,
		    happy_code_issued_at = $6,
		    completed_at = $7,
		    cancelled_at = $8,
		    cancellation_requested_at = $9,
		    cancellation_requested_by = $10,
		    cancellation_reason = $11,
		    updated_at = NOW()
		WHERE id = $1 AND version = $12
		RETURNING id, job_id, bid_id, conversation_id, poster_id, worker_id, state, version,
			completion_summary, started_at, completion_requested_at, happy_code_issued_at,
			completed_at, cancelled_at, cancellation_requested_at, cancellation_requested_by,
			cancellation_reason, created_at, updated_at
	`
	out := &models.JobWorkflowInstance{}
	if err := exec.QueryRowxContext(
		ctx,
		q,
		id,
		next.State,
		next.CompletionSummary,
		next.StartedAt,
		next.CompletionRequestedAt,
		next.HappyCodeIssuedAt,
		next.CompletedAt,
		next.CancelledAt,
		next.CancellationRequestedAt,
		next.CancellationRequestedBy,
		next.CancellationReason,
		expectedVersion,
	).StructScan(out); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("update workflow state: %w", err)
	}
	return out, nil
}

func (r *WorkflowRepository) SupersedeOtherAcceptedByJob(ctx context.Context, jobID, keepID uuid.UUID) error {
	_, err := r.SupersedeOtherAcceptedByJobTx(ctx, nil, jobID, keepID)
	return err
}

func (r *WorkflowRepository) SupersedeOtherAcceptedByJobTx(ctx context.Context, tx *sqlx.Tx, jobID, keepID uuid.UUID) ([]*models.JobWorkflowInstance, error) {
	exec := dbExecutor(r.db)
	if tx != nil {
		exec = tx
	}
	const q = `
		UPDATE job_workflow_instances
		SET state = 'superseded',
		    version = version + 1,
		    cancelled_at = NOW(),
		    updated_at = NOW()
		WHERE job_id = $1
		  AND id <> $2
		  AND state = 'awaiting_hire'
		RETURNING id, job_id, bid_id, conversation_id, poster_id, worker_id, state, version,
			completion_summary, started_at, completion_requested_at, happy_code_issued_at,
			completed_at, cancelled_at, cancellation_requested_at, cancellation_requested_by,
			cancellation_reason, created_at, updated_at
	`
	var out []*models.JobWorkflowInstance
	if err := exec.SelectContext(ctx, &out, q, jobID, keepID); err != nil {
		return nil, fmt.Errorf("supersede other accepted workflows: %w", err)
	}
	return out, nil
}

func (r *WorkflowRepository) ActiveByConversationAndViewer(conversationID uuid.UUID, viewerID uuid.UUID, workflows []*models.JobWorkflowInstance) []*models.JobWorkflowInstance {
	out := make([]*models.JobWorkflowInstance, 0, len(workflows))
	viewer := strings.TrimSpace(viewerID.String())
	for _, wf := range workflows {
		if wf == nil || wf.ConversationID != conversationID {
			continue
		}
		if viewer == wf.PosterID.String() || viewer == wf.WorkerID.String() {
			out = append(out, wf)
		}
	}
	return out
}

func nullTime(t time.Time) sql.NullTime {
	if t.IsZero() {
		return sql.NullTime{}
	}
	return sql.NullTime{Time: t, Valid: true}
}
