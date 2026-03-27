package repository

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"git.xsenth.com/neosenth/vihi-job-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

type OrderRepository struct {
	db *sqlx.DB
}

func NewOrderRepository(db *sqlx.DB) *OrderRepository {
	return &OrderRepository{db: db}
}

func (r *OrderRepository) Create(ctx context.Context, order *models.JobOrder) (*models.JobOrder, error) {
	const q = `
		INSERT INTO job_orders (
			job_id, poster_id, worker_id, hired_bid_id,
			estimated_price, accepted_price, currency, status
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING id, job_id, poster_id, worker_id, hired_bid_id,
			estimated_price, accepted_price, currency, status,
			worker_acknowledged_at, happy_code, happy_code_issued_at, happy_code_last_sent_at,
			created_at, updated_at, closed_at`
	out := &models.JobOrder{}
	if err := r.db.QueryRowxContext(
		ctx, q,
		order.JobID, order.PosterID, order.WorkerID, order.HiredBidID,
		order.EstimatedPrice, order.AcceptedPrice, order.Currency, order.Status,
	).StructScan(out); err != nil {
		return nil, fmt.Errorf("create job order: %w", err)
	}
	return out, nil
}

func (r *OrderRepository) GetByJobID(ctx context.Context, jobID uuid.UUID) (*models.JobOrder, error) {
	const q = `
		SELECT id, job_id, poster_id, worker_id, hired_bid_id,
			estimated_price, accepted_price, currency, status,
			worker_acknowledged_at, happy_code, happy_code_issued_at, happy_code_last_sent_at,
			created_at, updated_at, closed_at
		FROM job_orders WHERE job_id = $1`
	out := &models.JobOrder{}
	if err := r.db.GetContext(ctx, out, q, jobID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get order by job id: %w", err)
	}
	return out, nil
}

func (r *OrderRepository) HasActiveOrderBetweenUsers(ctx context.Context, userA, userB uuid.UUID) (bool, error) {
	const q = `
		SELECT EXISTS(
			SELECT 1
			FROM job_orders
			WHERE status = $3
			  AND (
				(poster_id = $1 AND worker_id = $2)
				OR
				(poster_id = $2 AND worker_id = $1)
			  )
		)
	`
	var exists bool
	if err := r.db.GetContext(ctx, &exists, q, userA, userB, models.OrderStatusActive); err != nil {
		return false, fmt.Errorf("has active order between users: %w", err)
	}
	return exists, nil
}

// BatchGetByJobIDs retrieves orders by multiple job IDs (for ListActiveJobsForConversation).
func (r *OrderRepository) BatchGetByJobIDs(ctx context.Context, jobIDs []uuid.UUID) (map[uuid.UUID]*models.JobOrder, error) {
	if len(jobIDs) == 0 {
		return make(map[uuid.UUID]*models.JobOrder), nil
	}
	query, args, err := sqlx.In(`
		SELECT id, job_id, poster_id, worker_id, hired_bid_id,
			estimated_price, accepted_price, currency, status,
			worker_acknowledged_at, happy_code, happy_code_issued_at, happy_code_last_sent_at,
			created_at, updated_at, closed_at
		FROM job_orders WHERE job_id IN (?)`, jobIDs)
	if err != nil {
		return nil, fmt.Errorf("batch get orders: %w", err)
	}
	query = r.db.Rebind(query)
	var orders []*models.JobOrder
	if err := r.db.SelectContext(ctx, &orders, query, args...); err != nil {
		return nil, fmt.Errorf("batch get orders: %w", err)
	}
	result := make(map[uuid.UUID]*models.JobOrder, len(orders))
	for _, o := range orders {
		result[o.JobID] = o
	}
	return result, nil
}

func (r *OrderRepository) ListByUser(ctx context.Context, userID uuid.UUID, status string, page, pageSize int) ([]*models.JobOrder, int64, error) {
	countArgs := []interface{}{userID}
	countQ := `SELECT COUNT(*) FROM job_orders WHERE (poster_id = $1 OR worker_id = $1)`
	dataQ := `
		SELECT id, job_id, poster_id, worker_id, hired_bid_id,
			estimated_price, accepted_price, currency, status,
			worker_acknowledged_at, happy_code, happy_code_issued_at, happy_code_last_sent_at,
			created_at, updated_at, closed_at
		FROM job_orders WHERE (poster_id = $1 OR worker_id = $1)`

	if status != "" {
		countQ += ` AND status = $2`
		dataQ += ` AND status = $2`
		countArgs = append(countArgs, status)
	}

	var total int64
	if err := r.db.GetContext(ctx, &total, countQ, countArgs...); err != nil {
		return nil, 0, fmt.Errorf("count user orders: %w", err)
	}

	dataQ += fmt.Sprintf(` ORDER BY created_at DESC LIMIT $%d OFFSET $%d`, len(countArgs)+1, len(countArgs)+2)
	dataArgs := append(countArgs, pageSize, (page-1)*pageSize)

	var out []*models.JobOrder
	if err := r.db.SelectContext(ctx, &out, dataQ, dataArgs...); err != nil {
		return nil, 0, fmt.Errorf("list user orders: %w", err)
	}
	return out, total, nil
}

func (r *OrderRepository) UpsertActiveByJob(ctx context.Context, order *models.JobOrder) (*models.JobOrder, error) {
	const q = `
		INSERT INTO job_orders (
			job_id, poster_id, worker_id, hired_bid_id,
			estimated_price, accepted_price, currency, status
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (job_id) DO UPDATE SET
			poster_id = EXCLUDED.poster_id,
			worker_id = EXCLUDED.worker_id,
			hired_bid_id = EXCLUDED.hired_bid_id,
			estimated_price = EXCLUDED.estimated_price,
			accepted_price = EXCLUDED.accepted_price,
			currency = EXCLUDED.currency,
			status = EXCLUDED.status,
			closed_at = NULL
		RETURNING id, job_id, poster_id, worker_id, hired_bid_id,
			estimated_price, accepted_price, currency, status,
			worker_acknowledged_at, happy_code, happy_code_issued_at, happy_code_last_sent_at,
			created_at, updated_at, closed_at`
	out := &models.JobOrder{}
	if err := r.db.QueryRowxContext(
		ctx, q,
		order.JobID, order.PosterID, order.WorkerID, order.HiredBidID,
		order.EstimatedPrice, order.AcceptedPrice, order.Currency, order.Status,
	).StructScan(out); err != nil {
		return nil, fmt.Errorf("upsert active order: %w", err)
	}
	return out, nil
}

func (r *OrderRepository) UpsertActiveByJobTx(ctx context.Context, tx *sqlx.Tx, order *models.JobOrder) (*models.JobOrder, error) {
	const q = `
		INSERT INTO job_orders (
			job_id, poster_id, worker_id, hired_bid_id,
			estimated_price, accepted_price, currency, status
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (job_id) DO UPDATE SET
			poster_id = EXCLUDED.poster_id,
			worker_id = EXCLUDED.worker_id,
			hired_bid_id = EXCLUDED.hired_bid_id,
			estimated_price = EXCLUDED.estimated_price,
			accepted_price = EXCLUDED.accepted_price,
			currency = EXCLUDED.currency,
			status = EXCLUDED.status,
			closed_at = NULL
		RETURNING id, job_id, poster_id, worker_id, hired_bid_id,
			estimated_price, accepted_price, currency, status,
			worker_acknowledged_at, happy_code, happy_code_issued_at, happy_code_last_sent_at,
			created_at, updated_at, closed_at`
	out := &models.JobOrder{}
	if err := tx.QueryRowxContext(
		ctx, q,
		order.JobID, order.PosterID, order.WorkerID, order.HiredBidID,
		order.EstimatedPrice, order.AcceptedPrice, order.Currency, order.Status,
	).StructScan(out); err != nil {
		return nil, fmt.Errorf("upsert active order tx: %w", err)
	}
	return out, nil
}

func (r *OrderRepository) CloseByJobID(ctx context.Context, jobID uuid.UUID, status string) error {
	_, err := r.db.ExecContext(
		ctx,
		`UPDATE job_orders SET status = $2, closed_at = NOW() WHERE job_id = $1`,
		jobID,
		status,
	)
	if err != nil {
		return fmt.Errorf("close order: %w", err)
	}
	return nil
}

func (r *OrderRepository) CloseByJobIDTx(ctx context.Context, tx *sqlx.Tx, jobID uuid.UUID, status string) error {
	if _, err := tx.ExecContext(
		ctx,
		`UPDATE job_orders SET status = $2, closed_at = NOW(), updated_at = NOW() WHERE job_id = $1`,
		jobID,
		status,
	); err != nil {
		return fmt.Errorf("close order tx: %w", err)
	}
	return nil
}

func (r *OrderRepository) MarkWorkerAcknowledgedTx(ctx context.Context, tx *sqlx.Tx, jobID uuid.UUID) error {
	if _, err := tx.ExecContext(ctx, `
		UPDATE job_orders
		SET worker_acknowledged_at = COALESCE(worker_acknowledged_at, NOW()),
			updated_at = NOW()
		WHERE job_id = $1
	`, jobID); err != nil {
		return fmt.Errorf("mark worker acknowledged tx: %w", err)
	}
	return nil
}

func (r *OrderRepository) StoreHappyCodeTx(ctx context.Context, tx *sqlx.Tx, jobID uuid.UUID, code string, issuedAt time.Time) error {
	if _, err := tx.ExecContext(
		ctx,
		`UPDATE job_orders
		 SET happy_code = $2,
		     happy_code_issued_at = COALESCE(happy_code_issued_at, $3),
		     happy_code_last_sent_at = $3,
		     updated_at = NOW()
		 WHERE job_id = $1`,
		jobID,
		code,
		issuedAt.UTC(),
	); err != nil {
		return fmt.Errorf("store happy code tx: %w", err)
	}
	return nil
}

func (r *OrderRepository) TouchHappyCodeSentTx(ctx context.Context, tx *sqlx.Tx, jobID uuid.UUID, sentAt time.Time) error {
	if _, err := tx.ExecContext(
		ctx,
		`UPDATE job_orders
		 SET happy_code_last_sent_at = $2,
		     updated_at = NOW()
		 WHERE job_id = $1`,
		jobID,
		sentAt.UTC(),
	); err != nil {
		return fmt.Errorf("touch happy code sent tx: %w", err)
	}
	return nil
}

func (r *OrderRepository) CompleteByJobIDTx(ctx context.Context, tx *sqlx.Tx, jobID uuid.UUID) error {
	if _, err := tx.ExecContext(
		ctx,
		`UPDATE job_orders
		 SET status = $2,
		     closed_at = NOW(),
		     updated_at = NOW()
		 WHERE job_id = $1 AND status = $3`,
		jobID,
		models.OrderStatusCompleted,
		models.OrderStatusActive,
	); err != nil {
		return fmt.Errorf("complete order tx: %w", err)
	}
	return nil
}
