package repository

import (
	"context"
	"database/sql"
	"fmt"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// CancellationRepository handles cancellation_records database operations
type CancellationRepository struct {
	db *sqlx.DB
}

// NewCancellationRepository creates a new cancellation repository
func NewCancellationRepository(db *sqlx.DB) *CancellationRepository {
	return &CancellationRepository{db: db}
}

// Create inserts a new cancellation record.
func (r *CancellationRepository) Create(ctx context.Context, record *models.CancellationRecord) (*models.CancellationRecord, error) {
	return r.create(ctx, r.db, record)
}

func (r *CancellationRepository) CreateTx(ctx context.Context, tx *sqlx.Tx, record *models.CancellationRecord) (*models.CancellationRecord, error) {
	return r.create(ctx, tx, record)
}

func (r *CancellationRepository) create(ctx context.Context, exec dbExecutor, record *models.CancellationRecord) (*models.CancellationRecord, error) {
	query := `
		INSERT INTO cancellation_records (gig_id, user_id, role, reason)
		VALUES ($1, $2, $3, $4)
		RETURNING id, gig_id, user_id, role, reason, created_at`

	created := &models.CancellationRecord{}
	err := exec.QueryRowxContext(ctx, query,
		record.GigID, record.UserID, record.Role, record.Reason,
	).StructScan(created)
	if err != nil {
		return nil, fmt.Errorf("create cancellation record: %w", err)
	}
	return created, nil
}

// CountByUserID returns the total number of cancellations for a user.
func (r *CancellationRepository) CountByUserID(ctx context.Context, userID uuid.UUID) (int, error) {
	var count int
	err := r.db.GetContext(ctx, &count,
		`SELECT COUNT(*) FROM cancellation_records WHERE user_id = $1`, userID)
	if err != nil && err != sql.ErrNoRows {
		return 0, fmt.Errorf("count cancellation records: %w", err)
	}
	return count, nil
}
