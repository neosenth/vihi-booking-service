package repository

import (
	"context"
	"fmt"
	"time"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/jmoiron/sqlx"
)

// QuotaRepository handles quote quota database operations
type QuotaRepository struct {
	db *sqlx.DB
}

// NewQuotaRepository creates a new quota repository
func NewQuotaRepository(db *sqlx.DB) *QuotaRepository {
	return &QuotaRepository{db: db}
}

// GetOrCreate retrieves the quota for today, creating it if needed (UPSERT)
func (r *QuotaRepository) GetOrCreate(ctx context.Context, identityKey string, defaultLimit int) (*models.QuoteQuota, error) {
	today := time.Now().UTC().Truncate(24 * time.Hour)

	query := `
		INSERT INTO quote_quotas (identity_key, quota_date, daily_limit, used_count)
		VALUES ($1, $2, $3, 0)
		ON CONFLICT (identity_key, quota_date) DO NOTHING
		RETURNING identity_key, quota_date, daily_limit, used_count`

	quota := &models.QuoteQuota{}
	err := r.db.QueryRowxContext(ctx, query, identityKey, today, defaultLimit).StructScan(quota)
	if err != nil {
		// Row already existed, fetch it
		getQ := `SELECT identity_key, quota_date, daily_limit, used_count FROM quote_quotas WHERE identity_key = $1 AND quota_date = $2`
		if err := r.db.GetContext(ctx, quota, getQ, identityKey, today); err != nil {
			return nil, fmt.Errorf("get quote quota: %w", err)
		}
	}
	return quota, nil
}

// IncrementUsed atomically increments used_count. Returns error if quota is exhausted.
func (r *QuotaRepository) IncrementUsed(ctx context.Context, identityKey string) error {
	today := time.Now().UTC().Truncate(24 * time.Hour)

	result, err := r.db.ExecContext(ctx, `
		UPDATE quote_quotas SET used_count = used_count + 1
		WHERE identity_key = $1 AND quota_date = $2 AND used_count < daily_limit`,
		identityKey, today)
	if err != nil {
		return fmt.Errorf("increment quota: %w", err)
	}
	rows, _ := result.RowsAffected()
	if rows == 0 {
		return fmt.Errorf("quota exhausted")
	}
	return nil
}

// IncrementUsedTx atomically increments used_count within a transaction
func (r *QuotaRepository) IncrementUsedTx(ctx context.Context, tx *sqlx.Tx, identityKey string) error {
	today := time.Now().UTC().Truncate(24 * time.Hour)

	result, err := tx.ExecContext(ctx, `
		UPDATE quote_quotas SET used_count = used_count + 1
		WHERE identity_key = $1 AND quota_date = $2 AND used_count < daily_limit`,
		identityKey, today)
	if err != nil {
		return fmt.Errorf("increment quota tx: %w", err)
	}
	rows, _ := result.RowsAffected()
	if rows == 0 {
		return fmt.Errorf("quota exhausted")
	}
	return nil
}

// DecrementUsed decrements used_count (for refunds on rejection/withdrawal)
func (r *QuotaRepository) DecrementUsed(ctx context.Context, identityKey string, quotaDate time.Time) error {
	_, err := r.db.ExecContext(ctx, `
		UPDATE quote_quotas SET used_count = GREATEST(used_count - 1, 0)
		WHERE identity_key = $1 AND quota_date = $2`,
		identityKey, quotaDate.Truncate(24*time.Hour))
	if err != nil {
		return fmt.Errorf("decrement quota: %w", err)
	}
	return nil
}
