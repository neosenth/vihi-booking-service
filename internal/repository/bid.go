package repository

import (
	"context"
	"database/sql"
	"fmt"

	"git.xsenth.com/neosenth/vihi-job-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// BidRepository handles bid database operations
type BidRepository struct {
	db *sqlx.DB
}

// NewBidRepository creates a new bid repository
func NewBidRepository(db *sqlx.DB) *BidRepository {
	return &BidRepository{db: db}
}

func (r *BidRepository) DB() *sqlx.DB {
	return r.db
}

// Create inserts a new bid (use within a transaction via CreateTx)
func (r *BidRepository) Create(ctx context.Context, bid *models.Bid) (*models.Bid, error) {
	query := `
		INSERT INTO bids (job_id, bidder_id, amount, currency, pitch, start_date, completion_date, status)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING id, job_id, bidder_id, amount, currency, pitch, start_date, completion_date,
			status, conversation_id, created_at, updated_at`

	created := &models.Bid{}
	err := r.db.QueryRowxContext(ctx, query,
		bid.JobID, bid.BidderID, bid.Amount, bid.Currency, bid.Pitch,
		bid.StartDate, bid.CompletionDate, bid.Status,
	).StructScan(created)
	if err != nil {
		return nil, fmt.Errorf("create bid: %w", err)
	}
	return created, nil
}

// CreateTx inserts a new bid within a transaction
func (r *BidRepository) CreateTx(ctx context.Context, tx *sqlx.Tx, bid *models.Bid) (*models.Bid, error) {
	query := `
		INSERT INTO bids (job_id, bidder_id, amount, currency, pitch, start_date, completion_date, status)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING id, job_id, bidder_id, amount, currency, pitch, start_date, completion_date,
			status, conversation_id, created_at, updated_at`

	created := &models.Bid{}
	err := tx.QueryRowxContext(ctx, query,
		bid.JobID, bid.BidderID, bid.Amount, bid.Currency, bid.Pitch,
		bid.StartDate, bid.CompletionDate, bid.Status,
	).StructScan(created)
	if err != nil {
		return nil, fmt.Errorf("create bid tx: %w", err)
	}
	return created, nil
}

// GetByID retrieves a bid by ID
func (r *BidRepository) GetByID(ctx context.Context, id uuid.UUID) (*models.Bid, error) {
	query := `
		SELECT id, job_id, bidder_id, amount, currency, pitch, start_date, completion_date,
			status, conversation_id, created_at, updated_at
		FROM bids WHERE id = $1`

	bid := &models.Bid{}
	if err := r.db.GetContext(ctx, bid, query, id); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get bid by id: %w", err)
	}
	return bid, nil
}

// BatchGetByIDs retrieves bids by multiple bid IDs.
func (r *BidRepository) BatchGetByIDs(ctx context.Context, bidIDs []uuid.UUID) (map[uuid.UUID]*models.Bid, error) {
	if len(bidIDs) == 0 {
		return make(map[uuid.UUID]*models.Bid), nil
	}

	query, args, err := sqlx.In(`
		SELECT id, job_id, bidder_id, amount, currency, pitch, start_date, completion_date,
			status, conversation_id, created_at, updated_at
		FROM bids WHERE id IN (?)`, bidIDs)
	if err != nil {
		return nil, fmt.Errorf("batch get bids by ids: %w", err)
	}
	query = r.db.Rebind(query)

	var bids []*models.Bid
	if err := r.db.SelectContext(ctx, &bids, query, args...); err != nil {
		return nil, fmt.Errorf("batch get bids: %w", err)
	}

	result := make(map[uuid.UUID]*models.Bid, len(bids))
	for _, bid := range bids {
		result[bid.ID] = bid
	}
	return result, nil
}

// ExistsByJobAndBidder checks if a user already bid on a job
func (r *BidRepository) ExistsByJobAndBidder(ctx context.Context, jobID, bidderID uuid.UUID) (bool, error) {
	var exists bool
	err := r.db.GetContext(ctx, &exists, `SELECT EXISTS(SELECT 1 FROM bids WHERE job_id = $1 AND bidder_id = $2)`, jobID, bidderID)
	return exists, err
}

// GetByJobAndBidder retrieves a bidder's bid for a specific job.
func (r *BidRepository) GetByJobAndBidder(ctx context.Context, jobID, bidderID uuid.UUID) (*models.Bid, error) {
	query := `
		SELECT id, job_id, bidder_id, amount, currency, pitch, start_date, completion_date,
			status, conversation_id, created_at, updated_at
		FROM bids WHERE job_id = $1 AND bidder_id = $2`

	bid := &models.Bid{}
	if err := r.db.GetContext(ctx, bid, query, jobID, bidderID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get bid by job and bidder: %w", err)
	}
	return bid, nil
}

// BatchGetBidIDByJobsAndBidder returns existing bid IDs for a bidder keyed by job ID.
func (r *BidRepository) BatchGetBidIDByJobsAndBidder(ctx context.Context, jobIDs []uuid.UUID, bidderID uuid.UUID) (map[uuid.UUID]uuid.UUID, error) {
	if len(jobIDs) == 0 || bidderID == uuid.Nil {
		return map[uuid.UUID]uuid.UUID{}, nil
	}

	query, args, err := sqlx.In(
		`SELECT job_id, id FROM bids WHERE bidder_id = ? AND job_id IN (?)`,
		bidderID,
		jobIDs,
	)
	if err != nil {
		return nil, fmt.Errorf("build batch bid-state query: %w", err)
	}
	query = r.db.Rebind(query)

	type row struct {
		JobID uuid.UUID `db:"job_id"`
		BidID uuid.UUID `db:"id"`
	}
	var rows []row
	if err := r.db.SelectContext(ctx, &rows, query, args...); err != nil {
		return nil, fmt.Errorf("batch get bid states: %w", err)
	}

	out := make(map[uuid.UUID]uuid.UUID, len(rows))
	for _, r := range rows {
		out[r.JobID] = r.BidID
	}
	return out, nil
}

// UpdateStatus updates a bid's status
func (r *BidRepository) UpdateStatus(ctx context.Context, id uuid.UUID, status string) error {
	result, err := r.db.ExecContext(ctx, `UPDATE bids SET status = $2 WHERE id = $1`, id, status)
	if err != nil {
		return fmt.Errorf("update bid status: %w", err)
	}
	rows, _ := result.RowsAffected()
	if rows == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func (r *BidRepository) UpdateStatusTx(ctx context.Context, tx *sqlx.Tx, id uuid.UUID, status string) error {
	result, err := tx.ExecContext(ctx, `UPDATE bids SET status = $2 WHERE id = $1`, id, status)
	if err != nil {
		return fmt.Errorf("update bid status tx: %w", err)
	}
	if rowsAffected(result) == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// SetConversationID sets the conversation_id on an accepted bid
func (r *BidRepository) SetConversationID(ctx context.Context, bidID, conversationID uuid.UUID) error {
	_, err := r.db.ExecContext(ctx, `UPDATE bids SET conversation_id = $2, status = 'accepted' WHERE id = $1`, bidID, conversationID)
	return err
}

func (r *BidRepository) SetConversationIDTx(ctx context.Context, tx *sqlx.Tx, bidID, conversationID uuid.UUID) error {
	result, err := tx.ExecContext(ctx, `UPDATE bids SET conversation_id = $2, status = 'accepted' WHERE id = $1 AND status = 'pending'`, bidID, conversationID)
	if err != nil {
		return fmt.Errorf("set bid conversation tx: %w", err)
	}
	if rowsAffected(result) == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// SetHired marks a bid as hired
func (r *BidRepository) SetHired(ctx context.Context, bidID uuid.UUID) error {
	_, err := r.db.ExecContext(ctx, `UPDATE bids SET status = 'hired' WHERE id = $1 AND status = 'accepted'`, bidID)
	return err
}

func (r *BidRepository) SetHiredTx(ctx context.Context, tx *sqlx.Tx, bidID uuid.UUID) error {
	result, err := tx.ExecContext(ctx, `UPDATE bids SET status = 'hired' WHERE id = $1 AND status = 'accepted'`, bidID)
	if err != nil {
		return fmt.Errorf("set bid hired tx: %w", err)
	}
	if rowsAffected(result) == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// RejectAllPendingAndAccepted rejects all non-hired bids for a job (auto-reject on hire).
// Returns info about each rejected bid for quota refund.
func (r *BidRepository) RejectAllPendingAndAccepted(ctx context.Context, jobID uuid.UUID, exceptBidID uuid.UUID) ([]models.RejectedBidInfo, error) {
	query := `
		UPDATE bids SET status = 'rejected'
		WHERE job_id = $1 AND id != $2 AND status IN ('pending', 'accepted')
		RETURNING id, bidder_id, created_at, status`

	var rejected []models.RejectedBidInfo
	if err := r.db.SelectContext(ctx, &rejected, query, jobID, exceptBidID); err != nil {
		return nil, fmt.Errorf("reject all pending/accepted bids: %w", err)
	}
	return rejected, nil
}

func (r *BidRepository) RejectAllPendingAndAcceptedTx(ctx context.Context, tx *sqlx.Tx, jobID uuid.UUID, exceptBidID uuid.UUID) ([]models.RejectedBidInfo, error) {
	query := `
		WITH to_reject AS (
			SELECT id, bidder_id, created_at, status
			FROM bids
			WHERE job_id = $1 AND id != $2 AND status IN ('pending', 'accepted')
			FOR UPDATE
		)
		UPDATE bids b
		SET status = 'rejected'
		FROM to_reject t
		WHERE b.id = t.id
		RETURNING t.id, t.bidder_id, t.created_at, t.status
	`
	var rejected []models.RejectedBidInfo
	if err := tx.SelectContext(ctx, &rejected, query, jobID, exceptBidID); err != nil {
		return nil, fmt.Errorf("reject all pending/accepted bids tx: %w", err)
	}
	return rejected, nil
}

// ListByJobID lists bids for a job with optional status filter
func (r *BidRepository) ListByJobID(ctx context.Context, jobID uuid.UUID, status string, page, pageSize int) ([]*models.Bid, int64, error) {
	var countArgs []interface{}
	countArgs = append(countArgs, jobID)
	countQ := `SELECT COUNT(*) FROM bids WHERE job_id = $1`
	dataQ := `
		SELECT id, job_id, bidder_id, amount, currency, pitch, start_date, completion_date,
			status, conversation_id, created_at, updated_at
		FROM bids WHERE job_id = $1`

	if status != "" {
		countQ += ` AND status = $2`
		dataQ += ` AND status = $2`
		countArgs = append(countArgs, status)
	}

	var total int64
	if err := r.db.GetContext(ctx, &total, countQ, countArgs...); err != nil {
		return nil, 0, fmt.Errorf("count job bids: %w", err)
	}

	dataQ += fmt.Sprintf(` ORDER BY created_at DESC LIMIT $%d OFFSET $%d`, len(countArgs)+1, len(countArgs)+2)
	dataArgs := append(countArgs, pageSize, (page-1)*pageSize)

	var bids []*models.Bid
	if err := r.db.SelectContext(ctx, &bids, dataQ, dataArgs...); err != nil {
		return nil, 0, fmt.Errorf("list job bids: %w", err)
	}
	return bids, total, nil
}

// ListByConversationID lists bids for a conversation with status in accepted or hired.
// Used for chat job ribbon: one bid per job per conversation.
// Limited to 50 to prevent unbounded result sets.
const maxBidsPerConversation = 50

func (r *BidRepository) ListByConversationID(ctx context.Context, conversationID uuid.UUID) ([]*models.Bid, error) {
	query := `
		SELECT id, job_id, bidder_id, amount, currency, pitch, start_date, completion_date,
			status, conversation_id, created_at, updated_at
		FROM bids
		WHERE conversation_id = $1 AND status IN ('accepted', 'hired')
		ORDER BY created_at DESC
		LIMIT $2`
	var bids []*models.Bid
	if err := r.db.SelectContext(ctx, &bids, query, conversationID, maxBidsPerConversation); err != nil {
		return nil, fmt.Errorf("list bids by conversation: %w", err)
	}
	return bids, nil
}

// ListByBidderID lists bids placed by a user with optional status filter
func (r *BidRepository) ListByBidderID(ctx context.Context, bidderID uuid.UUID, status string, page, pageSize int) ([]*models.Bid, int64, error) {
	var countArgs []interface{}
	countArgs = append(countArgs, bidderID)
	countQ := `SELECT COUNT(*) FROM bids WHERE bidder_id = $1`
	dataQ := `
		SELECT id, job_id, bidder_id, amount, currency, pitch, start_date, completion_date,
			status, conversation_id, created_at, updated_at
		FROM bids WHERE bidder_id = $1`

	if status != "" {
		countQ += ` AND status = $2`
		dataQ += ` AND status = $2`
		countArgs = append(countArgs, status)
	}

	var total int64
	if err := r.db.GetContext(ctx, &total, countQ, countArgs...); err != nil {
		return nil, 0, fmt.Errorf("count bidder bids: %w", err)
	}

	dataQ += fmt.Sprintf(` ORDER BY created_at DESC LIMIT $%d OFFSET $%d`, len(countArgs)+1, len(countArgs)+2)
	dataArgs := append(countArgs, pageSize, (page-1)*pageSize)

	var bids []*models.Bid
	if err := r.db.SelectContext(ctx, &bids, dataQ, dataArgs...); err != nil {
		return nil, 0, fmt.Errorf("list bidder bids: %w", err)
	}
	return bids, total, nil
}

// BeginTx starts a new database transaction
func (r *BidRepository) BeginTx(ctx context.Context) (*sqlx.Tx, error) {
	return r.db.BeginTxx(ctx, nil)
}
