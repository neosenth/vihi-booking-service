package repository

import (
	"context"
	"database/sql"
	"fmt"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// QuoteRepository handles quote database operations
type QuoteRepository struct {
	db *sqlx.DB
}

// NewQuoteRepository creates a new quote repository
func NewQuoteRepository(db *sqlx.DB) *QuoteRepository {
	return &QuoteRepository{db: db}
}

func (r *QuoteRepository) DB() *sqlx.DB {
	return r.db
}

// Create inserts a new quote (use within a transaction via CreateTx)
func (r *QuoteRepository) Create(ctx context.Context, quote *models.Quote) (*models.Quote, error) {
	query := `
		INSERT INTO quotes (gig_id, quoter_id, amount, currency, pitch, start_date, completion_date, status)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING id, gig_id, quoter_id, amount, currency, pitch, start_date, completion_date,
			status, conversation_id, created_at, updated_at`

	created := &models.Quote{}
	err := r.db.QueryRowxContext(ctx, query,
		quote.GigID, quote.QuoterID, quote.Amount, quote.Currency, quote.Pitch,
		quote.StartDate, quote.CompletionDate, quote.Status,
	).StructScan(created)
	if err != nil {
		return nil, fmt.Errorf("create quote: %w", err)
	}
	return created, nil
}

// CreateTx inserts a new quote within a transaction
func (r *QuoteRepository) CreateTx(ctx context.Context, tx *sqlx.Tx, quote *models.Quote) (*models.Quote, error) {
	query := `
		INSERT INTO quotes (gig_id, quoter_id, amount, currency, pitch, start_date, completion_date, status)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING id, gig_id, quoter_id, amount, currency, pitch, start_date, completion_date,
			status, conversation_id, created_at, updated_at`

	created := &models.Quote{}
	err := tx.QueryRowxContext(ctx, query,
		quote.GigID, quote.QuoterID, quote.Amount, quote.Currency, quote.Pitch,
		quote.StartDate, quote.CompletionDate, quote.Status,
	).StructScan(created)
	if err != nil {
		return nil, fmt.Errorf("create quote tx: %w", err)
	}
	return created, nil
}

// GetByID retrieves a quote by ID
func (r *QuoteRepository) GetByID(ctx context.Context, id uuid.UUID) (*models.Quote, error) {
	query := `
		SELECT id, gig_id, quoter_id, amount, currency, pitch, start_date, completion_date,
			status, conversation_id, created_at, updated_at
		FROM quotes WHERE id = $1`

	quote := &models.Quote{}
	if err := r.db.GetContext(ctx, quote, query, id); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get quote by id: %w", err)
	}
	return quote, nil
}

// BatchGetByIDs retrieves quotes by multiple quote IDs.
func (r *QuoteRepository) BatchGetByIDs(ctx context.Context, quoteIDs []uuid.UUID) (map[uuid.UUID]*models.Quote, error) {
	if len(quoteIDs) == 0 {
		return make(map[uuid.UUID]*models.Quote), nil
	}

	query, args, err := sqlx.In(`
		SELECT id, gig_id, quoter_id, amount, currency, pitch, start_date, completion_date,
			status, conversation_id, created_at, updated_at
		FROM quotes WHERE id IN (?)`, quoteIDs)
	if err != nil {
		return nil, fmt.Errorf("batch get quotes by ids: %w", err)
	}
	query = r.db.Rebind(query)

	var quotes []*models.Quote
	if err := r.db.SelectContext(ctx, &quotes, query, args...); err != nil {
		return nil, fmt.Errorf("batch get quotes: %w", err)
	}

	result := make(map[uuid.UUID]*models.Quote, len(quotes))
	for _, quote := range quotes {
		result[quote.ID] = quote
	}
	return result, nil
}

// ExistsByGigAndQuoter checks if a user already quote on a gig
func (r *QuoteRepository) ExistsByGigAndQuoter(ctx context.Context, gigID, quoterID uuid.UUID) (bool, error) {
	var exists bool
	err := r.db.GetContext(ctx, &exists, `SELECT EXISTS(SELECT 1 FROM quotes WHERE gig_id = $1 AND quoter_id = $2)`, gigID, quoterID)
	return exists, err
}

// GetByGigAndQuoter retrieves a quoter's quote for a specific gig.
func (r *QuoteRepository) GetByGigAndQuoter(ctx context.Context, gigID, quoterID uuid.UUID) (*models.Quote, error) {
	query := `
		SELECT id, gig_id, quoter_id, amount, currency, pitch, start_date, completion_date,
			status, conversation_id, created_at, updated_at
		FROM quotes WHERE gig_id = $1 AND quoter_id = $2`

	quote := &models.Quote{}
	if err := r.db.GetContext(ctx, quote, query, gigID, quoterID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get quote by gig and quoter: %w", err)
	}
	return quote, nil
}

// BatchGetQuoteIDByGigsAndQuoter returns existing quote IDs for a quoter keyed by gig ID.
func (r *QuoteRepository) BatchGetQuoteIDByGigsAndQuoter(ctx context.Context, gigIDs []uuid.UUID, quoterID uuid.UUID) (map[uuid.UUID]uuid.UUID, error) {
	if len(gigIDs) == 0 || quoterID == uuid.Nil {
		return map[uuid.UUID]uuid.UUID{}, nil
	}

	query, args, err := sqlx.In(
		`SELECT gig_id, id FROM quotes WHERE quoter_id = ? AND gig_id IN (?)`,
		quoterID,
		gigIDs,
	)
	if err != nil {
		return nil, fmt.Errorf("build batch quote-state query: %w", err)
	}
	query = r.db.Rebind(query)

	type row struct {
		GigID   uuid.UUID `db:"gig_id"`
		QuoteID uuid.UUID `db:"id"`
	}
	var rows []row
	if err := r.db.SelectContext(ctx, &rows, query, args...); err != nil {
		return nil, fmt.Errorf("batch get quote states: %w", err)
	}

	out := make(map[uuid.UUID]uuid.UUID, len(rows))
	for _, r := range rows {
		out[r.GigID] = r.QuoteID
	}
	return out, nil
}

// UpdateStatus updates a quote's status
func (r *QuoteRepository) UpdateStatus(ctx context.Context, id uuid.UUID, status string) error {
	result, err := r.db.ExecContext(ctx, `UPDATE quotes SET status = $2 WHERE id = $1`, id, status)
	if err != nil {
		return fmt.Errorf("update quote status: %w", err)
	}
	rows, _ := result.RowsAffected()
	if rows == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func (r *QuoteRepository) UpdateStatusTx(ctx context.Context, tx *sqlx.Tx, id uuid.UUID, status string) error {
	result, err := tx.ExecContext(ctx, `UPDATE quotes SET status = $2 WHERE id = $1`, id, status)
	if err != nil {
		return fmt.Errorf("update quote status tx: %w", err)
	}
	if rowsAffected(result) == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// SetConversationID sets the conversation_id on an accepted quote
func (r *QuoteRepository) SetConversationID(ctx context.Context, quoteID, conversationID uuid.UUID) error {
	_, err := r.db.ExecContext(ctx, `UPDATE quotes SET conversation_id = $2, status = 'accepted' WHERE id = $1`, quoteID, conversationID)
	return err
}

func (r *QuoteRepository) SetConversationIDTx(ctx context.Context, tx *sqlx.Tx, quoteID, conversationID uuid.UUID) error {
	result, err := tx.ExecContext(ctx, `UPDATE quotes SET conversation_id = $2, status = 'accepted' WHERE id = $1 AND status = 'pending'`, quoteID, conversationID)
	if err != nil {
		return fmt.Errorf("set quote conversation tx: %w", err)
	}
	if rowsAffected(result) == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// SetHired marks a quote as hired
func (r *QuoteRepository) SetHired(ctx context.Context, quoteID uuid.UUID) error {
	_, err := r.db.ExecContext(ctx, `UPDATE quotes SET status = 'hired' WHERE id = $1 AND status = 'accepted'`, quoteID)
	return err
}

func (r *QuoteRepository) SetHiredTx(ctx context.Context, tx *sqlx.Tx, quoteID uuid.UUID) error {
	result, err := tx.ExecContext(ctx, `UPDATE quotes SET status = 'hired' WHERE id = $1 AND status = 'accepted'`, quoteID)
	if err != nil {
		return fmt.Errorf("set quote hired tx: %w", err)
	}
	if rowsAffected(result) == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// RejectAllPendingAndAccepted rejects all non-hired quotes for a gig (auto-reject on hire).
// Returns info about each rejected quote for quota refund.
func (r *QuoteRepository) RejectAllPendingAndAccepted(ctx context.Context, gigID uuid.UUID, exceptQuoteID uuid.UUID) ([]models.RejectedQuoteInfo, error) {
	query := `
		UPDATE quotes SET status = 'rejected'
		WHERE gig_id = $1 AND id != $2 AND status IN ('pending', 'accepted')
		RETURNING id, quoter_id, created_at, status`

	var rejected []models.RejectedQuoteInfo
	if err := r.db.SelectContext(ctx, &rejected, query, gigID, exceptQuoteID); err != nil {
		return nil, fmt.Errorf("reject all pending/accepted quotes: %w", err)
	}
	return rejected, nil
}

func (r *QuoteRepository) RejectAllPendingAndAcceptedTx(ctx context.Context, tx *sqlx.Tx, gigID uuid.UUID, exceptQuoteID uuid.UUID) ([]models.RejectedQuoteInfo, error) {
	query := `
		WITH to_reject AS (
			SELECT id, quoter_id, created_at, status
			FROM quotes
			WHERE gig_id = $1 AND id != $2 AND status IN ('pending', 'accepted')
			FOR UPDATE
		)
		UPDATE quotes b
		SET status = 'rejected'
		FROM to_reject t
		WHERE b.id = t.id
		RETURNING t.id, t.quoter_id, t.created_at, t.status
	`
	var rejected []models.RejectedQuoteInfo
	if err := tx.SelectContext(ctx, &rejected, query, gigID, exceptQuoteID); err != nil {
		return nil, fmt.Errorf("reject all pending/accepted quotes tx: %w", err)
	}
	return rejected, nil
}

// ListByGigID lists quotes for a gig with optional status filter
func (r *QuoteRepository) ListByGigID(ctx context.Context, gigID uuid.UUID, status string, page, pageSize int) ([]*models.Quote, int64, error) {
	var countArgs []interface{}
	countArgs = append(countArgs, gigID)
	countQ := `SELECT COUNT(*) FROM quotes WHERE gig_id = $1`
	dataQ := `
		SELECT id, gig_id, quoter_id, amount, currency, pitch, start_date, completion_date,
			status, conversation_id, created_at, updated_at
		FROM quotes WHERE gig_id = $1`

	if status != "" {
		countQ += ` AND status = $2`
		dataQ += ` AND status = $2`
		countArgs = append(countArgs, status)
	}

	var total int64
	if err := r.db.GetContext(ctx, &total, countQ, countArgs...); err != nil {
		return nil, 0, fmt.Errorf("count gig quotes: %w", err)
	}

	dataQ += fmt.Sprintf(` ORDER BY created_at DESC LIMIT $%d OFFSET $%d`, len(countArgs)+1, len(countArgs)+2)
	dataArgs := append(countArgs, pageSize, (page-1)*pageSize)

	var quotes []*models.Quote
	if err := r.db.SelectContext(ctx, &quotes, dataQ, dataArgs...); err != nil {
		return nil, 0, fmt.Errorf("list gig quotes: %w", err)
	}
	return quotes, total, nil
}

// ListByConversationID lists quotes for a conversation with status in accepted or hired.
// Used for chat gig ribbon: one quote per gig per conversation.
// Limited to 50 to prevent unbounded result sets.
const maxQuotesPerConversation = 50

func (r *QuoteRepository) ListByConversationID(ctx context.Context, conversationID uuid.UUID) ([]*models.Quote, error) {
	query := `
		SELECT id, gig_id, quoter_id, amount, currency, pitch, start_date, completion_date,
			status, conversation_id, created_at, updated_at
		FROM quotes
		WHERE conversation_id = $1 AND status IN ('accepted', 'hired')
		ORDER BY created_at DESC
		LIMIT $2`
	var quotes []*models.Quote
	if err := r.db.SelectContext(ctx, &quotes, query, conversationID, maxQuotesPerConversation); err != nil {
		return nil, fmt.Errorf("list quotes by conversation: %w", err)
	}
	return quotes, nil
}

// ListByQuoterID lists quotes placed by a user with optional status filter
func (r *QuoteRepository) ListByQuoterID(ctx context.Context, quoterID uuid.UUID, status string, page, pageSize int) ([]*models.Quote, int64, error) {
	var countArgs []interface{}
	countArgs = append(countArgs, quoterID)
	countQ := `SELECT COUNT(*) FROM quotes WHERE quoter_id = $1`
	dataQ := `
		SELECT id, gig_id, quoter_id, amount, currency, pitch, start_date, completion_date,
			status, conversation_id, created_at, updated_at
		FROM quotes WHERE quoter_id = $1`

	if status != "" {
		countQ += ` AND status = $2`
		dataQ += ` AND status = $2`
		countArgs = append(countArgs, status)
	}

	var total int64
	if err := r.db.GetContext(ctx, &total, countQ, countArgs...); err != nil {
		return nil, 0, fmt.Errorf("count quoter quotes: %w", err)
	}

	dataQ += fmt.Sprintf(` ORDER BY created_at DESC LIMIT $%d OFFSET $%d`, len(countArgs)+1, len(countArgs)+2)
	dataArgs := append(countArgs, pageSize, (page-1)*pageSize)

	var quotes []*models.Quote
	if err := r.db.SelectContext(ctx, &quotes, dataQ, dataArgs...); err != nil {
		return nil, 0, fmt.Errorf("list quoter quotes: %w", err)
	}
	return quotes, total, nil
}

// ListReceivedQuoteGigSummaries lists poster-owned gigs with received quotes.
// The returned state is derived at the gig level: accepted wins over pending,
// and rejected applies only when no active quote remains.
func (r *QuoteRepository) ListReceivedQuoteGigSummaries(
	ctx context.Context,
	clientID uuid.UUID,
	state string,
	page,
	pageSize int,
) ([]*models.ReceivedQuoteGigSummary, int64, int64, int64, error) {
	const baseCTE = `
		WITH active_quote_rollups AS (
			SELECT
				g.id AS gig_id,
				g.content_id AS content_id,
				g.title AS gig_title,
				g.title_locale AS gig_title_locale,
				g.currency AS gig_currency,
				COUNT(*)::int AS active_quote_count,
				MAX(q.created_at) AS latest_quote_at,
				BOOL_OR(q.status IN ('accepted', 'hired')) AS has_accepted,
				BOOL_OR(q.status = 'pending') AS has_pending,
				BOOL_OR(q.status = 'rejected') AS has_rejected
			FROM gigs g
			JOIN quotes q ON q.gig_id = g.id
			WHERE g.client_id = $1
			  AND q.status IN ('pending', 'accepted', 'hired', 'rejected')
			GROUP BY g.id, g.content_id, g.title, g.title_locale, g.currency
		),
		best_quotes AS (
			SELECT DISTINCT ON (q.gig_id)
				q.gig_id,
				q.amount AS best_quote_amount,
				COALESCE(NULLIF(q.currency, ''), a.gig_currency) AS currency
			FROM quotes q
			JOIN active_quote_rollups a ON a.gig_id = q.gig_id
			WHERE q.status IN ('pending', 'accepted', 'hired', 'rejected')
			ORDER BY q.gig_id, q.amount ASC, q.created_at DESC, q.id DESC
		),
		received_quote_gigs AS (
			SELECT
				a.gig_id,
				a.content_id,
				a.gig_title,
				a.gig_title_locale,
				CASE
					WHEN a.has_accepted THEN 'accepted'
					WHEN a.has_pending THEN 'pending'
					WHEN a.has_rejected THEN 'rejected'
					ELSE 'pending'
				END AS received_state,
				a.active_quote_count,
				b.best_quote_amount,
				b.currency,
				a.latest_quote_at
			FROM active_quote_rollups a
			JOIN best_quotes b ON b.gig_id = a.gig_id
		)
	`

	whereClause := ""
	countArgs := []interface{}{clientID}
	if state != "" {
		whereClause = ` WHERE received_state = $2`
		countArgs = append(countArgs, state)
	}

	var total int64
	countQuery := baseCTE + `SELECT COUNT(*) FROM received_quote_gigs` + whereClause
	if err := r.db.GetContext(ctx, &total, countQuery, countArgs...); err != nil {
		return nil, 0, 0, 0, fmt.Errorf("count received quote gig summaries: %w", err)
	}

	var totalGigCount int64
	totalGigQuery := baseCTE + `SELECT COUNT(*) FROM received_quote_gigs`
	if err := r.db.GetContext(ctx, &totalGigCount, totalGigQuery, clientID); err != nil {
		return nil, 0, 0, 0, fmt.Errorf("count total received quote gig summaries: %w", err)
	}

	var pendingGigCount int64
	pendingQuery := baseCTE + `SELECT COUNT(*) FROM received_quote_gigs WHERE received_state = 'pending'`
	if err := r.db.GetContext(ctx, &pendingGigCount, pendingQuery, clientID); err != nil {
		return nil, 0, 0, 0, fmt.Errorf("count pending received quote gig summaries: %w", err)
	}

	dataArgs := append([]interface{}{}, countArgs...)
	limitPosition := len(dataArgs) + 1
	offsetPosition := len(dataArgs) + 2
	dataArgs = append(dataArgs, pageSize, (page-1)*pageSize)

	dataQuery := baseCTE + `
		SELECT
			gig_id,
			content_id,
			gig_title,
			gig_title_locale,
			received_state,
			active_quote_count,
			best_quote_amount,
			currency,
			latest_quote_at
		FROM received_quote_gigs` + whereClause + fmt.Sprintf(`
		ORDER BY
			CASE
				WHEN received_state = 'pending' THEN 0
				WHEN received_state = 'accepted' THEN 1
				ELSE 2
			END,
			latest_quote_at DESC,
			gig_id ASC
		LIMIT $%d OFFSET $%d`, limitPosition, offsetPosition)

	var summaries []*models.ReceivedQuoteGigSummary
	if err := r.db.SelectContext(ctx, &summaries, dataQuery, dataArgs...); err != nil {
		return nil, 0, 0, 0, fmt.Errorf("list received quote gig summaries: %w", err)
	}

	return summaries, total, totalGigCount, pendingGigCount, nil
}

// BeginTx starts a new database transaction
func (r *QuoteRepository) BeginTx(ctx context.Context) (*sqlx.Tx, error) {
	return r.db.BeginTxx(ctx, nil)
}
