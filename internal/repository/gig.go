package repository

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

const gigSelectColumns = `id, content_id, client_id, title, description, title_locale, description_locale, gig_type, urgency,
	estimated_price, accepted_price, currency,
	location_lat, location_lng, location_name, estimated_duration,
	status, total_quote_count, accepted_quote_count, hired_quote_id, hired_user_id,
	created_at, updated_at, completed_at, cancelled_at`

// GigRepository handles gig database operations
type GigRepository struct {
	db *sqlx.DB
}

// NewGigRepository creates a new gig repository
func NewGigRepository(db *sqlx.DB) *GigRepository {
	return &GigRepository{db: db}
}

// Create inserts a new gig and returns the created gig
// UpdateAcceptedPriceTx records a renegotiated price agreed by both parties.
func (r *GigRepository) UpdateAcceptedPriceTx(ctx context.Context, tx *sqlx.Tx, gigID uuid.UUID, price int64) error {
	const q = `UPDATE gigs SET accepted_price = $2, updated_at = NOW() WHERE id = $1`
	if _, err := tx.ExecContext(ctx, q, gigID, price); err != nil {
		return fmt.Errorf("update accepted price: %w", err)
	}
	return nil
}

func (r *GigRepository) Create(ctx context.Context, gig *models.Gig) (*models.Gig, error) {
	return r.create(ctx, r.db, gig)
}

func (r *GigRepository) CreateTx(ctx context.Context, tx *sqlx.Tx, gig *models.Gig) (*models.Gig, error) {
	return r.create(ctx, tx, gig)
}

func (r *GigRepository) create(ctx context.Context, exec dbExecutor, gig *models.Gig) (*models.Gig, error) {
	query := `
		INSERT INTO gigs (
			content_id, client_id, title, description, title_locale, description_locale, gig_type, urgency,
			estimated_price, accepted_price, currency,
			location_lat, location_lng, location_name,
			location,
			estimated_duration,
			status
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7, $8,
			$9, $10, $11,
			$12, $13, $14,
			CASE WHEN $12::double precision IS NOT NULL AND $13::double precision IS NOT NULL
				THEN ST_SetSRID(ST_MakePoint($13::double precision, $12::double precision), 4326)::geometry
				ELSE NULL
			END,
			$15,
			$16
		)
		RETURNING ` + gigSelectColumns

	created := &models.Gig{}
	err := exec.QueryRowxContext(ctx, query,
		gig.ContentID, gig.ClientID, gig.Title, gig.Description, gig.TitleLocale, gig.DescriptionLocale, gig.GigType, gig.Urgency,
		gig.EstimatedPrice, gig.AcceptedPrice, gig.Currency,
		gig.LocationLat, gig.LocationLng, gig.LocationName,
		gig.EstimatedDuration,
		gig.Status,
	).StructScan(created)
	if err != nil {
		return nil, fmt.Errorf("create gig: %w", err)
	}
	return created, nil
}

// GetByID retrieves a gig by ID
func (r *GigRepository) GetByID(ctx context.Context, id uuid.UUID) (*models.Gig, error) {
	query := `SELECT ` + gigSelectColumns + ` FROM gigs WHERE id = $1`

	gig := &models.Gig{}
	if err := r.db.GetContext(ctx, gig, query, id); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get gig by id: %w", err)
	}
	return gig, nil
}

// GetByContentID retrieves a gig by content ID.
func (r *GigRepository) GetByContentID(ctx context.Context, contentID uuid.UUID) (*models.Gig, error) {
	query := `SELECT ` + gigSelectColumns + ` FROM gigs WHERE content_id = $1`

	gig := &models.Gig{}
	if err := r.db.GetContext(ctx, gig, query, contentID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get gig by content id: %w", err)
	}
	return gig, nil
}

// Update updates a gig's editable fields (only while status is OPEN)
func (r *GigRepository) Update(ctx context.Context, gig *models.Gig) (*models.Gig, error) {
	return r.update(ctx, r.db, gig)
}

func (r *GigRepository) UpdateTx(ctx context.Context, tx *sqlx.Tx, gig *models.Gig) (*models.Gig, error) {
	return r.update(ctx, tx, gig)
}

func (r *GigRepository) update(ctx context.Context, exec dbExecutor, gig *models.Gig) (*models.Gig, error) {
	query := `
		UPDATE gigs SET
			title = $2,
			description = $3,
			title_locale = COALESCE(NULLIF($4, ''), title_locale),
			description_locale = COALESCE(NULLIF($5, ''), description_locale),
			gig_type = $6,
			urgency = $7,
			estimated_price = $8,
			accepted_price = $9,
			currency = $10,
			location_lat = $11,
			location_lng = $12,
			location_name = $13,
			location = CASE WHEN $11::double precision IS NOT NULL AND $12::double precision IS NOT NULL
				THEN ST_SetSRID(ST_MakePoint($12::double precision, $11::double precision), 4326)::geometry
				ELSE NULL
			END,
			estimated_duration = $14
		WHERE id = $1 AND status = 'open'
		RETURNING ` + gigSelectColumns

	updated := &models.Gig{}
	err := exec.QueryRowxContext(ctx, query,
		gig.ID, gig.Title, gig.Description, gig.TitleLocale, gig.DescriptionLocale, gig.GigType, gig.Urgency,
		gig.EstimatedPrice, gig.AcceptedPrice, gig.Currency,
		gig.LocationLat, gig.LocationLng, gig.LocationName,
		gig.EstimatedDuration,
	).StructScan(updated)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("update gig: %w", err)
	}
	return updated, nil
}

// UpdateStatus updates a gig's status
func (r *GigRepository) UpdateStatus(ctx context.Context, id uuid.UUID, status string) error {
	return r.updateStatus(ctx, r.db, id, status)
}

func (r *GigRepository) UpdateStatusTx(ctx context.Context, tx *sqlx.Tx, id uuid.UUID, status string) error {
	return r.updateStatus(ctx, tx, id, status)
}

func (r *GigRepository) updateStatus(ctx context.Context, exec dbExecutor, id uuid.UUID, status string) error {
	var extraCols string
	switch status {
	case models.GigStatusCompleted:
		extraCols = ", completed_at = NOW()"
	case models.GigStatusCancelled:
		extraCols = ", cancelled_at = NOW()"
	}

	query := fmt.Sprintf("UPDATE gigs SET status = $2%s WHERE id = $1", extraCols)
	result, err := exec.ExecContext(ctx, query, id, status)
	if err != nil {
		return fmt.Errorf("update gig status: %w", err)
	}
	if rowsAffected(result) == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// SetHired sets hired_quote_id, hired_user_id, and status=hired
func (r *GigRepository) SetHired(ctx context.Context, gigID, quoteID, proID uuid.UUID, acceptedPrice int64) error {
	query := `UPDATE gigs SET status = 'hired', hired_quote_id = $2, hired_user_id = $3, accepted_price = $4 WHERE id = $1 AND status = 'open'`
	result, err := r.db.ExecContext(ctx, query, gigID, quoteID, proID, acceptedPrice)
	if err != nil {
		return fmt.Errorf("set gig hired: %w", err)
	}
	rows, _ := result.RowsAffected()
	if rows == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func (r *GigRepository) SetHiredTx(ctx context.Context, tx *sqlx.Tx, gigID, quoteID, proID uuid.UUID, acceptedPrice int64) error {
	query := `UPDATE gigs SET status = 'hired', hired_quote_id = $2, hired_user_id = $3, accepted_price = $4 WHERE id = $1 AND status = 'open'`
	result, err := tx.ExecContext(ctx, query, gigID, quoteID, proID, acceptedPrice)
	if err != nil {
		return fmt.Errorf("set gig hired tx: %w", err)
	}
	if rowsAffected(result) == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// ClearHired clears hired state and sets gig back to OPEN (e.g. when pro cancels after hire)
func (r *GigRepository) ClearHired(ctx context.Context, gigID uuid.UUID) error {
	query := `UPDATE gigs SET status = 'open', hired_quote_id = NULL, hired_user_id = NULL, accepted_price = NULL WHERE id = $1 AND status = 'hired'`
	result, err := r.db.ExecContext(ctx, query, gigID)
	if err != nil {
		return fmt.Errorf("clear gig hired: %w", err)
	}
	rows, _ := result.RowsAffected()
	if rows == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func (r *GigRepository) ClearHiredTx(ctx context.Context, tx *sqlx.Tx, gigID uuid.UUID) error {
	query := `UPDATE gigs SET status = 'open', hired_quote_id = NULL, hired_user_id = NULL, accepted_price = NULL WHERE id = $1 AND status = 'hired'`
	result, err := tx.ExecContext(ctx, query, gigID)
	if err != nil {
		return fmt.Errorf("clear gig hired tx: %w", err)
	}
	if rowsAffected(result) == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// ClearHiredWithStatus clears hired state and sets the explicit target status.
func (r *GigRepository) ClearHiredWithStatus(ctx context.Context, gigID uuid.UUID, status string) error {
	query := `UPDATE gigs
		SET status = $2, hired_quote_id = NULL, hired_user_id = NULL, accepted_price = NULL
		WHERE id = $1 AND status = 'hired'`
	result, err := r.db.ExecContext(ctx, query, gigID, status)
	if err != nil {
		return fmt.Errorf("clear gig hired with status: %w", err)
	}
	rows, _ := result.RowsAffected()
	if rows == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func (r *GigRepository) ClearHiredWithStatusTx(ctx context.Context, tx *sqlx.Tx, gigID uuid.UUID, status string) error {
	query := `UPDATE gigs
		SET status = $2, hired_quote_id = NULL, hired_user_id = NULL, accepted_price = NULL
		WHERE id = $1 AND status = 'hired'`
	result, err := tx.ExecContext(ctx, query, gigID, status)
	if err != nil {
		return fmt.Errorf("clear gig hired with status tx: %w", err)
	}
	if rowsAffected(result) == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// IncrementQuoteCount atomically increments total_quote_count
func (r *GigRepository) IncrementQuoteCount(ctx context.Context, gigID uuid.UUID) error {
	_, err := r.db.ExecContext(ctx, `UPDATE gigs SET total_quote_count = total_quote_count + 1 WHERE id = $1`, gigID)
	return err
}

// IncrementAcceptedQuoteCount atomically increments accepted_quote_count
func (r *GigRepository) IncrementAcceptedQuoteCount(ctx context.Context, gigID uuid.UUID) error {
	_, err := r.db.ExecContext(ctx, `UPDATE gigs SET accepted_quote_count = accepted_quote_count + 1 WHERE id = $1`, gigID)
	return err
}

func (r *GigRepository) IncrementAcceptedQuoteCountTx(ctx context.Context, tx *sqlx.Tx, gigID uuid.UUID) error {
	_, err := tx.ExecContext(ctx, `UPDATE gigs SET accepted_quote_count = accepted_quote_count + 1 WHERE id = $1`, gigID)
	if err != nil {
		return fmt.Errorf("increment accepted quote count tx: %w", err)
	}
	return nil
}

// DecrementAcceptedQuoteCountBy decrements accepted_quote_count by count, floored at 0.
func (r *GigRepository) DecrementAcceptedQuoteCountBy(ctx context.Context, gigID uuid.UUID, count int) error {
	if count <= 0 {
		return nil
	}
	_, err := r.db.ExecContext(ctx, `UPDATE gigs SET accepted_quote_count = GREATEST(0, accepted_quote_count - $2) WHERE id = $1`, gigID, count)
	return err
}

func (r *GigRepository) DecrementAcceptedQuoteCountByTx(ctx context.Context, tx *sqlx.Tx, gigID uuid.UUID, count int) error {
	if count <= 0 {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE gigs SET accepted_quote_count = GREATEST(0, accepted_quote_count - $2) WHERE id = $1`, gigID, count); err != nil {
		return fmt.Errorf("decrement accepted quote count tx: %w", err)
	}
	return nil
}

func (r *GigRepository) MarkCompletedTx(ctx context.Context, tx *sqlx.Tx, gigID uuid.UUID) error {
	result, err := tx.ExecContext(ctx, `UPDATE gigs SET status = 'completed', completed_at = NOW() WHERE id = $1 AND status = 'hired'`, gigID)
	if err != nil {
		return fmt.Errorf("mark gig completed tx: %w", err)
	}
	if rowsAffected(result) == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// DeleteByID hard-deletes a gig row. Intended for compensating create failures.
func (r *GigRepository) DeleteByID(ctx context.Context, id uuid.UUID) error {
	_, err := r.db.ExecContext(ctx, `DELETE FROM gigs WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete gig: %w", err)
	}
	return nil
}

// ListByClientID lists gigs for a client with optional status filter
func (r *GigRepository) ListByClientID(ctx context.Context, clientID uuid.UUID, status string, page, pageSize int) ([]*models.Gig, int64, error) {
	var countArgs []interface{}
	countArgs = append(countArgs, clientID)
	countQuery := `SELECT COUNT(*) FROM gigs WHERE client_id = $1`
	dataQuery := `SELECT ` + gigSelectColumns + ` FROM gigs WHERE client_id = $1`

	if status != "" {
		countQuery += ` AND status = $2`
		dataQuery += ` AND status = $2`
		countArgs = append(countArgs, status)
	}

	var total int64
	if err := r.db.GetContext(ctx, &total, countQuery, countArgs...); err != nil {
		return nil, 0, fmt.Errorf("count client gigs: %w", err)
	}

	dataQuery += ` ORDER BY created_at DESC LIMIT $` + fmt.Sprintf("%d", len(countArgs)+1) + ` OFFSET $` + fmt.Sprintf("%d", len(countArgs)+2)
	dataArgs := append(countArgs, pageSize, (page-1)*pageSize)

	var gigs []*models.Gig
	if err := r.db.SelectContext(ctx, &gigs, dataQuery, dataArgs...); err != nil {
		return nil, 0, fmt.Errorf("list client gigs: %w", err)
	}
	return gigs, total, nil
}

func (r *GigRepository) ListForReview(ctx context.Context, userID *uuid.UUID, status, searchQuery string, page, pageSize int) ([]*models.Gig, int64, error) {
	conditions := make([]string, 0, 3)
	args := make([]any, 0, 5)
	addArg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}
	if userID != nil {
		p := addArg(*userID)
		conditions = append(conditions, "(client_id = "+p+" OR hired_user_id = "+p+")")
	}
	if strings.TrimSpace(status) != "" {
		conditions = append(conditions, "status = "+addArg(strings.TrimSpace(status)))
	}
	if strings.TrimSpace(searchQuery) != "" {
		p := addArg("%" + strings.TrimSpace(searchQuery) + "%")
		conditions = append(conditions, "(id::text ILIKE "+p+" OR content_id::text ILIKE "+p+" OR title ILIKE "+p+")")
	}
	whereSQL := ""
	if len(conditions) > 0 {
		whereSQL = " WHERE " + strings.Join(conditions, " AND ")
	}
	countQ := "SELECT COUNT(*) FROM gigs" + whereSQL
	var total int64
	if err := r.db.GetContext(ctx, &total, countQ, args...); err != nil {
		return nil, 0, fmt.Errorf("count gigs for review: %w", err)
	}
	limitParam := addArg(pageSize)
	offsetParam := addArg((page - 1) * pageSize)
	dataQ := `SELECT ` + gigSelectColumns + ` FROM gigs` + whereSQL + `
		ORDER BY updated_at DESC
		LIMIT ` + limitParam + ` OFFSET ` + offsetParam
	gigs := []*models.Gig{}
	if err := r.db.SelectContext(ctx, &gigs, dataQ, args...); err != nil {
		return nil, 0, fmt.Errorf("list gigs for review: %w", err)
	}
	return gigs, total, nil
}

func (r *GigRepository) CountCreatedSince(ctx context.Context, since time.Time) (int64, error) {
	var count int64
	if err := r.db.GetContext(ctx, &count, `SELECT COUNT(*) FROM gigs WHERE created_at >= $1`, since); err != nil {
		return 0, fmt.Errorf("count gigs created since: %w", err)
	}
	return count, nil
}

// ListCompletedAsPro lists gigs completed by the user as the hired pro for another client's gig.
func (r *GigRepository) ListCompletedAsPro(ctx context.Context, userID uuid.UUID, page, pageSize int) ([]*models.Gig, int64, error) {
	countQuery := `
		SELECT COUNT(*)
		FROM gigs
		WHERE hired_user_id = $1
		  AND client_id <> $1
		  AND status = 'completed'`

	var total int64
	if err := r.db.GetContext(ctx, &total, countQuery, userID); err != nil {
		return nil, 0, fmt.Errorf("count completed gigs as pro: %w", err)
	}

	dataQuery := `
		SELECT ` + gigSelectColumns + `
		FROM gigs
		WHERE hired_user_id = $1
		  AND client_id <> $1
		  AND status = 'completed'
		ORDER BY COALESCE(completed_at, updated_at, created_at) DESC, created_at DESC
		LIMIT $2 OFFSET $3`

	var gigs []*models.Gig
	if err := r.db.SelectContext(ctx, &gigs, dataQuery, userID, pageSize, (page-1)*pageSize); err != nil {
		return nil, 0, fmt.Errorf("list completed gigs as pro: %w", err)
	}
	return gigs, total, nil
}

func (r *GigRepository) GetUserGigSummary(ctx context.Context, userID uuid.UUID) (*models.UserGigSummary, error) {
	query := `
		WITH posted AS (
			SELECT COUNT(*) AS posted_gigs_count
			FROM gigs
			WHERE client_id = $1
		),
		completed_as_pro AS (
			SELECT COUNT(*) AS completed_gigs_as_pro_count
			FROM gigs
			WHERE hired_user_id = $1
			  AND client_id <> $1
			  AND status = 'completed'
		)
		SELECT
			$1::uuid AS user_id,
			COALESCE(p.posted_gigs_count, 0) AS posted_gigs_count,
			COALESCE(c.completed_gigs_as_pro_count, 0) AS completed_gigs_as_pro_count,
			COALESCE(p.posted_gigs_count, 0) + COALESCE(c.completed_gigs_as_pro_count, 0) AS gigs_count
		FROM posted p
		CROSS JOIN completed_as_pro c`

	summary := &models.UserGigSummary{}
	if err := r.db.GetContext(ctx, summary, query, userID); err != nil {
		if err == sql.ErrNoRows {
			return &models.UserGigSummary{UserID: userID}, nil
		}
		return nil, fmt.Errorf("get user gig summary: %w", err)
	}
	return summary, nil
}

// CountPostedByPosterSince counts gigs posted by a user since a timestamp.
func (r *GigRepository) CountPostedByPosterSince(ctx context.Context, clientID uuid.UUID, since time.Time) (int64, error) {
	var count int64
	if err := r.db.GetContext(ctx, &count, `SELECT COUNT(*) FROM gigs WHERE client_id = $1 AND created_at >= $2`, clientID, since); err != nil {
		return 0, fmt.Errorf("count client gigs since: %w", err)
	}
	return count, nil
}

// SearchGigs searches gigs by query, type, urgency, and estimated price range.
func (r *GigRepository) SearchGigs(ctx context.Context, query, gigType, urgency string, estimatedPriceMin, estimatedPriceMax int64, page, pageSize int) ([]*models.Gig, int64, error) {
	var conditions []string
	var args []interface{}
	argIdx := 1

	conditions = append(conditions, "status = 'open'")

	if query != "" {
		conditions = append(conditions, fmt.Sprintf("(title ILIKE $%d OR description ILIKE $%d)", argIdx, argIdx))
		args = append(args, "%"+query+"%")
		argIdx++
	}
	if gigType != "" {
		conditions = append(conditions, fmt.Sprintf("gig_type = $%d", argIdx))
		args = append(args, gigType)
		argIdx++
	}
	if urgency != "" {
		conditions = append(conditions, fmt.Sprintf("urgency = $%d", argIdx))
		args = append(args, urgency)
		argIdx++
	}
	if estimatedPriceMin > 0 {
		conditions = append(conditions, fmt.Sprintf("estimated_price >= $%d", argIdx))
		args = append(args, estimatedPriceMin)
		argIdx++
	}
	if estimatedPriceMax > 0 {
		conditions = append(conditions, fmt.Sprintf("estimated_price <= $%d", argIdx))
		args = append(args, estimatedPriceMax)
		argIdx++
	}

	where := strings.Join(conditions, " AND ")

	var total int64
	countQ := "SELECT COUNT(*) FROM gigs WHERE " + where
	if err := r.db.GetContext(ctx, &total, countQ, args...); err != nil {
		return nil, 0, fmt.Errorf("count search gigs: %w", err)
	}

	dataQ := fmt.Sprintf("SELECT %s FROM gigs WHERE %s ORDER BY %s DESC, created_at DESC LIMIT $%d OFFSET $%d",
		gigSelectColumns, where, urgencyPriorityOrderExpr("urgency"), argIdx, argIdx+1)
	args = append(args, pageSize, (page-1)*pageSize)

	var gigs []*models.Gig
	if err := r.db.SelectContext(ctx, &gigs, dataQ, args...); err != nil {
		return nil, 0, fmt.Errorf("search gigs: %w", err)
	}
	return gigs, total, nil
}

func urgencyPriorityOrderExpr(column string) string {
	return fmt.Sprintf(`CASE %s
		WHEN 'urgent' THEN 3
		WHEN 'high_priority' THEN 2
		WHEN 'regular' THEN 1
		ELSE 0
	END`, column)
}

// GetNearbyGigs finds open gigs within a radius from a point
func (r *GigRepository) GetNearbyGigs(ctx context.Context, lat, lng, radiusKm float64, page, pageSize int) ([]*models.Gig, int64, error) {
	radiusMeters := radiusKm * 1000

	countQ := `SELECT COUNT(*) FROM gigs WHERE status = 'open' AND location IS NOT NULL
		AND ST_DWithin(location::geography, ST_SetSRID(ST_MakePoint($1, $2), 4326)::geography, $3)`

	var total int64
	if err := r.db.GetContext(ctx, &total, countQ, lng, lat, radiusMeters); err != nil {
		return nil, 0, fmt.Errorf("count nearby gigs: %w", err)
	}

	dataQ := `
		SELECT ` + gigSelectColumns + `
		FROM gigs
		WHERE status = 'open' AND location IS NOT NULL
			AND ST_DWithin(location::geography, ST_SetSRID(ST_MakePoint($1, $2), 4326)::geography, $3)
		ORDER BY ` + urgencyPriorityOrderExpr("urgency") + ` DESC,
		         ST_Distance(location::geography, ST_SetSRID(ST_MakePoint($1, $2), 4326)::geography),
		         created_at DESC
		LIMIT $4 OFFSET $5`

	var gigs []*models.Gig
	if err := r.db.SelectContext(ctx, &gigs, dataQ, lng, lat, radiusMeters, pageSize, (page-1)*pageSize); err != nil {
		return nil, 0, fmt.Errorf("get nearby gigs: %w", err)
	}
	return gigs, total, nil
}

func (r *GigRepository) ListPriorityGigCandidates(ctx context.Context, lat, lng, radiusKm float64, limit int) ([]*models.Gig, error) {
	if limit <= 0 {
		limit = 50
	}
	radiusMeters := radiusKm * 1000

	query := `
		SELECT ` + gigSelectColumns + `
		FROM gigs
		WHERE status = 'open' AND location IS NOT NULL
			AND ST_DWithin(location::geography, ST_SetSRID(ST_MakePoint($1, $2), 4326)::geography, $3)
		ORDER BY ` + urgencyPriorityOrderExpr("urgency") + ` DESC,
		         ST_Distance(location::geography, ST_SetSRID(ST_MakePoint($1, $2), 4326)::geography),
		         created_at DESC
		LIMIT $4`

	var gigs []*models.Gig
	if err := r.db.SelectContext(ctx, &gigs, query, lng, lat, radiusMeters, limit); err != nil {
		return nil, fmt.Errorf("list priority gig candidates: %w", err)
	}
	return gigs, nil
}

// BatchGetByContentIDs retrieves gigs by multiple content IDs.
func (r *GigRepository) BatchGetByContentIDs(ctx context.Context, contentIDs []uuid.UUID) (map[uuid.UUID]*models.Gig, error) {
	if len(contentIDs) == 0 {
		return make(map[uuid.UUID]*models.Gig), nil
	}

	query, args, err := sqlx.In(`
		SELECT `+gigSelectColumns+`
		FROM gigs WHERE content_id IN (?)`, contentIDs)
	if err != nil {
		return nil, fmt.Errorf("batch get gigs by content ids: %w", err)
	}
	query = r.db.Rebind(query)

	var gigs []*models.Gig
	if err := r.db.SelectContext(ctx, &gigs, query, args...); err != nil {
		return nil, fmt.Errorf("batch get gigs: %w", err)
	}

	result := make(map[uuid.UUID]*models.Gig, len(gigs))
	for _, j := range gigs {
		result[j.ContentID] = j
	}
	return result, nil
}

// BatchGetByGigIDs retrieves gigs by multiple gig IDs
func (r *GigRepository) BatchGetByGigIDs(ctx context.Context, gigIDs []uuid.UUID) (map[uuid.UUID]*models.Gig, error) {
	if len(gigIDs) == 0 {
		return make(map[uuid.UUID]*models.Gig), nil
	}

	query, args, err := sqlx.In(`
		SELECT `+gigSelectColumns+`
		FROM gigs WHERE id IN (?)`, gigIDs)
	if err != nil {
		return nil, fmt.Errorf("batch get gigs by gig ids: %w", err)
	}
	query = r.db.Rebind(query)

	var gigs []*models.Gig
	if err := r.db.SelectContext(ctx, &gigs, query, args...); err != nil {
		return nil, fmt.Errorf("batch get gigs: %w", err)
	}

	result := make(map[uuid.UUID]*models.Gig, len(gigs))
	for _, j := range gigs {
		result[j.ID] = j
	}
	return result, nil
}
