package repository

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
)

const ratingSelectColumns = `
	id,
	gig_id,
	booking_id,
	rater_id,
	rated_user_id,
	rater_role,
	score,
	review_text,
	created_at,
	updated_at,
	deleted_at,
	deleted_by,
	helpful_count,
	not_helpful_count
`

// RatingRepository handles rating database operations.
type RatingRepository struct {
	db *sqlx.DB
	// weightBase is the floor weight (0..1) applied to every rating; weightFullAt
	// is the rater completed-gig count at which a rating reaches full weight.
	weightBase   float64
	weightFullAt int
}

// NewRatingRepository creates a new rating repository with default rating
// weighting (floor 0.3, full at 5 completed gigs).
func NewRatingRepository(db *sqlx.DB) *RatingRepository {
	return NewRatingRepositoryWithWeighting(db, 0.3, 5)
}

// NewRatingRepositoryWithWeighting lets the caller tune the rater-credibility
// weighting used by the aggregated rating summary.
func NewRatingRepositoryWithWeighting(db *sqlx.DB, weightBase float64, weightFullAt int) *RatingRepository {
	if weightBase < 0 {
		weightBase = 0
	}
	if weightBase > 1 {
		weightBase = 1
	}
	if weightFullAt < 1 {
		weightFullAt = 1
	}
	return &RatingRepository{db: db, weightBase: weightBase, weightFullAt: weightFullAt}
}

func (r *RatingRepository) Create(ctx context.Context, rating *models.Rating) (*models.Rating, error) {
	return r.create(ctx, r.db, rating)
}

func (r *RatingRepository) CreateTx(ctx context.Context, tx *sqlx.Tx, rating *models.Rating) (*models.Rating, error) {
	return r.create(ctx, tx, rating)
}

func (r *RatingRepository) create(ctx context.Context, exec dbExecutor, rating *models.Rating) (*models.Rating, error) {
	query := `
		INSERT INTO ratings (
			gig_id,
			booking_id,
			rater_id,
			rated_user_id,
			rater_role,
			score,
			review_text,
			created_at,
			updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, NOW(), NOW())
		RETURNING ` + ratingSelectColumns

	created := &models.Rating{}
	err := exec.QueryRowxContext(
		ctx,
		query,
		rating.GigID,
		rating.BookingID,
		rating.RaterID,
		rating.RatedUserID,
		rating.RaterRole,
		rating.Score,
		rating.ReviewText,
	).StructScan(created)
	if err != nil {
		return nil, fmt.Errorf("create rating: %w", err)
	}
	return created, nil
}

func (r *RatingRepository) UpdateTx(
	ctx context.Context,
	tx *sqlx.Tx,
	ratingID uuid.UUID,
	score int,
	reviewText sql.NullString,
) (*models.Rating, error) {
	query := `
		UPDATE ratings
		SET score = $2,
		    review_text = $3,
		    updated_at = NOW()
		WHERE id = $1
		  AND deleted_at IS NULL
		RETURNING ` + ratingSelectColumns

	updated := &models.Rating{}
	if err := tx.QueryRowxContext(ctx, query, ratingID, score, reviewText).StructScan(updated); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("update rating: %w", err)
	}
	return updated, nil
}

func (r *RatingRepository) GetByID(ctx context.Context, ratingID uuid.UUID) (*models.Rating, error) {
	query := `
		SELECT ` + ratingSelectColumns + `
		FROM ratings
		WHERE id = $1
		  AND deleted_at IS NULL`

	rating := &models.Rating{}
	if err := r.db.GetContext(ctx, rating, query, ratingID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get rating by id: %w", err)
	}
	if err := r.hydrateMedia(ctx, []*models.Rating{rating}); err != nil {
		return nil, err
	}
	return rating, nil
}

func (r *RatingRepository) GetByIDForUpdateTx(ctx context.Context, tx *sqlx.Tx, ratingID uuid.UUID) (*models.Rating, error) {
	query := `
		SELECT ` + ratingSelectColumns + `
		FROM ratings
		WHERE id = $1
		  AND deleted_at IS NULL
		FOR UPDATE`

	rating := &models.Rating{}
	if err := tx.GetContext(ctx, rating, query, ratingID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get rating for update: %w", err)
	}
	return rating, nil
}

func (r *RatingRepository) GetByGigAndRater(ctx context.Context, gigID, raterID uuid.UUID) (*models.Rating, error) {
	query := `
		SELECT ` + ratingSelectColumns + `
		FROM ratings
		WHERE gig_id = $1
		  AND rater_id = $2
		  AND deleted_at IS NULL`

	rating := &models.Rating{}
	if err := r.db.GetContext(ctx, rating, query, gigID, raterID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get rating by gig and rater: %w", err)
	}
	if err := r.hydrateMedia(ctx, []*models.Rating{rating}); err != nil {
		return nil, err
	}
	return rating, nil
}

func (r *RatingRepository) ExistsByGigAndRater(ctx context.Context, gigID, raterID uuid.UUID) (bool, error) {
	var exists bool
	err := r.db.GetContext(
		ctx,
		&exists,
		`SELECT EXISTS(
			SELECT 1
			FROM ratings
			WHERE gig_id = $1
			  AND rater_id = $2
			  AND deleted_at IS NULL
		)`,
		gigID,
		raterID,
	)
	return exists, err
}

// ExistsByBookingAndRater reports whether the rater has already rated the
// booking (one rating per rater per booking).
func (r *RatingRepository) ExistsByBookingAndRater(ctx context.Context, bookingID, raterID uuid.UUID) (bool, error) {
	var exists bool
	err := r.db.GetContext(
		ctx,
		&exists,
		`SELECT EXISTS(
			SELECT 1
			FROM ratings
			WHERE booking_id = $1
			  AND rater_id = $2
			  AND deleted_at IS NULL
		)`,
		bookingID,
		raterID,
	)
	return exists, err
}

func (r *RatingRepository) SoftDeleteTx(
	ctx context.Context,
	tx *sqlx.Tx,
	ratingID uuid.UUID,
	deletedBy uuid.UUID,
) (bool, error) {
	result, err := tx.ExecContext(
		ctx,
		`
			UPDATE ratings
			SET deleted_at = NOW(),
			    deleted_by = $2,
			    updated_at = NOW()
			WHERE id = $1
			  AND deleted_at IS NULL
		`,
		ratingID,
		deletedBy,
	)
	if err != nil {
		return false, fmt.Errorf("soft delete rating: %w", err)
	}
	return rowsAffected(result) > 0, nil
}

// GetByGigID returns all active ratings for a gig.
func (r *RatingRepository) GetByGigID(ctx context.Context, gigID uuid.UUID) ([]*models.Rating, error) {
	ratings, _, err := r.GetByGigIDPaginated(ctx, gigID, 1, 100)
	return ratings, err
}

// GetByGigIDPaginated returns active ratings for a gig with paging.
func (r *RatingRepository) GetByGigIDPaginated(
	ctx context.Context,
	gigID uuid.UUID,
	page int,
	pageSize int,
) ([]*models.Rating, int64, error) {
	page, pageSize = normalizePage(page, pageSize)
	offset := (page - 1) * pageSize

	var total int64
	if err := r.db.GetContext(
		ctx,
		&total,
		`SELECT COUNT(*) FROM ratings WHERE gig_id = $1 AND deleted_at IS NULL`,
		gigID,
	); err != nil {
		return nil, 0, fmt.Errorf("count ratings by gig: %w", err)
	}

	query := `
		SELECT ` + ratingSelectColumns + `
		FROM ratings
		WHERE gig_id = $1
		  AND deleted_at IS NULL
		ORDER BY created_at DESC, id DESC
		LIMIT $2 OFFSET $3`

	var ratings []*models.Rating
	if err := r.db.SelectContext(ctx, &ratings, query, gigID, pageSize, offset); err != nil {
		return nil, 0, fmt.Errorf("get ratings by gig: %w", err)
	}
	if err := r.hydrateMedia(ctx, ratings); err != nil {
		return nil, 0, err
	}
	return ratings, total, nil
}

// GetByRatedUserIDPaginated returns active ratings received by a user with paging.
func (r *RatingRepository) GetByRatedUserIDPaginated(
	ctx context.Context,
	ratedUserID uuid.UUID,
	page int,
	pageSize int,
	reviewsOnly bool,
	sortOrder string,
) ([]*models.Rating, int64, error) {
	page, pageSize = normalizePage(page, pageSize)
	offset := (page - 1) * pageSize

	reviewFilter := ""
	if reviewsOnly {
		reviewFilter = `
			AND (
				NULLIF(BTRIM(COALESCE(review_text, '')), '') IS NOT NULL
				OR EXISTS (
					SELECT 1
					FROM review_media rm
					WHERE rm.rating_id = ratings.id
				)
			)`
	}

	orderBy := "DESC"
	secondaryOrderBy := "DESC"
	if strings.EqualFold(strings.TrimSpace(sortOrder), models.RatingSortOrderOldest) {
		orderBy = "ASC"
		secondaryOrderBy = "ASC"
	}

	var total int64
	countQuery := `
		SELECT COUNT(*)
		FROM ratings
		WHERE rated_user_id = $1
		  AND deleted_at IS NULL` + reviewFilter
	if err := r.db.GetContext(ctx, &total, countQuery, ratedUserID); err != nil {
		return nil, 0, fmt.Errorf("count ratings by rated user: %w", err)
	}

	query := `
		SELECT ` + ratingSelectColumns + `
		FROM ratings
		WHERE rated_user_id = $1
		  AND deleted_at IS NULL` + reviewFilter + `
		ORDER BY created_at ` + orderBy + `, id ` + secondaryOrderBy + `
		LIMIT $2 OFFSET $3`

	var ratings []*models.Rating
	if err := r.db.SelectContext(ctx, &ratings, query, ratedUserID, pageSize, offset); err != nil {
		return nil, 0, fmt.Errorf("get ratings by rated user: %w", err)
	}
	if err := r.hydrateMedia(ctx, ratings); err != nil {
		return nil, 0, err
	}
	return ratings, total, nil
}

// RatingWeight mirrors, in Go, the rater-credibility weight applied by
// GetUserRatingSummary's SQL:
//
//	weight = base + (1-base) * min(1, completedGigs/fullAt)
//
// It exists so the curve is unit-testable and documented in one place; the
// production aggregate computes the same value in SQL for efficiency.
func RatingWeight(base float64, fullAt, completedGigs int) float64 {
	if base < 0 {
		base = 0
	}
	if base > 1 {
		base = 1
	}
	if fullAt < 1 {
		fullAt = 1
	}
	if completedGigs < 0 {
		completedGigs = 0
	}
	ramp := float64(completedGigs) / float64(fullAt)
	if ramp > 1 {
		ramp = 1
	}
	return base + (1-base)*ramp
}

func (r *RatingRepository) GetUserRatingSummary(ctx context.Context, userID uuid.UUID) (*models.UserRatingSummary, error) {
	// Rater-credibility weighting (T9): each rating's weight is
	//   base + (1 - base) * LEAST(1, rater_completed_gigs / full_at)
	// so throwaway/sockpuppet ratings barely move the average while genuine,
	// active raters count fully. Distribution and review counts stay raw.
	query := `
		WITH scored AS (
			SELECT
				ra.id,
				ra.score,
				ra.review_text,
				$2::numeric + (1 - $2::numeric) * LEAST(
					1.0,
					(
						SELECT COUNT(*)
						FROM gigs g
						WHERE g.status = 'completed'
						  AND (g.client_id = ra.rater_id OR g.hired_user_id = ra.rater_id)
					)::numeric / $3::numeric
				) AS weight
			FROM ratings ra
			WHERE ra.rated_user_id = $1
			  AND ra.deleted_at IS NULL
		),
		rating_agg AS (
			SELECT
				COALESCE(SUM(score * weight) / NULLIF(SUM(weight), 0), 0) AS avg_rating,
				COUNT(*) AS total_ratings,
				COUNT(*) FILTER (
					WHERE NULLIF(BTRIM(COALESCE(review_text, '')), '') IS NOT NULL
					   OR EXISTS (
							SELECT 1
							FROM review_media rm
							WHERE rm.rating_id = scored.id
					   )
				) AS total_reviews,
				COUNT(*) FILTER (WHERE score = 5) AS five_star_count,
				COUNT(*) FILTER (WHERE score = 4) AS four_star_count,
				COUNT(*) FILTER (WHERE score = 3) AS three_star_count,
				COUNT(*) FILTER (WHERE score = 2) AS two_star_count,
				COUNT(*) FILTER (WHERE score = 1) AS one_star_count
			FROM scored
		),
		gig_agg AS (
			SELECT
				COUNT(*) FILTER (
					WHERE hired_user_id = $1 AND client_id <> $1 AND status = 'completed'
				) AS completed_gigs_as_pro,
				COUNT(*) FILTER (
					WHERE client_id = $1 AND status = 'completed'
				) AS completed_gigs_as_client
			FROM gigs
			WHERE status = 'completed'
			  AND (hired_user_id = $1 OR client_id = $1)
		),
		cancellation_agg AS (
			SELECT COUNT(*) AS cancellation_count
			FROM cancellation_records
			WHERE user_id = $1
		)
		SELECT
			$1::uuid AS user_id,
			COALESCE(r.avg_rating, 0) AS avg_rating,
			COALESCE(r.total_ratings, 0) AS total_ratings,
			COALESCE(g.completed_gigs_as_pro, 0) AS completed_gigs_as_pro,
			COALESCE(g.completed_gigs_as_client, 0) AS completed_gigs_as_client,
			COALESCE(c.cancellation_count, 0) AS cancellation_count,
			COALESCE(r.total_reviews, 0) AS total_reviews,
			COALESCE(r.five_star_count, 0) AS five_star_count,
			COALESCE(r.four_star_count, 0) AS four_star_count,
			COALESCE(r.three_star_count, 0) AS three_star_count,
			COALESCE(r.two_star_count, 0) AS two_star_count,
			COALESCE(r.one_star_count, 0) AS one_star_count
		FROM rating_agg r
		CROSS JOIN gig_agg g
		CROSS JOIN cancellation_agg c`

	summary := &models.UserRatingSummary{}
	if err := r.db.GetContext(ctx, summary, query, userID, r.weightBase, r.weightFullAt); err != nil {
		if err == sql.ErrNoRows {
			return &models.UserRatingSummary{UserID: userID}, nil
		}
		return nil, fmt.Errorf("get user rating summary: %w", err)
	}
	return summary, nil
}

// GetUserRatingSummaries returns the weighted rating aggregates (avg, totals,
// reviews, distribution) for many rated users in ONE query, keyed by user id.
// Users with no ratings are absent from the map (callers treat that as empty).
// It computes only the rating aggregates — not the gig/cancellation counts — as
// it backs list views (e.g. ListProsForService) that need avg + review counts.
func (r *RatingRepository) GetUserRatingSummaries(ctx context.Context, ids []uuid.UUID) (map[string]*models.UserRatingSummary, error) {
	out := make(map[string]*models.UserRatingSummary, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	idStrs := make([]string, len(ids))
	for i, id := range ids {
		idStrs[i] = id.String()
	}
	query := `
		WITH scored AS (
			SELECT
				ra.rated_user_id,
				ra.id,
				ra.score,
				ra.review_text,
				$2::numeric + (1 - $2::numeric) * LEAST(
					1.0,
					(
						SELECT COUNT(*)
						FROM gigs g
						WHERE g.status = 'completed'
						  AND (g.client_id = ra.rater_id OR g.hired_user_id = ra.rater_id)
					)::numeric / $3::numeric
				) AS weight
			FROM ratings ra
			WHERE ra.rated_user_id = ANY($1::uuid[])
			  AND ra.deleted_at IS NULL
		)
		SELECT
			rated_user_id AS user_id,
			COALESCE(SUM(score * weight) / NULLIF(SUM(weight), 0), 0) AS avg_rating,
			COUNT(*) AS total_ratings,
			COUNT(*) FILTER (
				WHERE NULLIF(BTRIM(COALESCE(review_text, '')), '') IS NOT NULL
				   OR EXISTS (SELECT 1 FROM review_media rm WHERE rm.rating_id = scored.id)
			) AS total_reviews,
			COUNT(*) FILTER (WHERE score = 5) AS five_star_count,
			COUNT(*) FILTER (WHERE score = 4) AS four_star_count,
			COUNT(*) FILTER (WHERE score = 3) AS three_star_count,
			COUNT(*) FILTER (WHERE score = 2) AS two_star_count,
			COUNT(*) FILTER (WHERE score = 1) AS one_star_count
		FROM scored
		GROUP BY rated_user_id`

	rows := []struct {
		UserID         uuid.UUID `db:"user_id"`
		AvgRating      float64   `db:"avg_rating"`
		TotalRatings   int       `db:"total_ratings"`
		TotalReviews   int       `db:"total_reviews"`
		FiveStarCount  int       `db:"five_star_count"`
		FourStarCount  int       `db:"four_star_count"`
		ThreeStarCount int       `db:"three_star_count"`
		TwoStarCount   int       `db:"two_star_count"`
		OneStarCount   int       `db:"one_star_count"`
	}{}
	if err := r.db.SelectContext(ctx, &rows, query, pq.Array(idStrs), r.weightBase, r.weightFullAt); err != nil {
		return nil, fmt.Errorf("get user rating summaries: %w", err)
	}
	for _, row := range rows {
		out[row.UserID.String()] = &models.UserRatingSummary{
			UserID:         row.UserID,
			AvgRating:      row.AvgRating,
			TotalRatings:   row.TotalRatings,
			TotalReviews:   row.TotalReviews,
			FiveStarCount:  row.FiveStarCount,
			FourStarCount:  row.FourStarCount,
			ThreeStarCount: row.ThreeStarCount,
			TwoStarCount:   row.TwoStarCount,
			OneStarCount:   row.OneStarCount,
		}
	}
	return out, nil
}

func (r *RatingRepository) ReplaceMediaTx(
	ctx context.Context,
	tx *sqlx.Tx,
	ratingID uuid.UUID,
	media []*models.ReviewMedia,
) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM review_media WHERE rating_id = $1`, ratingID); err != nil {
		return fmt.Errorf("clear rating media: %w", err)
	}
	if len(media) == 0 {
		return nil
	}

	query := `
		INSERT INTO review_media (
			rating_id,
			kind,
			source_url,
			thumbnail_url,
			mime_type,
			width,
			height,
			duration_ms,
			sort_order
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		RETURNING id, rating_id, kind, source_url, thumbnail_url, mime_type, width, height, duration_ms, sort_order, created_at`

	for _, item := range media {
		created := &models.ReviewMedia{}
		if err := tx.QueryRowxContext(
			ctx,
			query,
			ratingID,
			item.Kind,
			item.SourceURL,
			item.ThumbnailURL,
			item.MimeType,
			item.Width,
			item.Height,
			item.DurationMs,
			item.SortOrder,
		).StructScan(created); err != nil {
			return fmt.Errorf("insert review media: %w", err)
		}
		*item = *created
	}
	return nil
}

func (r *RatingRepository) CreateConfirmedUpload(
	ctx context.Context,
	upload *models.ConfirmedReviewUpload,
) error {
	query := `
		INSERT INTO review_media_uploads (
			confirmed_upload_id,
			owner_user_id,
			media_kind,
			source_url,
			thumbnail_url,
			mime_type,
			width,
			height,
			duration_ms,
			created_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW())`

	if upload.ConfirmedUploadID == uuid.Nil {
		upload.ConfirmedUploadID = uuid.New()
	}
	_, err := r.db.ExecContext(
		ctx,
		query,
		upload.ConfirmedUploadID,
		upload.OwnerUserID,
		upload.MediaKind,
		upload.SourceURL,
		upload.ThumbnailURL,
		upload.MimeType,
		upload.Width,
		upload.Height,
		upload.DurationMs,
	)
	if err != nil {
		return fmt.Errorf("create confirmed upload: %w", err)
	}
	return nil
}

func (r *RatingRepository) GetConfirmedUploadsForUpdateTx(
	ctx context.Context,
	tx *sqlx.Tx,
	confirmedUploadIDs []uuid.UUID,
) (map[uuid.UUID]*models.ConfirmedReviewUpload, error) {
	if len(confirmedUploadIDs) == 0 {
		return map[uuid.UUID]*models.ConfirmedReviewUpload{}, nil
	}

	query, args, err := sqlx.In(
		`
			SELECT
				confirmed_upload_id,
				owner_user_id,
				media_kind,
				source_url,
				thumbnail_url,
				mime_type,
				width,
				height,
				duration_ms,
				created_at,
				consumed_at,
				consumed_by_rating_id
			FROM review_media_uploads
			WHERE confirmed_upload_id IN (?)
			FOR UPDATE
		`,
		confirmedUploadIDs,
	)
	if err != nil {
		return nil, fmt.Errorf("build confirmed uploads query: %w", err)
	}
	query = tx.Rebind(query)

	var uploads []*models.ConfirmedReviewUpload
	if err := tx.SelectContext(ctx, &uploads, query, args...); err != nil {
		return nil, fmt.Errorf("get confirmed uploads: %w", err)
	}

	result := make(map[uuid.UUID]*models.ConfirmedReviewUpload, len(uploads))
	for _, upload := range uploads {
		result[upload.ConfirmedUploadID] = upload
	}
	return result, nil
}

func (r *RatingRepository) MarkConfirmedUploadsConsumedTx(
	ctx context.Context,
	tx *sqlx.Tx,
	confirmedUploadIDs []uuid.UUID,
	ratingID uuid.UUID,
) error {
	if len(confirmedUploadIDs) == 0 {
		return nil
	}
	query, args, err := sqlx.In(
		`
			UPDATE review_media_uploads
			SET consumed_at = NOW(),
			    consumed_by_rating_id = ?
			WHERE confirmed_upload_id IN (?)
		`,
		ratingID,
		confirmedUploadIDs,
	)
	if err != nil {
		return fmt.Errorf("build consume confirmed uploads query: %w", err)
	}
	query = tx.Rebind(query)
	if _, err := tx.ExecContext(ctx, query, args...); err != nil {
		return fmt.Errorf("consume confirmed uploads: %w", err)
	}
	return nil
}

func (r *RatingRepository) SetFeedbackVoteTx(
	ctx context.Context,
	tx *sqlx.Tx,
	ratingID uuid.UUID,
	voterID uuid.UUID,
	vote string,
) (*models.RatingFeedbackSummary, error) {
	var existingVote string
	err := tx.GetContext(
		ctx,
		&existingVote,
		`
			SELECT vote
			FROM rating_feedback_votes
			WHERE rating_id = $1
			  AND voter_id = $2
			FOR UPDATE
		`,
		ratingID,
		voterID,
	)
	if err != nil && err != sql.ErrNoRows {
		return nil, fmt.Errorf("get existing feedback vote: %w", err)
	}
	if err == sql.ErrNoRows {
		existingVote = ""
	}

	helpfulDelta, notHelpfulDelta := feedbackVoteDelta(existingVote, vote)

	switch {
	case vote == "":
		if existingVote != "" {
			if _, err := tx.ExecContext(
				ctx,
				`DELETE FROM rating_feedback_votes WHERE rating_id = $1 AND voter_id = $2`,
				ratingID,
				voterID,
			); err != nil {
				return nil, fmt.Errorf("delete feedback vote: %w", err)
			}
		}
	case existingVote == "":
		if _, err := tx.ExecContext(
			ctx,
			`
				INSERT INTO rating_feedback_votes (rating_id, voter_id, vote, created_at, updated_at)
				VALUES ($1, $2, $3, NOW(), NOW())
			`,
			ratingID,
			voterID,
			vote,
		); err != nil {
			return nil, fmt.Errorf("insert feedback vote: %w", err)
		}
	default:
		if _, err := tx.ExecContext(
			ctx,
			`
				UPDATE rating_feedback_votes
				SET vote = $3,
				    updated_at = NOW()
				WHERE rating_id = $1
				  AND voter_id = $2
			`,
			ratingID,
			voterID,
			vote,
		); err != nil {
			return nil, fmt.Errorf("update feedback vote: %w", err)
		}
	}

	if helpfulDelta != 0 || notHelpfulDelta != 0 {
		if _, err := tx.ExecContext(
			ctx,
			`
				UPDATE ratings
				SET helpful_count = helpful_count + $2,
				    not_helpful_count = not_helpful_count + $3
				WHERE id = $1
			`,
			ratingID,
			helpfulDelta,
			notHelpfulDelta,
		); err != nil {
			return nil, fmt.Errorf("update feedback counts: %w", err)
		}
	}

	var counts struct {
		HelpfulCount    int `db:"helpful_count"`
		NotHelpfulCount int `db:"not_helpful_count"`
	}
	if err := tx.GetContext(
		ctx,
		&counts,
		`SELECT helpful_count, not_helpful_count FROM ratings WHERE id = $1`,
		ratingID,
	); err != nil {
		return nil, fmt.Errorf("get feedback counts: %w", err)
	}

	return &models.RatingFeedbackSummary{
		HelpfulCount:    counts.HelpfulCount,
		NotHelpfulCount: counts.NotHelpfulCount,
		ViewerVote:      vote,
	}, nil
}

func (r *RatingRepository) GetViewerVotesForRatings(
	ctx context.Context,
	viewerID uuid.UUID,
	ratingIDs []uuid.UUID,
) (map[uuid.UUID]string, error) {
	if viewerID == uuid.Nil || len(ratingIDs) == 0 {
		return map[uuid.UUID]string{}, nil
	}

	query, args, err := sqlx.In(
		`
			SELECT rating_id, vote
			FROM rating_feedback_votes
			WHERE voter_id = ?
			  AND rating_id IN (?)
		`,
		viewerID,
		ratingIDs,
	)
	if err != nil {
		return nil, fmt.Errorf("build viewer votes query: %w", err)
	}
	query = r.db.Rebind(query)

	type row struct {
		RatingID uuid.UUID `db:"rating_id"`
		Vote     string    `db:"vote"`
	}
	var rows []row
	if err := r.db.SelectContext(ctx, &rows, query, args...); err != nil {
		return nil, fmt.Errorf("get viewer votes: %w", err)
	}

	result := make(map[uuid.UUID]string, len(rows))
	for _, item := range rows {
		result[item.RatingID] = item.Vote
	}
	return result, nil
}

func (r *RatingRepository) hydrateMedia(ctx context.Context, ratings []*models.Rating) error {
	if len(ratings) == 0 {
		return nil
	}

	ratingIDs := make([]uuid.UUID, 0, len(ratings))
	for _, rating := range ratings {
		if rating == nil || rating.ID == uuid.Nil {
			continue
		}
		ratingIDs = append(ratingIDs, rating.ID)
	}
	if len(ratingIDs) == 0 {
		return nil
	}

	query, args, err := sqlx.In(
		`
			SELECT
				id,
				rating_id,
				kind,
				source_url,
				thumbnail_url,
				mime_type,
				width,
				height,
				duration_ms,
				sort_order,
				created_at
			FROM review_media
			WHERE rating_id IN (?)
			ORDER BY sort_order ASC, created_at ASC, id ASC
		`,
		ratingIDs,
	)
	if err != nil {
		return fmt.Errorf("build review media query: %w", err)
	}
	query = r.db.Rebind(query)

	var media []*models.ReviewMedia
	if err := r.db.SelectContext(ctx, &media, query, args...); err != nil {
		return fmt.Errorf("get review media: %w", err)
	}

	byRating := make(map[uuid.UUID][]*models.ReviewMedia, len(ratingIDs))
	for _, item := range media {
		byRating[item.RatingID] = append(byRating[item.RatingID], item)
	}
	for _, rating := range ratings {
		if rating == nil {
			continue
		}
		rating.Media = byRating[rating.ID]
	}
	return nil
}

func normalizePage(page int, pageSize int) (int, int) {
	if page < 1 {
		page = 1
	}
	if pageSize < 1 {
		pageSize = 20
	}
	if pageSize > 100 {
		pageSize = 100
	}
	return page, pageSize
}

func feedbackVoteDelta(previousVote string, nextVote string) (int, int) {
	helpfulDelta := 0
	notHelpfulDelta := 0

	switch previousVote {
	case models.RatingFeedbackVoteHelpful:
		helpfulDelta--
	case models.RatingFeedbackVoteNotHelpful:
		notHelpfulDelta--
	}

	switch nextVote {
	case models.RatingFeedbackVoteHelpful:
		helpfulDelta++
	case models.RatingFeedbackVoteNotHelpful:
		notHelpfulDelta++
	}

	return helpfulDelta, notHelpfulDelta
}
