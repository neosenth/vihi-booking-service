package repository

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// RatingRepository handles rating database operations
type RatingRepository struct {
	db *sqlx.DB
}

// NewRatingRepository creates a new rating repository
func NewRatingRepository(db *sqlx.DB) *RatingRepository {
	return &RatingRepository{db: db}
}

// Create inserts a new rating.
func (r *RatingRepository) Create(ctx context.Context, rating *models.Rating) (*models.Rating, error) {
	return r.create(ctx, r.db, rating)
}

func (r *RatingRepository) CreateTx(ctx context.Context, tx *sqlx.Tx, rating *models.Rating) (*models.Rating, error) {
	return r.create(ctx, tx, rating)
}

func (r *RatingRepository) create(ctx context.Context, exec dbExecutor, rating *models.Rating) (*models.Rating, error) {
	query := `
		INSERT INTO ratings (gig_id, rater_id, rated_user_id, rater_role, score, review_text, photo_urls, video_urls)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING id, gig_id, rater_id, rated_user_id, rater_role, score, review_text, photo_urls, video_urls, created_at`

	created := &models.Rating{}
	err := exec.QueryRowxContext(ctx, query,
		rating.GigID, rating.RaterID, rating.RatedUserID, rating.RaterRole,
		rating.Score, rating.ReviewText, rating.PhotoURLs, rating.VideoURLs,
	).StructScan(created)
	if err != nil {
		return nil, fmt.Errorf("create rating: %w", err)
	}
	return created, nil
}

func (r *RatingRepository) GetByID(ctx context.Context, ratingID uuid.UUID) (*models.Rating, error) {
	query := `
		SELECT id, gig_id, rater_id, rated_user_id, rater_role, score, review_text, photo_urls, video_urls, created_at
		FROM ratings
		WHERE id = $1`

	rating := &models.Rating{}
	if err := r.db.GetContext(ctx, rating, query, ratingID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get rating by id: %w", err)
	}
	return rating, nil
}

// GetByGigID returns all ratings for a gig.
func (r *RatingRepository) GetByGigID(ctx context.Context, gigID uuid.UUID) ([]*models.Rating, error) {
	ratings, _, err := r.GetByGigIDPaginated(ctx, gigID, 1, 100)
	return ratings, err
}

// GetByGigIDPaginated returns ratings for a gig with paging.
func (r *RatingRepository) GetByGigIDPaginated(
	ctx context.Context,
	gigID uuid.UUID,
	page int,
	pageSize int,
) ([]*models.Rating, int64, error) {
	if page < 1 {
		page = 1
	}
	if pageSize < 1 {
		pageSize = 20
	}
	if pageSize > 100 {
		pageSize = 100
	}
	offset := (page - 1) * pageSize

	var total int64
	if err := r.db.GetContext(ctx, &total, `SELECT COUNT(*) FROM ratings WHERE gig_id = $1`, gigID); err != nil {
		return nil, 0, fmt.Errorf("count ratings by gig: %w", err)
	}

	query := `
		SELECT id, gig_id, rater_id, rated_user_id, rater_role, score, review_text, photo_urls, video_urls, created_at
		FROM ratings WHERE gig_id = $1
		ORDER BY created_at DESC
		LIMIT $2 OFFSET $3`

	var ratings []*models.Rating
	if err := r.db.SelectContext(ctx, &ratings, query, gigID, pageSize, offset); err != nil {
		return nil, 0, fmt.Errorf("get ratings by gig: %w", err)
	}
	return ratings, total, nil
}

// GetByRatedUserIDPaginated returns ratings received by a user with paging.
func (r *RatingRepository) GetByRatedUserIDPaginated(
	ctx context.Context,
	ratedUserID uuid.UUID,
	page int,
	pageSize int,
	reviewsOnly bool,
	sortOrder string,
) ([]*models.Rating, int64, error) {
	if page < 1 {
		page = 1
	}
	if pageSize < 1 {
		pageSize = 20
	}
	if pageSize > 100 {
		pageSize = 100
	}
	offset := (page - 1) * pageSize

	reviewFilter := ""
	if reviewsOnly {
		reviewFilter = `
			AND (
				NULLIF(BTRIM(COALESCE(review_text, '')), '') IS NOT NULL
				OR COALESCE(array_length(photo_urls, 1), 0) > 0
				OR COALESCE(array_length(video_urls, 1), 0) > 0
			)`
	}
	orderBy := "DESC"
	if strings.EqualFold(strings.TrimSpace(sortOrder), models.RatingSortOrderOldest) {
		orderBy = "ASC"
	}

	var total int64
	countQuery := `
		SELECT COUNT(*)
		FROM ratings
		WHERE rated_user_id = $1` + reviewFilter
	if err := r.db.GetContext(ctx, &total, countQuery, ratedUserID); err != nil {
		return nil, 0, fmt.Errorf("count ratings by rated user: %w", err)
	}

	query := `
		SELECT id, gig_id, rater_id, rated_user_id, rater_role, score, review_text, photo_urls, video_urls, created_at
		FROM ratings
		WHERE rated_user_id = $1` + reviewFilter + `
		ORDER BY created_at ` + orderBy + `
		LIMIT $2 OFFSET $3`

	var ratings []*models.Rating
	if err := r.db.SelectContext(ctx, &ratings, query, ratedUserID, pageSize, offset); err != nil {
		return nil, 0, fmt.Errorf("get ratings by rated user: %w", err)
	}
	return ratings, total, nil
}

// ExistsByGigAndRater checks if a user already rated a specific gig.
func (r *RatingRepository) ExistsByGigAndRater(ctx context.Context, gigID, raterID uuid.UUID) (bool, error) {
	var exists bool
	err := r.db.GetContext(ctx, &exists,
		`SELECT EXISTS(SELECT 1 FROM ratings WHERE gig_id = $1 AND rater_id = $2)`, gigID, raterID)
	return exists, err
}

// GetUserRatingSummary returns aggregated rating data for a user.
// Returns one row even when the user has no ratings (so cancellation_count and completed_gigs counts are correct).
func (r *RatingRepository) GetUserRatingSummary(ctx context.Context, userID uuid.UUID) (*models.UserRatingSummary, error) {
	query := `
		SELECT
			$1::uuid AS user_id,
			COALESCE((SELECT AVG(score) FROM ratings WHERE rated_user_id = $1), 0) AS avg_rating,
			(SELECT COUNT(*) FROM ratings WHERE rated_user_id = $1) AS total_ratings,
			(SELECT COUNT(*) FROM gigs WHERE hired_user_id = $1 AND status = 'completed') AS completed_gigs_as_pro,
			(SELECT COUNT(*) FROM gigs WHERE client_id = $1 AND status = 'completed') AS completed_gigs_as_client,
			(SELECT COUNT(*) FROM cancellation_records WHERE user_id = $1) AS cancellation_count,
			(
				SELECT COUNT(*)
				FROM ratings
				WHERE rated_user_id = $1
				  AND (
					NULLIF(BTRIM(COALESCE(review_text, '')), '') IS NOT NULL
					OR COALESCE(array_length(photo_urls, 1), 0) > 0
					OR COALESCE(array_length(video_urls, 1), 0) > 0
				  )
			) AS total_reviews,
			(SELECT COUNT(*) FROM ratings WHERE rated_user_id = $1 AND score = 5) AS five_star_count,
			(SELECT COUNT(*) FROM ratings WHERE rated_user_id = $1 AND score = 4) AS four_star_count,
			(SELECT COUNT(*) FROM ratings WHERE rated_user_id = $1 AND score = 3) AS three_star_count,
			(SELECT COUNT(*) FROM ratings WHERE rated_user_id = $1 AND score = 2) AS two_star_count,
			(SELECT COUNT(*) FROM ratings WHERE rated_user_id = $1 AND score = 1) AS one_star_count`

	summary := &models.UserRatingSummary{}
	if err := r.db.GetContext(ctx, summary, query, userID); err != nil {
		if err == sql.ErrNoRows {
			return &models.UserRatingSummary{UserID: userID}, nil
		}
		return nil, fmt.Errorf("get user rating summary: %w", err)
	}
	return summary, nil
}
