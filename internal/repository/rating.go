package repository

import (
	"context"
	"database/sql"
	"fmt"

	"git.xsenth.com/neosenth/vihi-job-service/internal/models"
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
		INSERT INTO ratings (job_id, rater_id, rated_user_id, rater_role, score, review_text, photo_urls, video_urls)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING id, job_id, rater_id, rated_user_id, rater_role, score, review_text, photo_urls, video_urls, created_at`

	created := &models.Rating{}
	err := exec.QueryRowxContext(ctx, query,
		rating.JobID, rating.RaterID, rating.RatedUserID, rating.RaterRole,
		rating.Score, rating.ReviewText, rating.PhotoURLs, rating.VideoURLs,
	).StructScan(created)
	if err != nil {
		return nil, fmt.Errorf("create rating: %w", err)
	}
	return created, nil
}

func (r *RatingRepository) GetByID(ctx context.Context, ratingID uuid.UUID) (*models.Rating, error) {
	query := `
		SELECT id, job_id, rater_id, rated_user_id, rater_role, score, review_text, photo_urls, video_urls, created_at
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

// GetByJobID returns all ratings for a job.
func (r *RatingRepository) GetByJobID(ctx context.Context, jobID uuid.UUID) ([]*models.Rating, error) {
	ratings, _, err := r.GetByJobIDPaginated(ctx, jobID, 1, 100)
	return ratings, err
}

// GetByJobIDPaginated returns ratings for a job with paging.
func (r *RatingRepository) GetByJobIDPaginated(
	ctx context.Context,
	jobID uuid.UUID,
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
	if err := r.db.GetContext(ctx, &total, `SELECT COUNT(*) FROM ratings WHERE job_id = $1`, jobID); err != nil {
		return nil, 0, fmt.Errorf("count ratings by job: %w", err)
	}

	query := `
		SELECT id, job_id, rater_id, rated_user_id, rater_role, score, review_text, photo_urls, video_urls, created_at
		FROM ratings WHERE job_id = $1
		ORDER BY created_at DESC
		LIMIT $2 OFFSET $3`

	var ratings []*models.Rating
	if err := r.db.SelectContext(ctx, &ratings, query, jobID, pageSize, offset); err != nil {
		return nil, 0, fmt.Errorf("get ratings by job: %w", err)
	}
	return ratings, total, nil
}

// GetByRatedUserIDPaginated returns ratings received by a user with paging.
func (r *RatingRepository) GetByRatedUserIDPaginated(
	ctx context.Context,
	ratedUserID uuid.UUID,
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
	if err := r.db.GetContext(ctx, &total, `SELECT COUNT(*) FROM ratings WHERE rated_user_id = $1`, ratedUserID); err != nil {
		return nil, 0, fmt.Errorf("count ratings by rated user: %w", err)
	}

	query := `
		SELECT id, job_id, rater_id, rated_user_id, rater_role, score, review_text, photo_urls, video_urls, created_at
		FROM ratings
		WHERE rated_user_id = $1
		ORDER BY created_at DESC
		LIMIT $2 OFFSET $3`

	var ratings []*models.Rating
	if err := r.db.SelectContext(ctx, &ratings, query, ratedUserID, pageSize, offset); err != nil {
		return nil, 0, fmt.Errorf("get ratings by rated user: %w", err)
	}
	return ratings, total, nil
}

// ExistsByJobAndRater checks if a user already rated a specific job.
func (r *RatingRepository) ExistsByJobAndRater(ctx context.Context, jobID, raterID uuid.UUID) (bool, error) {
	var exists bool
	err := r.db.GetContext(ctx, &exists,
		`SELECT EXISTS(SELECT 1 FROM ratings WHERE job_id = $1 AND rater_id = $2)`, jobID, raterID)
	return exists, err
}

// GetUserRatingSummary returns aggregated rating data for a user.
// Returns one row even when the user has no ratings (so cancellation_count and completed_jobs counts are correct).
func (r *RatingRepository) GetUserRatingSummary(ctx context.Context, userID uuid.UUID) (*models.UserRatingSummary, error) {
	query := `
		SELECT
			$1::uuid AS user_id,
			COALESCE((SELECT AVG(score) FROM ratings WHERE rated_user_id = $1), 0) AS avg_rating,
			(SELECT COUNT(*) FROM ratings WHERE rated_user_id = $1) AS total_ratings,
			(SELECT COUNT(*) FROM jobs WHERE hired_user_id = $1 AND status = 'completed') AS completed_jobs_as_worker,
			(SELECT COUNT(*) FROM jobs WHERE poster_id = $1 AND status = 'completed') AS completed_jobs_as_poster,
			(SELECT COUNT(*) FROM cancellation_records WHERE user_id = $1) AS cancellation_count`

	summary := &models.UserRatingSummary{}
	if err := r.db.GetContext(ctx, summary, query, userID); err != nil {
		if err == sql.ErrNoRows {
			return &models.UserRatingSummary{UserID: userID}, nil
		}
		return nil, fmt.Errorf("get user rating summary: %w", err)
	}
	return summary, nil
}
