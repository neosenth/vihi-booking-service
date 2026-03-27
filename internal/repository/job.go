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

// JobRepository handles job database operations
type JobRepository struct {
	db *sqlx.DB
}

// NewJobRepository creates a new job repository
func NewJobRepository(db *sqlx.DB) *JobRepository {
	return &JobRepository{db: db}
}

// Create inserts a new job and returns the created job
func (r *JobRepository) Create(ctx context.Context, job *models.Job) (*models.Job, error) {
	return r.create(ctx, r.db, job)
}

func (r *JobRepository) CreateTx(ctx context.Context, tx *sqlx.Tx, job *models.Job) (*models.Job, error) {
	return r.create(ctx, tx, job)
}

func (r *JobRepository) create(ctx context.Context, exec dbExecutor, job *models.Job) (*models.Job, error) {
	query := `
		INSERT INTO jobs (
			content_id, poster_id, title, description, tags, job_type, urgency,
			estimated_price, accepted_price, currency,
			location_lat, location_lng, location_name, service_radius_km,
			location,
			deadline, job_start_by, job_end_by, estimated_duration,
			status
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7,
			$8, $9, $10,
			$11, $12, $13, $14,
			CASE WHEN $11::double precision IS NOT NULL AND $12::double precision IS NOT NULL
				THEN ST_SetSRID(ST_MakePoint($12::double precision, $11::double precision), 4326)::geometry
				ELSE NULL
			END,
			$15, $16, $17, $18,
			$19
		)
		RETURNING id, content_id, poster_id, title, description, tags, job_type, urgency,
			estimated_price, accepted_price, currency,
			location_lat, location_lng, location_name, service_radius_km,
			deadline, job_start_by, job_end_by, estimated_duration,
			status, total_bid_count, accepted_bid_count, hired_bid_id, hired_user_id,
			created_at, updated_at, completed_at, cancelled_at`

	created := &models.Job{}
	err := exec.QueryRowxContext(ctx, query,
		job.ContentID, job.PosterID, job.Title, job.Description, job.Tags, job.JobType, job.Urgency,
		job.EstimatedPrice, job.AcceptedPrice, job.Currency,
		job.LocationLat, job.LocationLng, job.LocationName, job.ServiceRadiusKm,
		job.Deadline, job.JobStartBy, job.JobEndBy, job.EstimatedDuration,
		job.Status,
	).StructScan(created)
	if err != nil {
		return nil, fmt.Errorf("create job: %w", err)
	}
	return created, nil
}

// GetByID retrieves a job by ID
func (r *JobRepository) GetByID(ctx context.Context, id uuid.UUID) (*models.Job, error) {
	query := `
		SELECT id, content_id, poster_id, title, description, tags, job_type, urgency,
			estimated_price, accepted_price, currency,
			location_lat, location_lng, location_name, service_radius_km,
			deadline, job_start_by, job_end_by, estimated_duration,
			status, total_bid_count, accepted_bid_count, hired_bid_id, hired_user_id,
			created_at, updated_at, completed_at, cancelled_at
		FROM jobs WHERE id = $1`

	job := &models.Job{}
	if err := r.db.GetContext(ctx, job, query, id); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get job by id: %w", err)
	}
	return job, nil
}

// GetByContentID retrieves a job by content ID.
func (r *JobRepository) GetByContentID(ctx context.Context, contentID uuid.UUID) (*models.Job, error) {
	query := `
		SELECT id, content_id, poster_id, title, description, tags, job_type, urgency,
			estimated_price, accepted_price, currency,
			location_lat, location_lng, location_name, service_radius_km,
			deadline, job_start_by, job_end_by, estimated_duration,
			status, total_bid_count, accepted_bid_count, hired_bid_id, hired_user_id,
			created_at, updated_at, completed_at, cancelled_at
		FROM jobs WHERE content_id = $1`

	job := &models.Job{}
	if err := r.db.GetContext(ctx, job, query, contentID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get job by content id: %w", err)
	}
	return job, nil
}

// Update updates a job's editable fields (only while status is OPEN)
func (r *JobRepository) Update(ctx context.Context, job *models.Job) (*models.Job, error) {
	return r.update(ctx, r.db, job)
}

func (r *JobRepository) UpdateTx(ctx context.Context, tx *sqlx.Tx, job *models.Job) (*models.Job, error) {
	return r.update(ctx, tx, job)
}

func (r *JobRepository) update(ctx context.Context, exec dbExecutor, job *models.Job) (*models.Job, error) {
	query := `
		UPDATE jobs SET
			title = $2,
			description = $3,
			tags = $4,
			job_type = $5,
			urgency = $6,
			estimated_price = $7,
			accepted_price = $8,
			currency = $9,
			location_lat = $10,
			location_lng = $11,
			location_name = $12,
			service_radius_km = $13,
			location = CASE WHEN $10::double precision IS NOT NULL AND $11::double precision IS NOT NULL
				THEN ST_SetSRID(ST_MakePoint($11::double precision, $10::double precision), 4326)::geometry
				ELSE NULL
			END,
			deadline = $14,
			job_start_by = $15,
			job_end_by = $16,
			estimated_duration = $17
		WHERE id = $1 AND status = 'open'
		RETURNING id, content_id, poster_id, title, description, tags, job_type, urgency,
			estimated_price, accepted_price, currency,
			location_lat, location_lng, location_name, service_radius_km,
			deadline, job_start_by, job_end_by, estimated_duration,
			status, total_bid_count, accepted_bid_count, hired_bid_id, hired_user_id,
			created_at, updated_at, completed_at, cancelled_at`

	updated := &models.Job{}
	err := exec.QueryRowxContext(ctx, query,
		job.ID, job.Title, job.Description, job.Tags, job.JobType, job.Urgency,
		job.EstimatedPrice, job.AcceptedPrice, job.Currency,
		job.LocationLat, job.LocationLng, job.LocationName, job.ServiceRadiusKm,
		job.Deadline, job.JobStartBy, job.JobEndBy, job.EstimatedDuration,
	).StructScan(updated)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("update job: %w", err)
	}
	return updated, nil
}

// UpdateStatus updates a job's status
func (r *JobRepository) UpdateStatus(ctx context.Context, id uuid.UUID, status string) error {
	return r.updateStatus(ctx, r.db, id, status)
}

func (r *JobRepository) UpdateStatusTx(ctx context.Context, tx *sqlx.Tx, id uuid.UUID, status string) error {
	return r.updateStatus(ctx, tx, id, status)
}

func (r *JobRepository) updateStatus(ctx context.Context, exec dbExecutor, id uuid.UUID, status string) error {
	var extraCols string
	switch status {
	case models.JobStatusCompleted:
		extraCols = ", completed_at = NOW()"
	case models.JobStatusCancelled:
		extraCols = ", cancelled_at = NOW()"
	}

	query := fmt.Sprintf("UPDATE jobs SET status = $2%s WHERE id = $1", extraCols)
	result, err := exec.ExecContext(ctx, query, id, status)
	if err != nil {
		return fmt.Errorf("update job status: %w", err)
	}
	if rowsAffected(result) == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// SetHired sets hired_bid_id, hired_user_id, and status=hired
func (r *JobRepository) SetHired(ctx context.Context, jobID, bidID, workerID uuid.UUID, acceptedPrice int64) error {
	query := `UPDATE jobs SET status = 'hired', hired_bid_id = $2, hired_user_id = $3, accepted_price = $4 WHERE id = $1 AND status = 'open'`
	result, err := r.db.ExecContext(ctx, query, jobID, bidID, workerID, acceptedPrice)
	if err != nil {
		return fmt.Errorf("set job hired: %w", err)
	}
	rows, _ := result.RowsAffected()
	if rows == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func (r *JobRepository) SetHiredTx(ctx context.Context, tx *sqlx.Tx, jobID, bidID, workerID uuid.UUID, acceptedPrice int64) error {
	query := `UPDATE jobs SET status = 'hired', hired_bid_id = $2, hired_user_id = $3, accepted_price = $4 WHERE id = $1 AND status = 'open'`
	result, err := tx.ExecContext(ctx, query, jobID, bidID, workerID, acceptedPrice)
	if err != nil {
		return fmt.Errorf("set job hired tx: %w", err)
	}
	if rowsAffected(result) == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// ClearHired clears hired state and sets job back to OPEN (e.g. when worker cancels after hire)
func (r *JobRepository) ClearHired(ctx context.Context, jobID uuid.UUID) error {
	query := `UPDATE jobs SET status = 'open', hired_bid_id = NULL, hired_user_id = NULL, accepted_price = NULL WHERE id = $1 AND status = 'hired'`
	result, err := r.db.ExecContext(ctx, query, jobID)
	if err != nil {
		return fmt.Errorf("clear job hired: %w", err)
	}
	rows, _ := result.RowsAffected()
	if rows == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func (r *JobRepository) ClearHiredTx(ctx context.Context, tx *sqlx.Tx, jobID uuid.UUID) error {
	query := `UPDATE jobs SET status = 'open', hired_bid_id = NULL, hired_user_id = NULL, accepted_price = NULL WHERE id = $1 AND status = 'hired'`
	result, err := tx.ExecContext(ctx, query, jobID)
	if err != nil {
		return fmt.Errorf("clear job hired tx: %w", err)
	}
	if rowsAffected(result) == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// ClearHiredWithStatus clears hired state and sets the explicit target status.
func (r *JobRepository) ClearHiredWithStatus(ctx context.Context, jobID uuid.UUID, status string) error {
	query := `UPDATE jobs
		SET status = $2, hired_bid_id = NULL, hired_user_id = NULL, accepted_price = NULL
		WHERE id = $1 AND status = 'hired'`
	result, err := r.db.ExecContext(ctx, query, jobID, status)
	if err != nil {
		return fmt.Errorf("clear job hired with status: %w", err)
	}
	rows, _ := result.RowsAffected()
	if rows == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func (r *JobRepository) ClearHiredWithStatusTx(ctx context.Context, tx *sqlx.Tx, jobID uuid.UUID, status string) error {
	query := `UPDATE jobs
		SET status = $2, hired_bid_id = NULL, hired_user_id = NULL, accepted_price = NULL
		WHERE id = $1 AND status = 'hired'`
	result, err := tx.ExecContext(ctx, query, jobID, status)
	if err != nil {
		return fmt.Errorf("clear job hired with status tx: %w", err)
	}
	if rowsAffected(result) == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// ExpireJobsWithDeadlineBefore sets status to expired for all open jobs with deadline < before.
// Returns the number of jobs expired. Bid quota is not refunded on expiry (per product spec).
func (r *JobRepository) ExpireJobsWithDeadlineBefore(ctx context.Context, before time.Time) (int64, error) {
	query := `UPDATE jobs SET status = $2 WHERE status = 'open' AND deadline IS NOT NULL AND deadline < $1`
	result, err := r.db.ExecContext(ctx, query, before, models.JobStatusExpired)
	if err != nil {
		return 0, fmt.Errorf("expire jobs: %w", err)
	}
	return result.RowsAffected()
}

// IncrementBidCount atomically increments total_bid_count
func (r *JobRepository) IncrementBidCount(ctx context.Context, jobID uuid.UUID) error {
	_, err := r.db.ExecContext(ctx, `UPDATE jobs SET total_bid_count = total_bid_count + 1 WHERE id = $1`, jobID)
	return err
}

// IncrementAcceptedBidCount atomically increments accepted_bid_count
func (r *JobRepository) IncrementAcceptedBidCount(ctx context.Context, jobID uuid.UUID) error {
	_, err := r.db.ExecContext(ctx, `UPDATE jobs SET accepted_bid_count = accepted_bid_count + 1 WHERE id = $1`, jobID)
	return err
}

func (r *JobRepository) IncrementAcceptedBidCountTx(ctx context.Context, tx *sqlx.Tx, jobID uuid.UUID) error {
	_, err := tx.ExecContext(ctx, `UPDATE jobs SET accepted_bid_count = accepted_bid_count + 1 WHERE id = $1`, jobID)
	if err != nil {
		return fmt.Errorf("increment accepted bid count tx: %w", err)
	}
	return nil
}

// DecrementAcceptedBidCountBy decrements accepted_bid_count by count, floored at 0.
func (r *JobRepository) DecrementAcceptedBidCountBy(ctx context.Context, jobID uuid.UUID, count int) error {
	if count <= 0 {
		return nil
	}
	_, err := r.db.ExecContext(ctx, `UPDATE jobs SET accepted_bid_count = GREATEST(0, accepted_bid_count - $2) WHERE id = $1`, jobID, count)
	return err
}

func (r *JobRepository) DecrementAcceptedBidCountByTx(ctx context.Context, tx *sqlx.Tx, jobID uuid.UUID, count int) error {
	if count <= 0 {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE jobs SET accepted_bid_count = GREATEST(0, accepted_bid_count - $2) WHERE id = $1`, jobID, count); err != nil {
		return fmt.Errorf("decrement accepted bid count tx: %w", err)
	}
	return nil
}

func (r *JobRepository) MarkCompletedTx(ctx context.Context, tx *sqlx.Tx, jobID uuid.UUID) error {
	result, err := tx.ExecContext(ctx, `UPDATE jobs SET status = 'completed', completed_at = NOW() WHERE id = $1 AND status = 'hired'`, jobID)
	if err != nil {
		return fmt.Errorf("mark job completed tx: %w", err)
	}
	if rowsAffected(result) == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// DeleteByID hard-deletes a job row. Intended for compensating create failures.
func (r *JobRepository) DeleteByID(ctx context.Context, id uuid.UUID) error {
	_, err := r.db.ExecContext(ctx, `DELETE FROM jobs WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete job: %w", err)
	}
	return nil
}

// ListByPosterID lists jobs for a poster with optional status filter
func (r *JobRepository) ListByPosterID(ctx context.Context, posterID uuid.UUID, status string, page, pageSize int) ([]*models.Job, int64, error) {
	var countArgs []interface{}
	countArgs = append(countArgs, posterID)
	countQuery := `SELECT COUNT(*) FROM jobs WHERE poster_id = $1`
	dataQuery := `
		SELECT id, content_id, poster_id, title, description, tags, job_type, urgency,
			estimated_price, accepted_price, currency,
			location_lat, location_lng, location_name, service_radius_km,
			deadline, job_start_by, job_end_by, estimated_duration,
			status, total_bid_count, accepted_bid_count, hired_bid_id, hired_user_id,
			created_at, updated_at, completed_at, cancelled_at
		FROM jobs WHERE poster_id = $1`

	if status != "" {
		countQuery += ` AND status = $2`
		dataQuery += ` AND status = $2`
		countArgs = append(countArgs, status)
	}

	var total int64
	if err := r.db.GetContext(ctx, &total, countQuery, countArgs...); err != nil {
		return nil, 0, fmt.Errorf("count poster jobs: %w", err)
	}

	dataQuery += ` ORDER BY created_at DESC LIMIT $` + fmt.Sprintf("%d", len(countArgs)+1) + ` OFFSET $` + fmt.Sprintf("%d", len(countArgs)+2)
	dataArgs := append(countArgs, pageSize, (page-1)*pageSize)

	var jobs []*models.Job
	if err := r.db.SelectContext(ctx, &jobs, dataQuery, dataArgs...); err != nil {
		return nil, 0, fmt.Errorf("list poster jobs: %w", err)
	}
	return jobs, total, nil
}

// CountPostedByPosterSince counts jobs posted by a user since a timestamp.
func (r *JobRepository) CountPostedByPosterSince(ctx context.Context, posterID uuid.UUID, since time.Time) (int64, error) {
	var count int64
	if err := r.db.GetContext(ctx, &count, `SELECT COUNT(*) FROM jobs WHERE poster_id = $1 AND created_at >= $2`, posterID, since); err != nil {
		return 0, fmt.Errorf("count poster jobs since: %w", err)
	}
	return count, nil
}

// SearchJobs searches jobs by query, tags, type, urgency, estimated price range.
func (r *JobRepository) SearchJobs(ctx context.Context, query string, tags []string, jobType, urgency string, estimatedPriceMin, estimatedPriceMax int64, page, pageSize int) ([]*models.Job, int64, error) {
	var conditions []string
	var args []interface{}
	argIdx := 1

	conditions = append(conditions, "status = 'open'")

	if query != "" {
		conditions = append(conditions, fmt.Sprintf("(title ILIKE $%d OR description ILIKE $%d)", argIdx, argIdx))
		args = append(args, "%"+query+"%")
		argIdx++
	}
	if len(tags) > 0 {
		conditions = append(conditions, fmt.Sprintf("tags && $%d", argIdx))
		args = append(args, models.StringArray(tags))
		argIdx++
	}
	if jobType != "" {
		conditions = append(conditions, fmt.Sprintf("job_type = $%d", argIdx))
		args = append(args, jobType)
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
	countQ := "SELECT COUNT(*) FROM jobs WHERE " + where
	if err := r.db.GetContext(ctx, &total, countQ, args...); err != nil {
		return nil, 0, fmt.Errorf("count search jobs: %w", err)
	}

	selectCols := `id, content_id, poster_id, title, description, tags, job_type, urgency,
		estimated_price, accepted_price, currency,
		location_lat, location_lng, location_name, service_radius_km,
		deadline, job_start_by, job_end_by, estimated_duration,
		status, total_bid_count, accepted_bid_count, hired_bid_id, hired_user_id,
		created_at, updated_at, completed_at, cancelled_at`

	dataQ := fmt.Sprintf("SELECT %s FROM jobs WHERE %s ORDER BY created_at DESC LIMIT $%d OFFSET $%d",
		selectCols, where, argIdx, argIdx+1)
	args = append(args, pageSize, (page-1)*pageSize)

	var jobs []*models.Job
	if err := r.db.SelectContext(ctx, &jobs, dataQ, args...); err != nil {
		return nil, 0, fmt.Errorf("search jobs: %w", err)
	}
	return jobs, total, nil
}

// GetNearbyJobs finds open jobs within a radius from a point
func (r *JobRepository) GetNearbyJobs(ctx context.Context, lat, lng, radiusKm float64, page, pageSize int) ([]*models.Job, int64, error) {
	radiusMeters := radiusKm * 1000

	countQ := `SELECT COUNT(*) FROM jobs WHERE status = 'open' AND location IS NOT NULL
		AND ST_DWithin(location::geography, ST_SetSRID(ST_MakePoint($1, $2), 4326)::geography, $3)`

	var total int64
	if err := r.db.GetContext(ctx, &total, countQ, lng, lat, radiusMeters); err != nil {
		return nil, 0, fmt.Errorf("count nearby jobs: %w", err)
	}

	dataQ := `
		SELECT id, content_id, poster_id, title, description, tags, job_type, urgency,
			estimated_price, accepted_price, currency,
			location_lat, location_lng, location_name, service_radius_km,
			deadline, job_start_by, job_end_by, estimated_duration,
			status, total_bid_count, accepted_bid_count, hired_bid_id, hired_user_id,
			created_at, updated_at, completed_at, cancelled_at
		FROM jobs
		WHERE status = 'open' AND location IS NOT NULL
			AND ST_DWithin(location::geography, ST_SetSRID(ST_MakePoint($1, $2), 4326)::geography, $3)
		ORDER BY ST_Distance(location::geography, ST_SetSRID(ST_MakePoint($1, $2), 4326)::geography)
		LIMIT $4 OFFSET $5`

	var jobs []*models.Job
	if err := r.db.SelectContext(ctx, &jobs, dataQ, lng, lat, radiusMeters, pageSize, (page-1)*pageSize); err != nil {
		return nil, 0, fmt.Errorf("get nearby jobs: %w", err)
	}
	return jobs, total, nil
}

// BatchGetByContentIDs retrieves jobs by multiple content IDs.
func (r *JobRepository) BatchGetByContentIDs(ctx context.Context, contentIDs []uuid.UUID) (map[uuid.UUID]*models.Job, error) {
	if len(contentIDs) == 0 {
		return make(map[uuid.UUID]*models.Job), nil
	}

	query, args, err := sqlx.In(`
		SELECT id, content_id, poster_id, title, description, tags, job_type, urgency,
			estimated_price, accepted_price, currency,
			location_lat, location_lng, location_name, service_radius_km,
			deadline, job_start_by, job_end_by, estimated_duration,
			status, total_bid_count, accepted_bid_count, hired_bid_id, hired_user_id,
			created_at, updated_at, completed_at, cancelled_at
		FROM jobs WHERE content_id IN (?)`, contentIDs)
	if err != nil {
		return nil, fmt.Errorf("batch get jobs by content ids: %w", err)
	}
	query = r.db.Rebind(query)

	var jobs []*models.Job
	if err := r.db.SelectContext(ctx, &jobs, query, args...); err != nil {
		return nil, fmt.Errorf("batch get jobs: %w", err)
	}

	result := make(map[uuid.UUID]*models.Job, len(jobs))
	for _, j := range jobs {
		result[j.ContentID] = j
	}
	return result, nil
}

// BatchGetByJobIDs retrieves jobs by multiple job IDs
func (r *JobRepository) BatchGetByJobIDs(ctx context.Context, jobIDs []uuid.UUID) (map[uuid.UUID]*models.Job, error) {
	if len(jobIDs) == 0 {
		return make(map[uuid.UUID]*models.Job), nil
	}

	query, args, err := sqlx.In(`
		SELECT id, content_id, poster_id, title, description, tags, job_type, urgency,
			estimated_price, accepted_price, currency,
			location_lat, location_lng, location_name, service_radius_km,
			deadline, job_start_by, job_end_by, estimated_duration,
			status, total_bid_count, accepted_bid_count, hired_bid_id, hired_user_id,
			created_at, updated_at, completed_at, cancelled_at
		FROM jobs WHERE id IN (?)`, jobIDs)
	if err != nil {
		return nil, fmt.Errorf("batch get jobs by job ids: %w", err)
	}
	query = r.db.Rebind(query)

	var jobs []*models.Job
	if err := r.db.SelectContext(ctx, &jobs, query, args...); err != nil {
		return nil, fmt.Errorf("batch get jobs: %w", err)
	}

	result := make(map[uuid.UUID]*models.Job, len(jobs))
	for _, j := range jobs {
		result[j.ID] = j
	}
	return result, nil
}
