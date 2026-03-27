package models

import (
	"database/sql"
	"time"

	"github.com/google/uuid"
)

// Job status constants
const (
	JobStatusOpen      = "open"
	JobStatusHired     = "hired"
	JobStatusCompleted = "completed"
	JobStatusCancelled = "cancelled"
	JobStatusExpired   = "expired"
)

// Job type constants
const (
	JobTypeOnSite = "on_site"
	JobTypeRemote = "remote"
	JobTypeHybrid = "hybrid"
)

// Job urgency constants
const (
	JobUrgencyNormal   = "normal"
	JobUrgencyUrgent   = "urgent"
	JobUrgencyFlexible = "flexible"
)

// Job represents a gig job posting
type Job struct {
	ID        uuid.UUID `db:"id"`
	ContentID uuid.UUID `db:"content_id"`
	PosterID  uuid.UUID `db:"poster_id"`

	Title       string         `db:"title"`
	Description sql.NullString `db:"description"`
	Tags        StringArray    `db:"tags"`
	JobType     string         `db:"job_type"`
	Urgency     string         `db:"urgency"`

	EstimatedPrice sql.NullInt64 `db:"estimated_price"`
	AcceptedPrice  sql.NullInt64 `db:"accepted_price"`
	Currency       string        `db:"currency"`

	LocationLat     sql.NullFloat64 `db:"location_lat"`
	LocationLng     sql.NullFloat64 `db:"location_lng"`
	LocationName    sql.NullString  `db:"location_name"`
	ServiceRadiusKm sql.NullFloat64 `db:"service_radius_km"`

	Deadline          sql.NullTime   `db:"deadline"`
	JobStartBy        sql.NullTime   `db:"job_start_by"`
	JobEndBy          sql.NullTime   `db:"job_end_by"`
	EstimatedDuration sql.NullString `db:"estimated_duration"`

	Status           string        `db:"status"`
	TotalBidCount    int           `db:"total_bid_count"`
	AcceptedBidCount int           `db:"accepted_bid_count"`
	HiredBidID       uuid.NullUUID `db:"hired_bid_id"`
	HiredUserID      uuid.NullUUID `db:"hired_user_id"`

	CreatedAt   time.Time    `db:"created_at"`
	UpdatedAt   time.Time    `db:"updated_at"`
	CompletedAt sql.NullTime `db:"completed_at"`
	CancelledAt sql.NullTime `db:"cancelled_at"`
}
