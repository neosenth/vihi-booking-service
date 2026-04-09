package models

import (
	"database/sql"
	"time"

	"github.com/google/uuid"
)

// Gig status constants
const (
	GigStatusOpen      = "open"
	GigStatusHired     = "hired"
	GigStatusCompleted = "completed"
	GigStatusCancelled = "cancelled"
	GigStatusExpired   = "expired"
)

// Gig type constants
const (
	GigTypeOnSite = "on_site"
	GigTypeRemote = "remote"
	GigTypeHybrid = "hybrid"
)

// Gig urgency constants
const (
	GigUrgencyRegular      = "regular"
	GigUrgencyHighPriority = "high_priority"
	GigUrgencyUrgent       = "urgent"
)

// Gig represents a gig posting.
type Gig struct {
	ID        uuid.UUID `db:"id"`
	ContentID uuid.UUID `db:"content_id"`
	ClientID  uuid.UUID `db:"client_id"`

	Title       string         `db:"title"`
	Description sql.NullString `db:"description"`
	Tags        StringArray    `db:"tags"`
	GigType     string         `db:"gig_type"`
	Urgency     string         `db:"urgency"`

	EstimatedPrice sql.NullInt64 `db:"estimated_price"`
	AcceptedPrice  sql.NullInt64 `db:"accepted_price"`
	Currency       string        `db:"currency"`

	LocationLat     sql.NullFloat64 `db:"location_lat"`
	LocationLng     sql.NullFloat64 `db:"location_lng"`
	LocationName    sql.NullString  `db:"location_name"`
	ServiceRadiusKm sql.NullFloat64 `db:"service_radius_km"`

	Deadline          sql.NullTime   `db:"deadline"`
	GigStartBy        sql.NullTime   `db:"gig_start_by"`
	GigEndBy          sql.NullTime   `db:"gig_end_by"`
	EstimatedDuration sql.NullString `db:"estimated_duration"`

	Status             string        `db:"status"`
	TotalQuoteCount    int           `db:"total_quote_count"`
	AcceptedQuoteCount int           `db:"accepted_quote_count"`
	HiredQuoteID       uuid.NullUUID `db:"hired_quote_id"`
	HiredUserID        uuid.NullUUID `db:"hired_user_id"`

	CreatedAt   time.Time    `db:"created_at"`
	UpdatedAt   time.Time    `db:"updated_at"`
	CompletedAt sql.NullTime `db:"completed_at"`
	CancelledAt sql.NullTime `db:"cancelled_at"`
}
