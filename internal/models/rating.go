package models

import (
	"database/sql"
	"time"

	"github.com/google/uuid"
)

// Rating represents a post-gig rating (poster ↔ worker)
type Rating struct {
	ID          uuid.UUID `db:"id"`
	GigID       uuid.UUID `db:"gig_id"`
	RaterID     uuid.UUID `db:"rater_id"`
	RatedUserID uuid.UUID `db:"rated_user_id"`
	RaterRole   string    `db:"rater_role"` // "poster" or "worker"

	Score      int            `db:"score"` // 1-5
	ReviewText sql.NullString `db:"review_text"`
	PhotoURLs  StringArray    `db:"photo_urls"`
	VideoURLs  StringArray    `db:"video_urls"`

	CreatedAt time.Time `db:"created_at"`
}

// Rater role constants
const (
	RaterRolePoster = "poster"
	RaterRoleWorker = "worker"
)

// UserRatingSummary holds aggregated rating data for a user
type UserRatingSummary struct {
	UserID                uuid.UUID `db:"user_id"`
	AvgRating             float64   `db:"avg_rating"`
	TotalRatings          int       `db:"total_ratings"`
	CompletedGigsAsWorker int       `db:"completed_gigs_as_worker"`
	CompletedGigsAsPoster int       `db:"completed_gigs_as_poster"`
	CancellationCount     int       `db:"cancellation_count"`
}
