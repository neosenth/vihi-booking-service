package models

import (
	"database/sql"
	"time"

	"github.com/google/uuid"
)

// Rating represents a post-gig rating (client ↔ pro)
type Rating struct {
	ID          uuid.UUID `db:"id"`
	GigID       uuid.UUID `db:"gig_id"`
	RaterID     uuid.UUID `db:"rater_id"`
	RatedUserID uuid.UUID `db:"rated_user_id"`
	RaterRole   string    `db:"rater_role"` // "client" or "pro"

	Score      int            `db:"score"` // 1-5
	ReviewText sql.NullString `db:"review_text"`
	PhotoURLs  StringArray    `db:"photo_urls"`
	VideoURLs  StringArray    `db:"video_urls"`

	CreatedAt time.Time `db:"created_at"`
	Rater     *RatingUserSummary
}

// Rater role constants
const (
	RaterRoleClient = "client"
	RaterRolePro    = "pro"
)

const (
	RatingSortOrderNewest = "newest"
	RatingSortOrderOldest = "oldest"
)

type RatingUserSummary struct {
	UserID      uuid.UUID
	Username    string
	DisplayName string
	AvatarURL   string
}

type RatingDistribution struct {
	FiveStarCount  int
	FourStarCount  int
	ThreeStarCount int
	TwoStarCount   int
	OneStarCount   int
}

// UserRatingSummary holds aggregated rating data for a user
type UserRatingSummary struct {
	UserID                uuid.UUID `db:"user_id"`
	AvgRating             float64   `db:"avg_rating"`
	TotalRatings          int       `db:"total_ratings"`
	CompletedGigsAsPro    int       `db:"completed_gigs_as_pro"`
	CompletedGigsAsClient int       `db:"completed_gigs_as_client"`
	CancellationCount     int       `db:"cancellation_count"`
	TotalReviews          int       `db:"total_reviews"`
	FiveStarCount         int       `db:"five_star_count"`
	FourStarCount         int       `db:"four_star_count"`
	ThreeStarCount        int       `db:"three_star_count"`
	TwoStarCount          int       `db:"two_star_count"`
	OneStarCount          int       `db:"one_star_count"`
}

func (s *UserRatingSummary) Distribution() *RatingDistribution {
	if s == nil {
		return nil
	}
	return &RatingDistribution{
		FiveStarCount:  s.FiveStarCount,
		FourStarCount:  s.FourStarCount,
		ThreeStarCount: s.ThreeStarCount,
		TwoStarCount:   s.TwoStarCount,
		OneStarCount:   s.OneStarCount,
	}
}
