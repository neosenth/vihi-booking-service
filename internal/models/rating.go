package models

import (
	"database/sql"
	"time"

	"github.com/google/uuid"
)

// Rating represents a post-gig rating (client ↔ pro)
type Rating struct {
	ID               uuid.UUID      `db:"id"`
	GigID            uuid.NullUUID  `db:"gig_id"`     // null for booking ratings
	BookingID        uuid.NullUUID  `db:"booking_id"` // null for legacy gig ratings
	RaterID          uuid.UUID      `db:"rater_id"`
	RatedUserID      uuid.UUID      `db:"rated_user_id"`
	RaterRole        string         `db:"rater_role"` // "client" or "pro"
	Score            int            `db:"score"`      // 1-5
	ReviewText       sql.NullString `db:"review_text"`
	CreatedAt        time.Time      `db:"created_at"`
	UpdatedAt        time.Time      `db:"updated_at"`
	DeletedAt        sql.NullTime   `db:"deleted_at"`
	DeletedBy        uuid.NullUUID  `db:"deleted_by"`
	HelpfulCount     int            `db:"helpful_count"`
	NotHelpfulCount  int            `db:"not_helpful_count"`
	Media            []*ReviewMedia
	Rater            *RatingUserSummary
	Feedback         *RatingFeedbackSummary
	ViewerPermission *RatingViewerPermissions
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

const (
	ReviewMediaKindImage = "image"
	ReviewMediaKindVideo = "video"
)

const (
	RatingFeedbackVoteHelpful    = "helpful"
	RatingFeedbackVoteNotHelpful = "not_helpful"
)

type ReviewMedia struct {
	ID           uuid.UUID `db:"id"`
	RatingID     uuid.UUID `db:"rating_id"`
	Kind         string    `db:"kind"`
	SourceURL    string    `db:"source_url"`
	ThumbnailURL string    `db:"thumbnail_url"`
	MimeType     string    `db:"mime_type"`
	Width        int       `db:"width"`
	Height       int       `db:"height"`
	DurationMs   int64     `db:"duration_ms"`
	SortOrder    int       `db:"sort_order"`
	CreatedAt    time.Time `db:"created_at"`
}

type ConfirmedReviewUpload struct {
	ConfirmedUploadID  uuid.UUID     `db:"confirmed_upload_id"`
	OwnerUserID        uuid.UUID     `db:"owner_user_id"`
	MediaKind          string        `db:"media_kind"`
	SourceURL          string        `db:"source_url"`
	ThumbnailURL       string        `db:"thumbnail_url"`
	MimeType           string        `db:"mime_type"`
	Width              int           `db:"width"`
	Height             int           `db:"height"`
	DurationMs         int64         `db:"duration_ms"`
	CreatedAt          time.Time     `db:"created_at"`
	ConsumedAt         sql.NullTime  `db:"consumed_at"`
	ConsumedByRatingID uuid.NullUUID `db:"consumed_by_rating_id"`
}

type RatingFeedbackSummary struct {
	HelpfulCount    int
	NotHelpfulCount int
	ViewerVote      string
}

type RatingViewerPermissions struct {
	CanEdit   bool
	CanDelete bool
	CanVote   bool
	CanReport bool
}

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
