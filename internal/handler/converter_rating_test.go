package handler

import (
	"database/sql"
	"testing"
	"time"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/google/uuid"
)

func TestRatingToProtoIncludesRaterSummary(t *testing.T) {
	rating := &models.Rating{
		ID:          uuid.MustParse("11111111-1111-1111-1111-111111111111"),
		GigID:       uuid.MustParse("22222222-2222-2222-2222-222222222222"),
		RaterID:     uuid.MustParse("33333333-3333-3333-3333-333333333333"),
		RatedUserID: uuid.MustParse("44444444-4444-4444-4444-444444444444"),
		RaterRole:   models.RaterRoleClient,
		Score:       5,
		ReviewText:  sql.NullString{String: "Excellent work", Valid: true},
		PhotoURLs:   models.StringArray{"https://cdn.example.com/photo.jpg"},
		VideoURLs:   models.StringArray{"https://cdn.example.com/video.mp4"},
		CreatedAt:   time.Unix(1735689600, 0).UTC(),
		Rater: &models.RatingUserSummary{
			UserID:      uuid.MustParse("33333333-3333-3333-3333-333333333333"),
			Username:    "saksham",
			DisplayName: "Saksham",
			AvatarURL:   "https://cdn.example.com/avatar.jpg",
		},
	}

	got := ratingToProto(rating)
	if got == nil {
		t.Fatalf("expected proto rating")
	}
	if got.GetRater().GetUserId() != rating.Rater.UserID.String() {
		t.Fatalf("expected rater user id %s, got %s", rating.Rater.UserID, got.GetRater().GetUserId())
	}
	if got.GetRater().GetDisplayName() != rating.Rater.DisplayName {
		t.Fatalf("expected display name %q, got %q", rating.Rater.DisplayName, got.GetRater().GetDisplayName())
	}
	if got.GetReviewText() != "Excellent work" {
		t.Fatalf("expected review text to round-trip, got %q", got.GetReviewText())
	}
}

func TestUserRatingSummaryToProtoIncludesDistribution(t *testing.T) {
	summary := &models.UserRatingSummary{
		UserID:                uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"),
		AvgRating:             4.6,
		TotalRatings:          23,
		CompletedGigsAsPro:    17,
		CompletedGigsAsClient: 3,
		CancellationCount:     1,
		TotalReviews:          10,
		FiveStarCount:         14,
		FourStarCount:         5,
		ThreeStarCount:        3,
		TwoStarCount:          1,
		OneStarCount:          0,
	}

	got := userRatingSummaryToProto(summary)
	if got == nil {
		t.Fatalf("expected proto summary")
	}
	if got.GetTotalReviews() != 10 {
		t.Fatalf("expected total reviews 10, got %d", got.GetTotalReviews())
	}
	wantDistribution := &gigv1.RatingDistribution{
		FiveStar:  14,
		FourStar:  5,
		ThreeStar: 3,
		TwoStar:   1,
		OneStar:   0,
	}
	if got.GetDistribution().GetFiveStar() != wantDistribution.GetFiveStar() ||
		got.GetDistribution().GetFourStar() != wantDistribution.GetFourStar() ||
		got.GetDistribution().GetThreeStar() != wantDistribution.GetThreeStar() ||
		got.GetDistribution().GetTwoStar() != wantDistribution.GetTwoStar() ||
		got.GetDistribution().GetOneStar() != wantDistribution.GetOneStar() {
		t.Fatalf("unexpected distribution: got %+v want %+v", got.GetDistribution(), wantDistribution)
	}
}
