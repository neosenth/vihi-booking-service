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
		GigID:       uuid.NullUUID{UUID: uuid.MustParse("22222222-2222-2222-2222-222222222222"), Valid: true},
		RaterID:     uuid.MustParse("33333333-3333-3333-3333-333333333333"),
		RatedUserID: uuid.MustParse("44444444-4444-4444-4444-444444444444"),
		RaterRole:   models.RaterRoleClient,
		Score:       5,
		ReviewText:  sql.NullString{String: "Excellent work", Valid: true},
		CreatedAt:   time.Unix(1735689600, 0).UTC(),
		UpdatedAt:   time.Unix(1735776000, 0).UTC(),
		Media: []*models.ReviewMedia{
			{
				ID:           uuid.MustParse("55555555-5555-5555-5555-555555555555"),
				Kind:         models.ReviewMediaKindImage,
				SourceURL:    "https://cdn.example.com/photo.jpg",
				ThumbnailURL: "https://cdn.example.com/photo_thumb.jpg",
				MimeType:     "image/jpeg",
				SortOrder:    0,
			},
			{
				ID:           uuid.MustParse("66666666-6666-6666-6666-666666666666"),
				Kind:         models.ReviewMediaKindVideo,
				SourceURL:    "https://cdn.example.com/video.mp4",
				ThumbnailURL: "https://cdn.example.com/video_thumb.jpg",
				MimeType:     "video/mp4",
				DurationMs:   1500,
				SortOrder:    1,
			},
		},
		Feedback: &models.RatingFeedbackSummary{
			HelpfulCount:    3,
			NotHelpfulCount: 1,
			ViewerVote:      models.RatingFeedbackVoteHelpful,
		},
		ViewerPermission: &models.RatingViewerPermissions{
			CanVote:   true,
			CanReport: true,
		},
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
	if len(got.GetMedia()) != 2 {
		t.Fatalf("expected 2 media items, got %d", len(got.GetMedia()))
	}
	if got.GetFeedback().GetViewerVote() != gigv1.RatingFeedbackVote_RATING_FEEDBACK_VOTE_HELPFUL {
		t.Fatalf("expected helpful viewer vote, got %v", got.GetFeedback().GetViewerVote())
	}
	if !got.GetViewerPermissions().GetCanVote() {
		t.Fatalf("expected can_vote to be true")
	}
	if !got.GetIsEdited() {
		t.Fatalf("expected rating to be marked edited")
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

func TestUserGigSummaryToProtoIncludesCombinedCounts(t *testing.T) {
	summary := &models.UserGigSummary{
		UserID:                  uuid.MustParse("99999999-9999-9999-9999-999999999999"),
		PostedGigsCount:         8,
		CompletedGigsAsProCount: 5,
		GigsCount:               13,
	}

	got := userGigSummaryToProto(summary)
	if got == nil {
		t.Fatalf("expected proto summary")
	}
	if got.GetUserId() != summary.UserID.String() {
		t.Fatalf("expected user id %s, got %s", summary.UserID, got.GetUserId())
	}
	if got.GetPostedGigsCount() != 8 {
		t.Fatalf("expected posted gig count 8, got %d", got.GetPostedGigsCount())
	}
	if got.GetCompletedGigsAsProCount() != 5 {
		t.Fatalf("expected completed-as-pro count 5, got %d", got.GetCompletedGigsAsProCount())
	}
	if got.GetGigsCount() != 13 {
		t.Fatalf("expected combined gigs count 13, got %d", got.GetGigsCount())
	}
}
