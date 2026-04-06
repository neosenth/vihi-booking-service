package service

import (
	"testing"
	"time"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
)

func TestValidateReviewUploadSpec(t *testing.T) {
	tests := []struct {
		name        string
		filename    string
		fileSize    int64
		contentType string
		mediaKind   string
		assetRole   string
		wantErr     bool
	}{
		{
			name:        "image source accepted",
			filename:    "photo.jpg",
			fileSize:    1024,
			contentType: "image/jpeg",
			mediaKind:   models.ReviewMediaKindImage,
			assetRole:   reviewUploadAssetRoleSource,
		},
		{
			name:        "video source accepted",
			filename:    "clip.mp4",
			fileSize:    2048,
			contentType: "video/mp4",
			mediaKind:   models.ReviewMediaKindVideo,
			assetRole:   reviewUploadAssetRoleSource,
		},
		{
			name:        "thumbnail requires image content type",
			filename:    "thumb.mp4",
			fileSize:    512,
			contentType: "video/mp4",
			mediaKind:   models.ReviewMediaKindVideo,
			assetRole:   reviewUploadAssetRoleThumbnail,
			wantErr:     true,
		},
		{
			name:        "video source rejects image content type",
			filename:    "clip.jpg",
			fileSize:    1024,
			contentType: "image/jpeg",
			mediaKind:   models.ReviewMediaKindVideo,
			assetRole:   reviewUploadAssetRoleSource,
			wantErr:     true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateReviewUploadSpec(
				tc.filename,
				tc.fileSize,
				tc.contentType,
				tc.mediaKind,
				tc.assetRole,
			)
			if tc.wantErr && err == nil {
				t.Fatalf("expected error")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("expected no error, got %v", err)
			}
		})
	}
}

func TestNormalizeRatingFeedbackVote(t *testing.T) {
	tests := []struct {
		input   string
		want    string
		wantErr bool
	}{
		{input: "", want: ""},
		{input: " helpful ", want: models.RatingFeedbackVoteHelpful},
		{input: "NOT_HELPFUL", want: models.RatingFeedbackVoteNotHelpful},
		{input: "spam", wantErr: true},
	}

	for _, tc := range tests {
		got, err := normalizeRatingFeedbackVote(tc.input)
		if tc.wantErr {
			if err == nil {
				t.Fatalf("expected error for %q", tc.input)
			}
			continue
		}
		if err != nil {
			t.Fatalf("unexpected error for %q: %v", tc.input, err)
		}
		if got != tc.want {
			t.Fatalf("expected %q, got %q", tc.want, got)
		}
	}
}

func TestCanManageRatingWithinWindow(t *testing.T) {
	if !canManageRating(time.Now().Add(-6 * 24 * time.Hour)) {
		t.Fatalf("expected rating inside management window to be editable")
	}
	if canManageRating(time.Now().Add(-8 * 24 * time.Hour)) {
		t.Fatalf("expected rating outside management window to be immutable")
	}
}
