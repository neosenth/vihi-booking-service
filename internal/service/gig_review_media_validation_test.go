package service

import (
	"testing"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
)

func TestNormalizeRatingFeedbackVoteClearsUnspecified(t *testing.T) {
	got, err := normalizeRatingFeedbackVote("   ")
	if err != nil {
		t.Fatalf("expected blank vote to clear, got error %v", err)
	}
	if got != "" {
		t.Fatalf("expected blank vote, got %q", got)
	}
}

func TestValidateReviewUploadSpecRejectsOversizedFiles(t *testing.T) {
	err := validateReviewUploadSpec(
		"video.mp4",
		maxReviewMediaFileSize+1,
		"video/mp4",
		models.ReviewMediaKindVideo,
		reviewUploadAssetRoleSource,
	)
	if err == nil {
		t.Fatalf("expected oversized review media to be rejected")
	}
}

func TestValidateReviewUploadSpecRejectsOversizedThumbnailAndUnsafeMime(t *testing.T) {
	if err := validateReviewUploadSpec(
		"thumb.jpg",
		maxReviewThumbnailFileSize+1,
		"image/jpeg",
		models.ReviewMediaKindImage,
		reviewUploadAssetRoleThumbnail,
	); err == nil {
		t.Fatalf("expected oversized review thumbnail to be rejected")
	}

	if err := validateReviewUploadSpec(
		"image.svg",
		1024,
		"image/svg+xml",
		models.ReviewMediaKindImage,
		reviewUploadAssetRoleSource,
	); err == nil {
		t.Fatalf("expected svg review media to be rejected")
	}
}

func TestNormalizeReviewUploadContentTypeCanonicalizesAliases(t *testing.T) {
	if got := normalizeReviewUploadContentType(" image/jpg ; charset=binary "); got != "image/jpeg" {
		t.Fatalf("expected image/jpeg, got %q", got)
	}
	if got := normalizeReviewUploadContentType("video/x-m4v"); got != "video/mp4" {
		t.Fatalf("expected video/mp4, got %q", got)
	}
}

func TestValidateConfirmedReviewUploadObject(t *testing.T) {
	contentType := "video/mp4"
	fileSize := int64(4096)
	etag := "\"abc123\""

	session := &reviewUploadSession{
		FileSize:    fileSize,
		ContentType: contentType,
		MediaKind:   models.ReviewMediaKindVideo,
		AssetRole:   reviewUploadAssetRoleSource,
	}

	if err := validateConfirmedReviewUploadObject(
		session,
		&contentType,
		&fileSize,
		&etag,
		"abc123",
	); err != nil {
		t.Fatalf("expected matching uploaded object to validate, got %v", err)
	}
}

func TestValidateConfirmedReviewUploadObjectRejectsMismatches(t *testing.T) {
	contentType := "image/jpeg"
	fileSize := int64(1024)
	etag := "\"etag-value\""

	session := &reviewUploadSession{
		FileSize:    fileSize,
		ContentType: contentType,
		MediaKind:   models.ReviewMediaKindImage,
		AssetRole:   reviewUploadAssetRoleThumbnail,
	}

	if err := validateConfirmedReviewUploadObject(
		session,
		&contentType,
		&fileSize,
		&etag,
		"wrong-etag",
	); err == nil {
		t.Fatalf("expected etag mismatch to be rejected")
	}

	wrongContentType := "video/mp4"
	if err := validateConfirmedReviewUploadObject(
		session,
		&wrongContentType,
		&fileSize,
		&etag,
		"etag-value",
	); err == nil {
		t.Fatalf("expected content type mismatch to be rejected")
	}

	wrongSize := int64(2048)
	if err := validateConfirmedReviewUploadObject(
		session,
		&contentType,
		&wrongSize,
		&etag,
		"etag-value",
	); err == nil {
		t.Fatalf("expected file size mismatch to be rejected")
	}
}
