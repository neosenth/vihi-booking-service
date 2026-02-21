package service

import (
	"testing"

	"git.xsenth.com/neosenth/vihi-job-service/internal/config"
)

func newRatingValidationService() *JobService {
	return &JobService{
		cfg: &config.Config{
			Redis:   config.RedisConfig{KeyPrefix: "job-service"},
			Service: config.ServiceConfig{MediaCDNDomain: "media.vihi.neosenth.com"},
			Job: config.JobConfig{
				ReviewMaxPhotos: 3,
				ReviewMaxVideos: 2,
			},
		},
	}
}

func TestNormalizeAndValidateReviewMediaURLs_DeduplicatesAndValidates(t *testing.T) {
	svc := newRatingValidationService()
	urls, err := svc.normalizeAndValidateReviewMediaURLs([]string{
		"https://media.vihi.neosenth.com/review/images/2026/01/a.jpg",
		"https://media.vihi.neosenth.com/review/images/2026/01/a.jpg",
		" https://media.vihi.neosenth.com/review/images/2026/01/b.jpg ",
	}, true)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if len(urls) != 2 {
		t.Fatalf("expected 2 unique urls, got %d", len(urls))
	}
}

func TestNormalizeAndValidateReviewMediaURLs_RejectsUnknownHost(t *testing.T) {
	svc := newRatingValidationService()
	_, err := svc.normalizeAndValidateReviewMediaURLs([]string{
		"https://evil.example.com/review/images/2026/01/a.jpg",
	}, true)
	if err == nil {
		t.Fatalf("expected error for unknown host")
	}
}

func TestNormalizeAndValidateReviewMediaURLs_RejectsExcessPhotos(t *testing.T) {
	svc := newRatingValidationService()
	_, err := svc.normalizeAndValidateReviewMediaURLs([]string{
		"https://media.vihi.neosenth.com/review/images/a.jpg",
		"https://media.vihi.neosenth.com/review/images/b.jpg",
		"https://media.vihi.neosenth.com/review/images/c.jpg",
		"https://media.vihi.neosenth.com/review/images/d.jpg",
	}, true)
	if err == nil {
		t.Fatalf("expected error for too many photos")
	}
}
