package service

import (
	"testing"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/config"
)

func TestNormalizeAndValidateReviewMediaURLsRequiresHTTPS(t *testing.T) {
	svc := &GigService{
		cfg: &config.Config{
			Service: config.ServiceConfig{
				MediaCDNDomain: "https://media.vihi.neosenth.com",
			},
			Gig: config.GigConfig{
				ReviewMaxPhotos: 6,
				ReviewMaxVideos: 2,
			},
		},
	}

	if _, err := svc.normalizeAndValidateReviewMediaURLs(
		[]string{"http://media.vihi.neosenth.com/review/images/photo.jpg"},
		true,
	); err == nil {
		t.Fatalf("expected non-https image url to be rejected")
	}

	got, err := svc.normalizeAndValidateReviewMediaURLs(
		[]string{"https://media.vihi.neosenth.com/review/images/photo.jpg"},
		true,
	)
	if err != nil {
		t.Fatalf("expected https image url to be accepted: %v", err)
	}
	if len(got) != 1 || got[0] != "https://media.vihi.neosenth.com/review/images/photo.jpg" {
		t.Fatalf("unexpected normalized urls: %#v", got)
	}
}
