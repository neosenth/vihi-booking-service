package config

import (
	"testing"
	"time"
)

func TestValidateRejectsLoopbackUpstreamInProduction(t *testing.T) {
	cfg := &Config{
		Service: ServiceConfig{
			Environment:     "production",
			MediaAuthSecret: "secret",
			MediaCDNDomain:  "media.dev.vihi.neosenth.com",
		},
		Database: DatabaseConfig{
			Host:     "db",
			Database: "vihi_gig_db",
		},
		S3: S3Config{
			AccessKeyID:     "key",
			SecretAccessKey: "secret",
		},
		Gig: GigConfig{
			DefaultQuoteQuota:        1,
			MaxGigsPerDay:            1,
			GigPostReservationTTL:    15 * time.Minute,
			ReviewMaxTextLength:      1,
			ReviewMaxPhotos:          0,
			ReviewMaxVideos:          0,
			ReviewRateLimitPerHour:   1,
		},
		UserService: UserServiceConfig{
			BaseURL: "http://localhost:8001",
		},
		ChatService: ChatServiceConfig{
			BaseURL: "http://chat-service:8004",
		},
		ContentService: ContentServiceConfig{
			BaseURL: "http://content-service:8016",
		},
	}

	if err := cfg.Validate(); err == nil {
		t.Fatal("expected validation error for loopback user service URL in production")
	}
}

func TestValidateAllowsClusterUpstreamsInProduction(t *testing.T) {
	cfg := &Config{
		Service: ServiceConfig{
			Environment:     "production",
			MediaAuthSecret: "secret",
			MediaCDNDomain:  "media.dev.vihi.neosenth.com",
		},
		Database: DatabaseConfig{
			Host:     "db",
			Database: "vihi_gig_db",
		},
		S3: S3Config{
			AccessKeyID:     "key",
			SecretAccessKey: "secret",
		},
		Gig: GigConfig{
			DefaultQuoteQuota:        1,
			MaxGigsPerDay:            1,
			GigPostReservationTTL:    15 * time.Minute,
			ReviewMaxTextLength:      1,
			ReviewMaxPhotos:          0,
			ReviewMaxVideos:          0,
			ReviewRateLimitPerHour:   1,
		},
		UserService: UserServiceConfig{
			BaseURL: "http://user-service:8001",
		},
		ChatService: ChatServiceConfig{
			BaseURL: "http://chat-service:8004",
		},
		ContentService: ContentServiceConfig{
			BaseURL: "http://content-service:8016",
		},
	}

	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected cluster upstream URLs to validate, got %v", err)
	}
}
