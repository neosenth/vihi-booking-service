package config

import (
	"testing"
)

func TestValidateRejectsLoopbackUpstreamInKubernetes(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")
	cfg := &Config{
		Service: ServiceConfig{
			Environment:     "production",
			MediaAuthSecret: "secret",
			MediaCDNDomain:  "media.vihi.now",
		},
		Database: DatabaseConfig{
			Host:     "db",
			Database: "vihi_booking_db",
		},
		S3: S3Config{
			AccessKeyID:     "key",
			SecretAccessKey: "secret",
		},
		Rating: RatingConfig{
			RatingWeightBase:   0.3,
			RatingWeightFullAt: 5,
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
		t.Fatal("expected validation error for loopback user service URL in Kubernetes")
	}
}

// Outside Kubernetes a loopback upstream is legitimate: the packed Cloud Run
// image runs every service in one process space, so localhost is where the
// other services actually are.
func TestValidateAllowsLoopbackUpstreamOutsideKubernetes(t *testing.T) {
	cfg := &Config{
		Service: ServiceConfig{
			Environment:     "production",
			MediaAuthSecret: "secret",
			MediaCDNDomain:  "media.vihi.now",
		},
		Database: DatabaseConfig{
			Host:     "db",
			Database: "vihi_booking_db",
		},
		S3: S3Config{
			AccessKeyID:     "key",
			SecretAccessKey: "secret",
		},
		Rating: RatingConfig{
			RatingWeightBase:   0.3,
			RatingWeightFullAt: 5,
		},
		UserService: UserServiceConfig{
			BaseURL: "http://localhost:8001",
		},
		ChatService: ChatServiceConfig{
			BaseURL: "http://localhost:8004",
		},
		ContentService: ContentServiceConfig{
			BaseURL: "http://localhost:8016",
		},
	}

	if err := cfg.Validate(); err != nil {
		t.Fatalf("loopback upstreams must be allowed outside Kubernetes: %v", err)
	}
}

func TestValidateAllowsClusterUpstreamsInProduction(t *testing.T) {
	cfg := &Config{
		Service: ServiceConfig{
			Environment:     "production",
			MediaAuthSecret: "secret",
			MediaCDNDomain:  "media.vihi.now",
		},
		Database: DatabaseConfig{
			Host:     "db",
			Database: "vihi_booking_db",
		},
		S3: S3Config{
			AccessKeyID:     "key",
			SecretAccessKey: "secret",
		},
		Rating: RatingConfig{
			RatingWeightBase:   0.3,
			RatingWeightFullAt: 5,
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
