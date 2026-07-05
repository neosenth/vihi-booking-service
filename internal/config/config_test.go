package config

import (
	"testing"
)

func TestValidateRejectsLoopbackUpstreamInProduction(t *testing.T) {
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
		PaymentDatabase: DatabaseConfig{
			Host:     "db",
			Database: "vihi_payment_db",
		},
		PaymentRail: PaymentRailConfig{
			Provider:       "mock",
			PlatformFeeBPS: 1000,
			AdvanceBPS:     10000,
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
		t.Fatal("expected validation error for loopback user service URL in production")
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
		PaymentDatabase: DatabaseConfig{
			Host:     "db",
			Database: "vihi_payment_db",
		},
		PaymentRail: PaymentRailConfig{
			Provider:       "mock",
			PlatformFeeBPS: 1000,
			AdvanceBPS:     10000,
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

// The payment-events consumer binds PaymentService.EventsSubject while the
// producer publishes to NATS.Subjects.PaymentEvents; both read the same env
// var, so their DEFAULTS must stay identical or an env-less deploy silently
// splits producer and consumer onto different subjects.
func TestPaymentEventsSubjectDefaultsMatch(t *testing.T) {
	// getEnvOrDefault treats "" as unset, so this forces both defaults even
	// if the host environment has the variable set.
	t.Setenv("NATS_SUBJECT_PAYMENT_EVENTS", "")
	// Satisfy Load()'s required-env validation (unrelated to the subject
	// defaults under test).
	t.Setenv("S3_ACCESS_KEY_ID", "test-key")
	t.Setenv("S3_SECRET_ACCESS_KEY", "test-secret")
	t.Setenv("MEDIA_CDN_AUTH_SECRET", "test-media-secret")
	t.Setenv("MEDIA_CDN_DOMAIN", "media.test.local")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() failed: %v", err)
	}
	if cfg.PaymentService.EventsSubject != cfg.NATS.Subjects.PaymentEvents {
		t.Fatalf("PaymentService.EventsSubject default %q != NATS.Subjects.PaymentEvents default %q",
			cfg.PaymentService.EventsSubject, cfg.NATS.Subjects.PaymentEvents)
	}
	if got := cfg.PaymentService.EventsSubject; got != "vihi.payment.events.v1" {
		t.Fatalf("PaymentService.EventsSubject default = %q, want %q", got, "vihi.payment.events.v1")
	}
}
