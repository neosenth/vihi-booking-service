package config

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all service configuration
type Config struct {
	Service             ServiceConfig
	Database            DatabaseConfig
	Redis               RedisConfig
	S3                  S3Config
	NATS                NATSConfig
	Gig                 GigConfig
	UserService         UserServiceConfig
	ChatService         ChatServiceConfig
	ContentService      ContentServiceConfig
	VerificationService VerificationServiceConfig
	LocalizationService LocalizationServiceConfig
	PaymentService      PaymentServiceConfig
}

// ServiceConfig holds server settings
type ServiceConfig struct {
	Name              string
	Host              string
	Port              int
	Environment       string
	LogLevel          string
	ServiceName       string
	PublicEndpoints   map[string]bool
	InternalEndpoints map[string]bool
	EnableReflection  bool
	MediaAuthSecret   string
	MediaCDNDomain    string
}

// S3Config holds S3/R2 settings for direct review-media uploads.
type S3Config struct {
	Endpoint        string
	Region          string
	AccessKeyID     string
	SecretAccessKey string
	MediaBucket     string
	UsePathStyle    bool
	UseSSL          bool
	UploadExpiry    time.Duration
}

// DatabaseConfig holds PostgreSQL settings
type DatabaseConfig struct {
	Host            string
	Port            int
	User            string
	Password        string
	Database        string
	SSLMode         string
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
}

// RedisConfig holds Redis settings (standalone or sentinel)
type RedisConfig struct {
	Mode             string
	Host             string
	Port             int
	addr             string
	Password         string
	SentinelPassword string
	SentinelAddrs    []string
	MasterName       string
	KeyPrefix        string
	DB               int
	PoolSize         int
	MinIdleConns     int
}

// NATSConfig holds NATS settings
type NATSConfig struct {
	Servers   []string
	AuthToken string
	Durable   string
	Subjects  NATSSubjects
}

// NATSSubjects defines the NATS subjects to produce to
type NATSSubjects struct {
	GigEvents          string
	LocalizationUpsert string
	LocalizationDelete string
	UserEvents         string
}

// GigConfig holds gig-specific settings
type GigConfig struct {
	DefaultQuoteQuota      int
	MaxGigsPerDay          int
	GigPostReservationTTL  time.Duration
	ReviewMaxTextLength    int
	ReviewMaxPhotos        int
	ReviewMaxVideos        int
	ReviewRateLimitPerHour int
	// AwaitingHireTTL expires accepted-but-never-hired quotes (0 disables).
	AwaitingHireTTL time.Duration
	// WorkflowExpiryInterval is how often the expiry sweep runs.
	WorkflowExpiryInterval time.Duration
	// StartReminderAfter nudges the pro when a hired gig sits without a
	// start request (0 disables).
	StartReminderAfter time.Duration
	// StartCleanCancelGrace is how long after the pro starts the work the
	// client may still cancel-and-reopen without penalty (one-sided start
	// safeguard).
	StartCleanCancelGrace time.Duration
	// RatingWeightBase is the floor weight every rating gets regardless of the
	// rater's history (0..1); RatingWeightFullAt is the completed-gig count at
	// which a rater's rating reaches full weight. Together they down-weight
	// throwaway/sockpuppet ratings without zeroing new accounts.
	RatingWeightBase   float64
	RatingWeightFullAt int
}

// UserServiceConfig holds the user service connection settings
type UserServiceConfig struct {
	BaseURL string
}

// ChatServiceConfig holds the chat service connection settings
type ChatServiceConfig struct {
	BaseURL string
}

// ContentServiceConfig holds the content service connection settings.
type ContentServiceConfig struct {
	BaseURL string
}

type VerificationServiceConfig struct {
	BaseURL            string
	Timeout            time.Duration
	EnforcementEnabled bool
}

type LocalizationServiceConfig struct {
	BaseURL string
	Timeout time.Duration
}

// PaymentServiceConfig holds the payment-service connection + escrow economics.
// PlatformFeeBPS is the buyer-side, all-inclusive platform fee charged on top of
// the provider's price (1000 = 10%). AdvanceBPS is the share of the provider
// price taken as the advance into escrow (10000 = full-in-escrow). EventsSubject
// is the NATS subject the payment-events consumer binds to.
type PaymentServiceConfig struct {
	BaseURL        string
	Timeout        time.Duration
	PlatformFeeBPS int64
	AdvanceBPS     int64
	Currency       string
	EventsSubject  string
}

// Load loads configuration from environment variables
func Load() (*Config, error) {
	cfg := &Config{
		Service: ServiceConfig{
			Name:            getEnvOrDefault("SERVICE_NAME", "vihi-gig-service"),
			Host:            getEnvOrDefault("SERVICE_HOST", "0.0.0.0"),
			Port:            getEnvAsIntOrDefault("SERVICE_PORT", 8011),
			Environment:     getEnvOrDefault("ENVIRONMENT", "development"),
			LogLevel:        getEnvOrDefault("LOG_LEVEL", "info"),
			ServiceName:     getEnvOrDefault("SERVICE_NAME", "gig-service"),
			PublicEndpoints: map[string]bool{
				// Catalog browse + availability are unauthenticated (browse before login).
				// Working-hours Get/Set stay protected (provider-only).
				"/booking.v1.BookingService/ListServiceCategories":  true,
				"/booking.v1.BookingService/ListServicesInCategory": true,
				"/booking.v1.BookingService/ListProsForService":     true,
				"/booking.v1.BookingService/GetProStorefront":       true,
				"/booking.v1.BookingService/GetProAvailability":     true,
			},
			InternalEndpoints: map[string]bool{
				"/gig.v1.InternalGigService/GetGigByContentId":           true,
				"/gig.v1.InternalGigService/BatchGetGigsByContentIds":    true,
				"/gig.v1.InternalGigService/BatchGetQuoteStatesByQuoter": true,
				"/gig.v1.InternalGigService/ValidateGigPostReservation":  true,
				"/gig.v1.InternalGigService/ListMyPostedGigs":            true, // feed-service GetGigPostedFeed
				"/gig.v1.InternalGigService/ListCompletedGigsAsPro":      true, // feed-service GetGigDoneFeed
				"/gig.v1.InternalGigService/ListMyOrders":                true,
				"/gig.v1.InternalGigService/BatchGetGigsByGigIds":        true,
				"/gig.v1.InternalGigService/CanArchiveContent":           true,
				"/gig.v1.InternalGigService/CanBlockUsers":               true,
				"/gig.v1.InternalGigService/ListGigsForReview":           true,
				"/gig.v1.InternalGigService/GetGigForReview":             true,
				"/gig.v1.InternalGigService/CancelGigForStaff":           true,
				"/gig.v1.InternalGigService/GetGigStatsForStaff":         true,
				"/gig.v1.InternalGigService/CancelInFlightGigsForStaff":  true,
				"/gig.v1.InternalGigService/ResolveDisputeForStaff":      true,
			},
			EnableReflection: getEnvAsBoolOrDefault("SERVICE_ENABLE_REFLECTION", true),
			MediaAuthSecret:  getEnvOrDefault("MEDIA_CDN_AUTH_SECRET", ""),
			MediaCDNDomain:   getEnvOrDefault("MEDIA_CDN_DOMAIN", ""),
		},
		Database: DatabaseConfig{
			Host:            getEnvOrDefault("DB_HOST", "localhost"),
			Port:            getEnvAsIntOrDefault("DB_PORT", 5432),
			User:            getEnvOrDefault("DB_USER", "vihi"),
			Password:        getEnvOrDefault("DB_PASSWORD", "vihi"),
			Database:        getEnvOrDefault("DB_NAME", "vihi_gig_db"),
			SSLMode:         getEnvOrDefault("DB_SSLMODE", "disable"),
			MaxOpenConns:    getEnvAsIntOrDefault("DB_MAX_OPEN_CONNS", 25),
			MaxIdleConns:    getEnvAsIntOrDefault("DB_MAX_IDLE_CONNS", 5),
			ConnMaxLifetime: getEnvAsDurationOrDefault("DB_CONN_MAX_LIFETIME", 5*time.Minute),
		},
		Redis: loadRedisConfig(),
		S3: S3Config{
			Endpoint:        getEnvOrDefault("S3_ENDPOINT", "localhost:9000"),
			Region:          getEnvOrDefault("S3_REGION", "us-east-1"),
			AccessKeyID:     getEnvOrDefault("S3_ACCESS_KEY_ID", ""),
			SecretAccessKey: getEnvOrDefault("S3_SECRET_ACCESS_KEY", ""),
			MediaBucket:     getEnvOrDefault("S3_MEDIA_BUCKET", "vihi-media"),
			UsePathStyle:    getEnvAsBoolOrDefault("S3_USE_PATH_STYLE", true),
			UseSSL:          getEnvAsBoolOrDefault("S3_USE_SSL", false),
			UploadExpiry:    getEnvAsDurationOrDefault("S3_UPLOAD_EXPIRY", 24*time.Hour),
		},
		NATS: NATSConfig{
			Servers:   getEnvAsSlice("NATS_SERVERS", []string{}, ","),
			AuthToken: getEnvOrDefault("NATS_AUTH_TOKEN", ""),
			Durable:   getEnvOrDefault("NATS_DURABLE", "vihi-gig-service"),
			Subjects: NATSSubjects{
				GigEvents:          getEnvOrDefault("NATS_SUBJECT_GIG_EVENTS", "vihi.gig.events.v1"),
				LocalizationUpsert: getEnvOrDefault("NATS_SUBJECT_LOCALIZATION_TEXT_UPSERT", "vihi.localization.text.upserted.v1"),
				LocalizationDelete: getEnvOrDefault("NATS_SUBJECT_LOCALIZATION_TEXT_DELETE", "vihi.localization.text.deleted.v1"),
				UserEvents:         getEnvOrDefault("NATS_SUBJECT_USER_EVENTS", "vihi.user.events.v1"),
			},
		},
		Gig: GigConfig{
			DefaultQuoteQuota:      getEnvAsIntOrDefault("GIG_DEFAULT_QUOTE_QUOTA", 5),
			MaxGigsPerDay:          getEnvAsIntOrDefault("GIG_MAX_GIGS_PER_DAY", 3),
			GigPostReservationTTL:  getEnvAsDurationOrDefault("GIG_POST_RESERVATION_TTL", 15*time.Minute),
			AwaitingHireTTL:        getEnvAsDurationOrDefault("GIG_AWAITING_HIRE_TTL", 7*24*time.Hour),
			WorkflowExpiryInterval: getEnvAsDurationOrDefault("GIG_WORKFLOW_EXPIRY_INTERVAL", time.Hour),
			StartReminderAfter:     getEnvAsDurationOrDefault("GIG_START_REMINDER_AFTER", 72*time.Hour),
			StartCleanCancelGrace:  getEnvAsDurationOrDefault("GIG_START_CLEAN_CANCEL_GRACE", 6*time.Hour),
			RatingWeightBase:       getEnvAsFloat64OrDefault("GIG_RATING_WEIGHT_BASE", 0.3),
			RatingWeightFullAt:     getEnvAsIntOrDefault("GIG_RATING_WEIGHT_FULL_AT", 5),
			ReviewMaxTextLength:    getEnvAsIntOrDefault("GIG_REVIEW_MAX_TEXT_LENGTH", 2000),
			ReviewMaxPhotos:        getEnvAsIntOrDefault("GIG_REVIEW_MAX_PHOTOS", 6),
			ReviewMaxVideos:        getEnvAsIntOrDefault("GIG_REVIEW_MAX_VIDEOS", 2),
			ReviewRateLimitPerHour: getEnvAsIntOrDefault("GIG_REVIEW_RATE_LIMIT_PER_HOUR", 20),
		},
		UserService: UserServiceConfig{
			BaseURL: getEnvOrDefault("USER_SERVICE_BASE_URL", "http://localhost:8001"),
		},
		ChatService: ChatServiceConfig{
			BaseURL: getEnvOrDefault("CHAT_SERVICE_BASE_URL", "http://localhost:8004"),
		},
		ContentService: ContentServiceConfig{
			BaseURL: getEnvOrDefault("CONTENT_SERVICE_BASE_URL", "http://localhost:8016"),
		},
		VerificationService: VerificationServiceConfig{
			BaseURL:            getEnvOrDefault("VERIFICATION_SERVICE_BASE_URL", "http://localhost:8022"),
			Timeout:            getEnvAsDurationOrDefault("VERIFICATION_SERVICE_TIMEOUT", 3*time.Second),
			EnforcementEnabled: getEnvAsBoolOrDefault("VERIFICATION_ENFORCEMENT_ENABLED", true),
		},
		LocalizationService: LocalizationServiceConfig{
			BaseURL: getEnvOrDefault("LOCALIZATION_SERVICE_URL", "http://localhost:8021"),
			Timeout: getEnvAsDurationOrDefault("LOCALIZATION_SERVICE_TIMEOUT", 3*time.Second),
		},
		PaymentService: PaymentServiceConfig{
			BaseURL:        getEnvOrDefault("PAYMENT_SERVICE_BASE_URL", "http://localhost:8025"),
			Timeout:        getEnvAsDurationOrDefault("PAYMENT_SERVICE_TIMEOUT", 5*time.Second),
			PlatformFeeBPS: int64(getEnvAsIntOrDefault("PAYMENT_PLATFORM_FEE_BPS", 1000)),
			AdvanceBPS:     int64(getEnvAsIntOrDefault("PAYMENT_ADVANCE_BPS", 10000)),
			Currency:       getEnvOrDefault("PAYMENT_CURRENCY", "INR"),
			EventsSubject:  getEnvOrDefault("NATS_SUBJECT_PAYMENT_EVENTS", "vihi.payment.events"),
		},
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return cfg, nil
}

// Validate validates the configuration
func (c *Config) Validate() error {
	if c.Database.Host == "" {
		return fmt.Errorf("database host is required")
	}
	if c.Database.Database == "" {
		return fmt.Errorf("database name is required")
	}
	if c.Redis.Mode == "sentinel" && len(c.Redis.SentinelAddrs) == 0 {
		return fmt.Errorf("REDIS_SENTINEL_ADDRS is required when REDIS_MODE=sentinel")
	}
	// NATS is optional; when configured, validate broker list
	if len(c.NATS.Servers) > 0 {
		for i, b := range c.NATS.Servers {
			if strings.TrimSpace(b) == "" {
				return fmt.Errorf("NATS_SERVERS contains empty broker at index %d", i)
			}
		}
		if strings.TrimSpace(c.NATS.AuthToken) == "" {
			return fmt.Errorf("NATS_AUTH_TOKEN is required when NATS_SERVERS is configured")
		}
	}
	if c.Gig.DefaultQuoteQuota < 1 {
		return fmt.Errorf("GIG_DEFAULT_QUOTE_QUOTA must be at least 1")
	}
	if c.Gig.MaxGigsPerDay < 1 {
		return fmt.Errorf("GIG_MAX_GIGS_PER_DAY must be at least 1")
	}
	if c.Gig.GigPostReservationTTL < time.Minute {
		return fmt.Errorf("GIG_POST_RESERVATION_TTL must be at least 1m")
	}
	if c.Gig.ReviewMaxTextLength < 1 {
		return fmt.Errorf("GIG_REVIEW_MAX_TEXT_LENGTH must be at least 1")
	}
	if c.Gig.ReviewMaxPhotos < 0 {
		return fmt.Errorf("GIG_REVIEW_MAX_PHOTOS cannot be negative")
	}
	if c.Gig.ReviewMaxVideos < 0 {
		return fmt.Errorf("GIG_REVIEW_MAX_VIDEOS cannot be negative")
	}
	if c.Gig.ReviewRateLimitPerHour < 1 {
		return fmt.Errorf("GIG_REVIEW_RATE_LIMIT_PER_HOUR must be at least 1")
	}
	if err := validateUpstreamBaseURL("USER_SERVICE_BASE_URL", c.UserService.BaseURL, c.Service.Environment); err != nil {
		return err
	}
	if err := validateUpstreamBaseURL("CHAT_SERVICE_BASE_URL", c.ChatService.BaseURL, c.Service.Environment); err != nil {
		return err
	}
	if err := validateUpstreamBaseURL("CONTENT_SERVICE_BASE_URL", c.ContentService.BaseURL, c.Service.Environment); err != nil {
		return err
	}
	if c.VerificationService.EnforcementEnabled {
		if err := validateUpstreamBaseURL("VERIFICATION_SERVICE_BASE_URL", c.VerificationService.BaseURL, c.Service.Environment); err != nil {
			return err
		}
	}
	if strings.TrimSpace(c.S3.AccessKeyID) == "" {
		return fmt.Errorf("S3_ACCESS_KEY_ID is required")
	}
	if strings.TrimSpace(c.S3.SecretAccessKey) == "" {
		return fmt.Errorf("S3_SECRET_ACCESS_KEY is required")
	}
	if strings.TrimSpace(c.Service.MediaAuthSecret) == "" {
		return fmt.Errorf("MEDIA_CDN_AUTH_SECRET is required")
	}
	if strings.TrimSpace(c.Service.MediaCDNDomain) == "" {
		return fmt.Errorf("MEDIA_CDN_DOMAIN is required")
	}
	return nil
}

func validateUpstreamBaseURL(envKey, rawURL, environment string) error {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return fmt.Errorf("%s is required", envKey)
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return fmt.Errorf("%s must be a valid absolute URL", envKey)
	}
	if strings.EqualFold(environment, "production") && isLoopbackHost(parsed.Hostname()) {
		return fmt.Errorf("%s cannot use a loopback host in production", envKey)
	}
	return nil
}

func isLoopbackHost(host string) bool {
	trimmed := strings.TrimSpace(host)
	if trimmed == "" {
		return false
	}
	if strings.EqualFold(trimmed, "localhost") {
		return true
	}
	ip := net.ParseIP(trimmed)
	return ip != nil && ip.IsLoopback()
}

// DSN returns the PostgreSQL connection string
func (c *DatabaseConfig) DSN() string {
	return fmt.Sprintf(
		"host=%s port=%d user=%s password=%s dbname=%s sslmode=%s",
		c.Host, c.Port, c.User, c.Password, c.Database, c.SSLMode,
	)
}

// Addr returns the Redis address
func (c *RedisConfig) Addr() string {
	if c.addr != "" {
		return c.addr
	}
	return fmt.Sprintf("%s:%d", c.Host, c.Port)
}

// loadRedisConfig loads Redis config with support for standalone and sentinel
func loadRedisConfig() RedisConfig {
	mode := getEnvOrDefault("REDIS_MODE", "standalone")
	addr := getEnvOrDefault("REDIS_ADDR", "")
	host := getEnvOrDefault("REDIS_HOST", "localhost")
	port := getEnvAsIntOrDefault("REDIS_PORT", 6379)
	if addr == "" {
		addr = fmt.Sprintf("%s:%d", host, port)
	}
	sentinelAddrsStr := getEnvOrDefault("REDIS_SENTINEL_ADDRS", "")
	var sentinelAddrs []string
	if sentinelAddrsStr != "" {
		for _, a := range strings.Split(sentinelAddrsStr, ",") {
			if t := strings.TrimSpace(a); t != "" {
				sentinelAddrs = append(sentinelAddrs, t)
			}
		}
	}
	return RedisConfig{
		Mode:             mode,
		Host:             host,
		Port:             port,
		addr:             addr,
		Password:         getEnvOrDefault("REDIS_PASSWORD", ""),
		SentinelPassword: getEnvOrDefault("REDIS_SENTINEL_PASSWORD", ""),
		SentinelAddrs:    sentinelAddrs,
		MasterName:       getEnvOrDefault("REDIS_MASTER_NAME", "mymaster"),
		KeyPrefix:        getEnvOrDefault("REDIS_KEY_PREFIX", "gig-service"),
		DB:               getEnvAsIntOrDefault("REDIS_DB", 0),
		PoolSize:         getEnvAsIntOrDefault("REDIS_POOL_SIZE", 10),
		MinIdleConns:     getEnvAsIntOrDefault("REDIS_MIN_IDLE_CONNS", 2),
	}
}

// Helper functions

func getEnvOrDefault(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvAsIntOrDefault(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intValue, err := strconv.Atoi(value); err == nil {
			return intValue
		}
	}
	return defaultValue
}

func getEnvAsBoolOrDefault(key string, defaultValue bool) bool {
	if value := os.Getenv(key); value != "" {
		if boolValue, err := strconv.ParseBool(value); err == nil {
			return boolValue
		}
	}
	return defaultValue
}

func getEnvAsDurationOrDefault(key string, defaultValue time.Duration) time.Duration {
	if value := os.Getenv(key); value != "" {
		if duration, err := time.ParseDuration(value); err == nil {
			return duration
		}
	}
	return defaultValue
}

func getEnvAsFloat64OrDefault(key string, defaultValue float64) float64 {
	if value := os.Getenv(key); value != "" {
		if f, err := strconv.ParseFloat(value, 64); err == nil {
			return f
		}
	}
	return defaultValue
}

func getEnvAsSlice(key string, defaultSlice []string, sep string) []string {
	value := os.Getenv(key)
	if value == "" {
		return defaultSlice
	}
	var out []string
	for _, s := range strings.Split(value, sep) {
		if t := strings.TrimSpace(s); t != "" {
			out = append(out, t)
		}
	}
	if len(out) == 0 {
		return defaultSlice
	}
	return out
}
