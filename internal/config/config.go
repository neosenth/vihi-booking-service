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
	PaymentDatabase     DatabaseConfig
	Redis               RedisConfig
	S3                  S3Config
	NATS                NATSConfig
	Rating              RatingConfig
	UserService         UserServiceConfig
	ChatService         ChatServiceConfig
	ContentService      ContentServiceConfig
	VerificationService VerificationServiceConfig
	LocalizationService LocalizationServiceConfig
	PaymentService      PaymentServiceConfig
	PaymentRail         PaymentRailConfig
	Home                HomeConfig
	Booking             BookingConfig
}

// BookingConfig tunes slot holds: how long a checkout reservation survives
// before it is treated as abandoned, and how often the sweeper purges expired
// holds.
type BookingConfig struct {
	HoldTTL       time.Duration
	SweepInterval time.Duration
}

// HomeConfig holds the dynamic, non-banner home-screen content served alongside
// the banners (so the whole dynamic home surface hydrates in one round trip).
type HomeConfig struct {
	SearchHints []string // rotating example queries for the search field
	DefaultCity string   // header fallback when no device/serviceable city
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
	LocalizationUpsert string
	LocalizationDelete string
	UserEvents         string
	// PaymentEvents is the subject the in-process payment rail PUBLISHES its
	// InternalEvents to (formerly vihi-payment-service's producer subject).
	PaymentEvents string
}

// RatingConfig holds rater-credibility weighting settings.
//
// RatingWeightBase is the floor weight every rating gets regardless of the
// rater's history (0..1); RatingWeightFullAt is the completed-booking count at
// which a rater's rating reaches full weight. Together they down-weight
// throwaway/sockpuppet ratings without zeroing new accounts.
type RatingConfig struct {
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

// PaymentRailConfig configures the in-process payment rail (formerly the
// standalone vihi-payment-service). It selects the PaymentProvider adapter and
// its parameters. PAYMENT_PROVIDER chooses the implementation (mock today;
// razorpay/cashfree later) with NO code change outside internal/payment.
// PlatformFeeBPS is the all-inclusive fee charged to the CUSTOMER on top of the
// provider's price (max 10%); the provider always receives their full quote.
// See PIVOT_IMPLEMENTATION_PLAN.md §2.6 / §2.7.
type PaymentRailConfig struct {
	Provider        string        // mock | razorpay | cashfree
	MockMode        string        // instant | delayed | fail
	MockSettleDelay time.Duration // delay before settling in "delayed" mock mode
	PlatformFeeBPS  int           // buyer-side fee in basis points (1000 = 10%)
	AdvanceBPS      int           // advance share in basis points (10000 = full-in-escrow)
	Currency        string

	// Real-PSP secret slots (Stage D only; unused under mock; never logged).
	RazorpayKeyID        string
	RazorpayKeySecret    string
	WebhookSigningSecret string
}

// Load loads configuration from environment variables
func Load() (*Config, error) {
	cfg := &Config{
		Service: ServiceConfig{
			Name:        getEnvOrDefault("SERVICE_NAME", "vihi-booking-service"),
			Host:        getEnvOrDefault("SERVICE_HOST", "0.0.0.0"),
			Port:        getEnvAsIntOrDefault("SERVICE_PORT", 8011),
			Environment: getEnvOrDefault("ENVIRONMENT", "development"),
			LogLevel:    getEnvOrDefault("LOG_LEVEL", "info"),
			ServiceName: getEnvOrDefault("SERVICE_NAME", "booking-service"),
			PublicEndpoints: map[string]bool{
				// Catalog browse + availability are unauthenticated (browse before login).
				// Working-hours Get/Set stay protected (provider-only).
				"/booking.v1.BookingService/ListServiceCategories":  true,
				"/booking.v1.BookingService/ListServicesInCategory": true,
				"/booking.v1.BookingService/ListCatalogItems":       true,
				"/booking.v1.BookingService/ListProsForService":     true,
				"/booking.v1.BookingService/GetProStorefront":       true,
				"/booking.v1.BookingService/GetProAvailability":     true,
				"/booking.v1.BookingService/ListHomeBanners":        true,
				"/booking.v1.BookingService/ListTopPros":            true,
			},
			InternalEndpoints: map[string]bool{
				// booking.v1.InternalBookingService — staff/admin escrow settlement.
				"/booking.v1.InternalBookingService/ResolveBookingDispute":          true,
				"/booking.v1.InternalBookingService/CancelInFlightBookingsForStaff": true,
				// Staff curated-catalog management (admin-service, X-Service-Name only).
				"/booking.v1.InternalBookingService/StaffListServiceCategories":     true,
				"/booking.v1.InternalBookingService/StaffUpsertServiceCategory":     true,
				"/booking.v1.InternalBookingService/StaffDeactivateServiceCategory": true,
				// Staff standardized-catalog (package-types + combos) + caps lookup.
				"/booking.v1.InternalBookingService/StaffListCatalogItems":      true,
				"/booking.v1.InternalBookingService/StaffUpsertCatalogItem":     true,
				"/booking.v1.InternalBookingService/StaffDeactivateCatalogItem": true,
				"/booking.v1.InternalBookingService/GetCatalogItems":            true,
				"/booking.v1.InternalBookingService/GetProviderStats":           true,
				// Staff home-banner CMS + curated image upload (admin-service).
				"/booking.v1.InternalBookingService/StaffListHomeBanners":            true,
				"/booking.v1.InternalBookingService/StaffUpsertHomeBanner":           true,
				"/booking.v1.InternalBookingService/StaffDeactivateHomeBanner":       true,
				"/booking.v1.InternalBookingService/StaffInitiateCatalogMediaUpload": true,
				"/booking.v1.InternalBookingService/StaffConfirmCatalogMediaUpload":  true,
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
			Database:        getEnvOrDefault("DB_NAME", "vihi_booking_db"),
			SSLMode:         getEnvOrDefault("DB_SSLMODE", "disable"),
			MaxOpenConns:    getEnvAsIntOrDefault("DB_MAX_OPEN_CONNS", 25),
			MaxIdleConns:    getEnvAsIntOrDefault("DB_MAX_IDLE_CONNS", 5),
			ConnMaxLifetime: getEnvAsDurationOrDefault("DB_CONN_MAX_LIFETIME", 5*time.Minute),
		},
		// The payment rail keeps its OWN database (vihi_payment_db) on a second
		// pool. PAYMENT_DB_* mirrors the standalone vihi-payment-service's DB_*
		// config (same defaults), so the merged binary serves both DBs.
		PaymentDatabase: DatabaseConfig{
			Host:            getEnvOrDefault("PAYMENT_DB_HOST", "localhost"),
			Port:            getEnvAsIntOrDefault("PAYMENT_DB_PORT", 5432),
			User:            getEnvOrDefault("PAYMENT_DB_USER", "vihi"),
			Password:        getEnvOrDefault("PAYMENT_DB_PASSWORD", "vihi"),
			Database:        getEnvOrDefault("PAYMENT_DB_NAME", "vihi_payment_db"),
			SSLMode:         getEnvOrDefault("PAYMENT_DB_SSLMODE", "disable"),
			MaxOpenConns:    getEnvAsIntOrDefault("PAYMENT_DB_MAX_OPEN_CONNS", 25),
			MaxIdleConns:    getEnvAsIntOrDefault("PAYMENT_DB_MAX_IDLE_CONNS", 5),
			ConnMaxLifetime: getEnvAsDurationOrDefault("PAYMENT_DB_CONN_MAX_LIFETIME", 5*time.Minute),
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
			Durable:   getEnvOrDefault("NATS_DURABLE", "vihi-booking-service"),
			Subjects: NATSSubjects{
				LocalizationUpsert: getEnvOrDefault("NATS_SUBJECT_LOCALIZATION_TEXT_UPSERT", "vihi.localization.text.upserted.v1"),
				LocalizationDelete: getEnvOrDefault("NATS_SUBJECT_LOCALIZATION_TEXT_DELETE", "vihi.localization.text.deleted.v1"),
				UserEvents:         getEnvOrDefault("NATS_SUBJECT_USER_EVENTS", "vihi.user.events.v1"),
				PaymentEvents:      getEnvOrDefault("NATS_SUBJECT_PAYMENT_EVENTS", "vihi.payment.events.v1"),
			},
		},
		Rating: RatingConfig{
			RatingWeightBase:   getEnvAsFloat64OrDefault("RATING_WEIGHT_BASE", 0.3),
			RatingWeightFullAt: getEnvAsIntOrDefault("RATING_WEIGHT_FULL_AT", 5),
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
			// The payment rail now lives in-process, so the escrow client
			// defaults to SELF (this service's own port). The client keeps its
			// X-Service-Name header + idempotency discipline unchanged.
			BaseURL:        getEnvOrDefault("PAYMENT_SERVICE_BASE_URL", fmt.Sprintf("http://localhost:%d", getEnvAsIntOrDefault("SERVICE_PORT", 8011))),
			Timeout:        getEnvAsDurationOrDefault("PAYMENT_SERVICE_TIMEOUT", 5*time.Second),
			PlatformFeeBPS: int64(getEnvAsIntOrDefault("PAYMENT_PLATFORM_FEE_BPS", 1000)),
			AdvanceBPS:     int64(getEnvAsIntOrDefault("PAYMENT_ADVANCE_BPS", 10000)),
			Currency:       getEnvOrDefault("PAYMENT_CURRENCY", "INR"),
			EventsSubject:  getEnvOrDefault("NATS_SUBJECT_PAYMENT_EVENTS", "vihi.payment.events.v1"),
		},
		PaymentRail: PaymentRailConfig{
			Provider:             getEnvOrDefault("PAYMENT_PROVIDER", "mock"),
			MockMode:             getEnvOrDefault("PAYMENT_MOCK_MODE", "instant"),
			MockSettleDelay:      getEnvAsDurationOrDefault("PAYMENT_MOCK_SETTLE_DELAY", 10*time.Second),
			PlatformFeeBPS:       getEnvAsIntOrDefault("PAYMENT_PLATFORM_FEE_BPS", 1000), // 10% all-in
			AdvanceBPS:           getEnvAsIntOrDefault("PAYMENT_ADVANCE_BPS", 10000),     // full-in-escrow
			Currency:             getEnvOrDefault("PAYMENT_CURRENCY", "INR"),
			RazorpayKeyID:        getEnvOrDefault("PAYMENT_RAZORPAY_KEY_ID", ""),
			RazorpayKeySecret:    getEnvOrDefault("PAYMENT_RAZORPAY_KEY_SECRET", ""),
			WebhookSigningSecret: getEnvOrDefault("PAYMENT_WEBHOOK_SIGNING_SECRET", ""),
		},
		Home: HomeConfig{
			SearchHints: getEnvAsSlice("HOME_SEARCH_HINTS", []string{"hair botox", "bridal", "facial", "massage"}, ","),
			DefaultCity: getEnvOrDefault("HOME_DEFAULT_CITY", "Bengaluru"),
		},
		Booking: BookingConfig{
			HoldTTL:       getEnvAsDurationOrDefault("BOOKING_HOLD_TTL", 10*time.Minute),
			SweepInterval: getEnvAsDurationOrDefault("BOOKING_HOLD_SWEEP_INTERVAL", time.Minute),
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
	if c.PaymentDatabase.Host == "" {
		return fmt.Errorf("payment database host is required")
	}
	if c.PaymentDatabase.Database == "" {
		return fmt.Errorf("payment database name is required")
	}
	// Payment-rail invariants (mirrors the standalone vihi-payment-service's
	// config.Validate — same envs, same ranges).
	switch c.PaymentRail.Provider {
	case "mock", "razorpay", "cashfree":
	default:
		return fmt.Errorf("invalid PAYMENT_PROVIDER %q (want mock|razorpay|cashfree)", c.PaymentRail.Provider)
	}
	if c.PaymentRail.PlatformFeeBPS < 0 || c.PaymentRail.PlatformFeeBPS > 1000 {
		return fmt.Errorf("PAYMENT_PLATFORM_FEE_BPS %d out of range (0..1000 = max 10%%)", c.PaymentRail.PlatformFeeBPS)
	}
	if c.PaymentRail.AdvanceBPS <= 0 || c.PaymentRail.AdvanceBPS > 10000 {
		return fmt.Errorf("PAYMENT_ADVANCE_BPS %d out of range (1..10000)", c.PaymentRail.AdvanceBPS)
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
		KeyPrefix:        getEnvOrDefault("REDIS_KEY_PREFIX", "booking-service"),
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
