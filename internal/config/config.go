package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all service configuration
type Config struct {
	Service        ServiceConfig
	Database       DatabaseConfig
	Redis          RedisConfig
	S3             S3Config
	NATS           NATSConfig
	Job            JobConfig
	UserService    UserServiceConfig
	ChatService    ChatServiceConfig
	ContentService ContentServiceConfig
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
	JobEvents         string
	VideoLifecycleRaw string
}

// JobConfig holds job-specific settings
type JobConfig struct {
	DefaultBidQuota        int
	MaxJobsPerDay          int
	JobPostReservationTTL  time.Duration
	DefaultCurrency        string
	DefaultRadiusKm        float64
	ExpiryCheckInterval    time.Duration // how often to run job expiry (open jobs with deadline < now → expired)
	ReviewMaxTextLength    int
	ReviewMaxPhotos        int
	ReviewMaxVideos        int
	ReviewRateLimitPerHour int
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

// Load loads configuration from environment variables
func Load() (*Config, error) {
	cfg := &Config{
		Service: ServiceConfig{
			Name:            getEnvOrDefault("SERVICE_NAME", "vihi-job-service"),
			Host:            getEnvOrDefault("SERVICE_HOST", "0.0.0.0"),
			Port:            getEnvAsIntOrDefault("SERVICE_PORT", 8011),
			Environment:     getEnvOrDefault("ENVIRONMENT", "development"),
			LogLevel:        getEnvOrDefault("LOG_LEVEL", "info"),
			ServiceName:     getEnvOrDefault("SERVICE_NAME", "job-service"),
			PublicEndpoints: make(map[string]bool),
			InternalEndpoints: map[string]bool{
				"/job.v1.InternalJobService/GetJobByContentId":          true,
				"/job.v1.InternalJobService/BatchGetJobsByContentIds":   true,
				"/job.v1.InternalJobService/BatchGetBidStatesByBidder":  true,
				"/job.v1.InternalJobService/ValidateJobPostReservation": true,
				"/job.v1.InternalJobService/ListMyPostedJobs":           true, // feed-service GetJobPostedFeed
				"/job.v1.InternalJobService/ListMyOrders":               true, // feed-service GetJobDoneFeed
				"/job.v1.InternalJobService/BatchGetJobsByJobIds":       true, // feed-service GetJobDoneFeed
				"/job.v1.InternalJobService/CanArchiveContent":          true,
				"/job.v1.InternalJobService/CanBlockUsers":              true,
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
			Database:        getEnvOrDefault("DB_NAME", "vihi_job_db"),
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
			Durable:   getEnvOrDefault("NATS_DURABLE", "vihi-job-service"),
			Subjects: NATSSubjects{
				JobEvents:         getEnvOrDefault("NATS_SUBJECT_JOB_EVENTS", "vihi.job.events.v1"),
				VideoLifecycleRaw: getEnvOrDefault("NATS_SUBJECT_VIDEO_LIFECYCLE", "vihi.video.lifecycle.events.v1"),
			},
		},
		Job: JobConfig{
			DefaultBidQuota:        getEnvAsIntOrDefault("JOB_DEFAULT_BID_QUOTA", 5),
			MaxJobsPerDay:          getEnvAsIntOrDefault("JOB_MAX_JOBS_PER_DAY", 3),
			JobPostReservationTTL:  getEnvAsDurationOrDefault("JOB_POST_RESERVATION_TTL", 15*time.Minute),
			DefaultCurrency:        getEnvOrDefault("JOB_DEFAULT_CURRENCY", "INR"),
			ExpiryCheckInterval:    getEnvAsDurationOrDefault("JOB_EXPIRY_CHECK_INTERVAL", 15*time.Minute),
			DefaultRadiusKm:        getEnvAsFloat64OrDefault("JOB_DEFAULT_RADIUS_KM", 50.0),
			ReviewMaxTextLength:    getEnvAsIntOrDefault("JOB_REVIEW_MAX_TEXT_LENGTH", 2000),
			ReviewMaxPhotos:        getEnvAsIntOrDefault("JOB_REVIEW_MAX_PHOTOS", 6),
			ReviewMaxVideos:        getEnvAsIntOrDefault("JOB_REVIEW_MAX_VIDEOS", 2),
			ReviewRateLimitPerHour: getEnvAsIntOrDefault("JOB_REVIEW_RATE_LIMIT_PER_HOUR", 20),
		},
		UserService: UserServiceConfig{
			BaseURL: getEnvOrDefault("USER_SERVICE_BASE_URL", "http://vihi-user-service:8001"),
		},
		ChatService: ChatServiceConfig{
			BaseURL: getEnvOrDefault("CHAT_SERVICE_BASE_URL", "http://vihi-chat-service:8005"),
		},
		ContentService: ContentServiceConfig{
			BaseURL: getEnvOrDefault("CONTENT_SERVICE_BASE_URL", "http://vihi-content-service:8016"),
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
	if c.Job.DefaultBidQuota < 1 {
		return fmt.Errorf("JOB_DEFAULT_BID_QUOTA must be at least 1")
	}
	if c.Job.MaxJobsPerDay < 1 {
		return fmt.Errorf("JOB_MAX_JOBS_PER_DAY must be at least 1")
	}
	if c.Job.JobPostReservationTTL < time.Minute {
		return fmt.Errorf("JOB_POST_RESERVATION_TTL must be at least 1m")
	}
	if c.Job.ReviewMaxTextLength < 1 {
		return fmt.Errorf("JOB_REVIEW_MAX_TEXT_LENGTH must be at least 1")
	}
	if c.Job.ReviewMaxPhotos < 0 {
		return fmt.Errorf("JOB_REVIEW_MAX_PHOTOS cannot be negative")
	}
	if c.Job.ReviewMaxVideos < 0 {
		return fmt.Errorf("JOB_REVIEW_MAX_VIDEOS cannot be negative")
	}
	if c.Job.ReviewRateLimitPerHour < 1 {
		return fmt.Errorf("JOB_REVIEW_RATE_LIMIT_PER_HOUR must be at least 1")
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
		KeyPrefix:        getEnvOrDefault("REDIS_KEY_PREFIX", "job-service"),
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
