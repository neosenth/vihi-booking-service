package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"connectrpc.com/connect"
	"connectrpc.com/grpcreflect"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/client"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/config"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/handler"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/middleware"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/service"
	natspkg "git.xsenth.com/neosenth/vihi-gig-service/pkg/nats"
	s3storage "git.xsenth.com/neosenth/vihi-gig-service/pkg/s3"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
	"github.com/redis/go-redis/v9"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

func main() {
	log.Println("Starting vihi-gig-service...")

	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("Failed to load configuration: %v", err)
	}

	log.Printf("Environment: %s", cfg.Service.Environment)

	// Connect to PostgreSQL
	db, err := connectDB(cfg.Database)
	if err != nil {
		log.Fatalf("Failed to connect to database: %v", err)
	}
	defer db.Close()
	log.Println("Connected to PostgreSQL")

	// Connect to Redis
	redisClient := connectRedis(cfg.Redis)
	defer redisClient.Close()

	// Verify Redis connection
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := redisClient.Ping(ctx).Err(); err != nil {
		log.Fatalf("Failed to connect to Redis: %v", err)
	}
	log.Println("Connected to Redis")

	// Initialize repositories
	gigRepo := repository.NewGigRepository(db)
	orderRepo := repository.NewOrderRepository(db)
	workflowRepo := repository.NewWorkflowRepository(db)
	workflowEventRepo := repository.NewWorkflowEventRepository(db)
	outboxRepo := repository.NewWorkflowOutboxRepository(db)
	quoteRepo := repository.NewQuoteRepository(db)
	quotaRepo := repository.NewQuotaRepository(db)
	ratingRepo := repository.NewRatingRepository(db)
	cancellationRepo := repository.NewCancellationRepository(db)

	// Initialize user client (for phone lookup in quote quota)
	userClient := client.NewUserClient(cfg.UserService.BaseURL, 5*time.Second)
	log.Printf("User service client initialized: %s", cfg.UserService.BaseURL)

	// Initialize chat client (for conversation creation on quote accept)
	chatClient := client.NewChatClient(cfg.ChatService.BaseURL, 5*time.Second)
	log.Printf("Chat service client initialized: %s", cfg.ChatService.BaseURL)

	contentClient := client.NewContentClient(cfg.ContentService.BaseURL, 5*time.Second)
	log.Printf("Content service client initialized: %s", cfg.ContentService.BaseURL)

	// Initialize S3 client (for direct review-media uploads)
	s3Client, err := s3storage.NewClient(s3storage.ClientConfig{
		Endpoint:        cfg.S3.Endpoint,
		Region:          cfg.S3.Region,
		AccessKeyID:     cfg.S3.AccessKeyID,
		SecretAccessKey: cfg.S3.SecretAccessKey,
		MediaBucket:     cfg.S3.MediaBucket,
		UsePathStyle:    cfg.S3.UsePathStyle,
		UseSSL:          cfg.S3.UseSSL,
		UploadExpiry:    cfg.S3.UploadExpiry,
	})
	if err != nil {
		log.Fatalf("Failed to initialize S3 client: %v", err)
	}

	// Optional NATS producer for gig events (notifications)
	var gigProducer *natspkg.Producer
	if len(cfg.NATS.Servers) > 0 && cfg.NATS.Subjects.GigEvents != "" {
		var err error
		gigProducer, err = natspkg.NewProducer(cfg.NATS.Servers, cfg.NATS.AuthToken, cfg.NATS.Subjects.GigEvents)
		if err != nil {
			log.Fatalf("Failed to create gig events NATS producer: %v", err)
		}
		defer gigProducer.Close()
		log.Printf("Gig events NATS producer initialized: subject=%s", cfg.NATS.Subjects.GigEvents)
	} else {
		log.Println("NATS not configured; gig event notifications disabled")
	}

	// Initialize service
	gigService := service.NewGigService(
		gigRepo,
		orderRepo,
		workflowRepo,
		workflowEventRepo,
		outboxRepo,
		quoteRepo,
		quotaRepo,
		ratingRepo,
		cancellationRepo,
		userClient,
		chatClient,
		contentClient,
		s3Client,
		redisClient,
		gigProducer,
		cfg,
	)

	// Initialize handlers
	gigHandler := handler.NewGigHandler(gigService)
	internalHandler := handler.NewInternalGigHandler(gigService)

	// Create interceptors
	interceptors := connect.WithInterceptors(
		middleware.NewAuthInterceptor(cfg),
	)

	// Register Connect-RPC handlers
	gigPath, gigConnectHandler := handler.NewGigServiceHandler(gigHandler, interceptors)
	internalPath, internalConnectHandler := handler.NewInternalGigServiceHandler(internalHandler, interceptors)

	// Create HTTP mux
	mux := http.NewServeMux()
	mux.Handle(gigPath, gigConnectHandler)
	mux.Handle(internalPath, internalConnectHandler)

	// gRPC reflection for gateway discovery
	if cfg.Service.EnableReflection {
		reflector := grpcreflect.NewStaticReflector(
			handler.GigServiceName,
			handler.InternalGigServiceName,
		)
		mux.Handle(grpcreflect.NewHandlerV1(reflector))
		mux.Handle(grpcreflect.NewHandlerV1Alpha(reflector))
		log.Printf("gRPC reflection enabled for %s & %s", handler.GigServiceName, handler.InternalGigServiceName)
	}

	// Health check endpoint
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	// Ready check endpoint
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		checks := []readinessCheck{
			readyCheck("database", pingReady(r.Context(), db.PingContext)),
			readyCheck("redis", func() error {
				ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
				defer cancel()
				return redisClient.Ping(ctx).Err()
			}),
		}
		if strings.TrimSpace(cfg.UserService.BaseURL) != "" {
			checks = append(checks, readyCheck("user-service", func() error {
				return checkHTTPDependency(r.Context(), cfg.UserService.BaseURL)
			}))
		}
		if strings.TrimSpace(cfg.ChatService.BaseURL) != "" {
			checks = append(checks, readyCheck("chat-service", func() error {
				return checkHTTPDependency(r.Context(), cfg.ChatService.BaseURL)
			}))
		}
		if strings.TrimSpace(cfg.ContentService.BaseURL) != "" {
			checks = append(checks, readyCheck("content-service", func() error {
				return checkHTTPDependency(r.Context(), cfg.ContentService.BaseURL)
			}))
		}
		writeReadiness(w, checks)
	})

	// Create server
	addr := fmt.Sprintf("%s:%d", cfg.Service.Host, cfg.Service.Port)
	server := &http.Server{
		Addr:         addr,
		Handler:      h2c.NewHandler(mux, &http2.Server{}),
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	// Start server in goroutine
	go func() {
		log.Printf("Server listening on %s", addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server failed: %v", err)
		}
	}()

	// Gig expiry cron: mark open gigs with deadline < now as expired
	cronCtx, cronCancel := context.WithCancel(context.Background())
	defer cronCancel()
	if cfg.Gig.ExpiryCheckInterval > 0 {
		go runExpiryCron(cronCtx, gigService, cfg.Gig.ExpiryCheckInterval)
		log.Printf("Gig expiry cron started (interval=%s)", cfg.Gig.ExpiryCheckInterval)
	}

	dispatcherCtx, dispatcherCancel := context.WithCancel(context.Background())
	defer dispatcherCancel()
	go gigService.StartWorkflowOutboxDispatcher(dispatcherCtx)

	// Wait for interrupt signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down server...")
	cronCancel() // stop expiry cron
	dispatcherCancel()

	// Graceful shutdown with timeout
	ctx, cancel = context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Printf("Server forced to shutdown: %v", err)
	}

	log.Println("Server stopped")
}

// runExpiryCron runs ExpireDueGigs at the given interval until ctx is cancelled.
func runExpiryCron(ctx context.Context, gigService *service.GigService, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := gigService.ExpireDueGigs(context.Background()); err != nil {
				log.Printf("[Gig] expiry cron error: %v", err)
			}
		}
	}
}

func connectDB(cfg config.DatabaseConfig) (*sqlx.DB, error) {
	db, err := sqlx.Connect("postgres", cfg.DSN())
	if err != nil {
		return nil, fmt.Errorf("failed to connect to database: %w", err)
	}

	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.ConnMaxLifetime)

	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	return db, nil
}

func connectRedis(cfg config.RedisConfig) *redis.Client {
	if cfg.Mode == "sentinel" {
		opts := &redis.FailoverOptions{
			MasterName:    cfg.MasterName,
			SentinelAddrs: cfg.SentinelAddrs,
			Password:      cfg.Password,
			DB:            cfg.DB,
			PoolSize:      cfg.PoolSize,
			MinIdleConns:  cfg.MinIdleConns,
		}
		if cfg.SentinelPassword != "" {
			opts.SentinelPassword = cfg.SentinelPassword
		}
		return redis.NewFailoverClient(opts)
	}
	return redis.NewClient(&redis.Options{
		Addr:         cfg.Addr(),
		Password:     cfg.Password,
		DB:           cfg.DB,
		PoolSize:     cfg.PoolSize,
		MinIdleConns: cfg.MinIdleConns,
	})
}

type readinessCheck struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Detail string `json:"detail,omitempty"`
}

type readinessResponse struct {
	Status string           `json:"status"`
	Checks []readinessCheck `json:"checks"`
}

func readyCheck(name string, fn func() error) readinessCheck {
	if err := fn(); err != nil {
		return readinessCheck{Name: name, Status: "fail", Detail: err.Error()}
	}
	return readinessCheck{Name: name, Status: "ok"}
}

func pingReady(ctx context.Context, fn func(context.Context) error) func() error {
	return func() error {
		readyCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		return fn(readyCtx)
	}
}

func checkHTTPDependency(ctx context.Context, baseURL string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(baseURL, "/")+"/health", nil)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	return nil
}

func writeReadiness(w http.ResponseWriter, checks []readinessCheck) {
	status := http.StatusOK
	body := readinessResponse{Status: "ok", Checks: checks}
	for _, check := range checks {
		if check.Status != "ok" {
			status = http.StatusServiceUnavailable
			body.Status = "fail"
			break
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
