package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"connectrpc.com/connect"
	"connectrpc.com/grpcreflect"
	"git.xsenth.com/neosenth/vihi-job-service/internal/client"
	"git.xsenth.com/neosenth/vihi-job-service/internal/config"
	"git.xsenth.com/neosenth/vihi-job-service/internal/consumer"
	"git.xsenth.com/neosenth/vihi-job-service/internal/handler"
	"git.xsenth.com/neosenth/vihi-job-service/internal/middleware"
	"git.xsenth.com/neosenth/vihi-job-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-job-service/internal/service"
	natspkg "git.xsenth.com/neosenth/vihi-job-service/pkg/nats"
	s3storage "git.xsenth.com/neosenth/vihi-job-service/pkg/s3"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
	"github.com/redis/go-redis/v9"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

func main() {
	log.Println("Starting vihi-job-service...")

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
	jobRepo := repository.NewJobRepository(db)
	orderRepo := repository.NewOrderRepository(db)
	workflowRepo := repository.NewWorkflowRepository(db)
	workflowEventRepo := repository.NewWorkflowEventRepository(db)
	outboxRepo := repository.NewWorkflowOutboxRepository(db)
	bidRepo := repository.NewBidRepository(db)
	quotaRepo := repository.NewQuotaRepository(db)
	ratingRepo := repository.NewRatingRepository(db)
	smartMsgRepo := repository.NewSmartMessageRepository(db)
	cancellationRepo := repository.NewCancellationRepository(db)

	// Initialize user client (for phone lookup in bid quota)
	userClient := client.NewUserClient(cfg.UserService.BaseURL, 5*time.Second)
	log.Printf("User service client initialized: %s", cfg.UserService.BaseURL)

	// Initialize chat client (for conversation creation on bid accept)
	chatClient := client.NewChatClient(cfg.ChatService.BaseURL, 5*time.Second)
	log.Printf("Chat service client initialized: %s", cfg.ChatService.BaseURL)

	// Initialize video client (for linked video availability checks)
	videoClient := client.NewVideoClient(cfg.VideoService.BaseURL, 5*time.Second)
	log.Printf("Video service client initialized: %s", cfg.VideoService.BaseURL)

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

	// Optional NATS producer for job events (notifications)
	var jobProducer *natspkg.Producer
	if len(cfg.NATS.Servers) > 0 && cfg.NATS.Subjects.JobEvents != "" {
		var err error
		jobProducer, err = natspkg.NewProducer(cfg.NATS.Servers, cfg.NATS.AuthToken, cfg.NATS.Subjects.JobEvents)
		if err != nil {
			log.Fatalf("Failed to create job events NATS producer: %v", err)
		}
		defer jobProducer.Close()
		log.Printf("Job events NATS producer initialized: subject=%s", cfg.NATS.Subjects.JobEvents)
	} else {
		log.Println("NATS not configured; job event notifications disabled")
	}

	// Initialize service
	jobService := service.NewJobService(
		jobRepo,
		orderRepo,
		workflowRepo,
		workflowEventRepo,
		outboxRepo,
		bidRepo,
		quotaRepo,
		ratingRepo,
		smartMsgRepo,
		cancellationRepo,
		userClient,
		chatClient,
		videoClient,
		s3Client,
		redisClient,
		jobProducer,
		cfg,
	)

	// Initialize handlers
	jobHandler := handler.NewJobHandler(jobService)
	internalHandler := handler.NewInternalJobHandler(jobService)

	var eventsConsumer *consumer.EventsConsumer
	if len(cfg.NATS.Servers) > 0 && cfg.NATS.Subjects.VideoLifecycleRaw != "" {
		eventsConsumer = consumer.NewEventsConsumer(&cfg.NATS, jobService)
		eventsConsumer.Start()
		log.Printf("Video lifecycle consumer started: subject=%s durable=%s", cfg.NATS.Subjects.VideoLifecycleRaw, cfg.NATS.Durable)
	} else {
		log.Printf("Video lifecycle consumer disabled (servers=%d subject=%q)", len(cfg.NATS.Servers), cfg.NATS.Subjects.VideoLifecycleRaw)
	}

	// Create interceptors
	interceptors := connect.WithInterceptors(
		middleware.NewAuthInterceptor(cfg),
	)

	// Register Connect-RPC handlers
	jobPath, jobConnectHandler := handler.NewJobServiceHandler(jobHandler, interceptors)
	internalPath, internalConnectHandler := handler.NewInternalJobServiceHandler(internalHandler, interceptors)

	// Create HTTP mux
	mux := http.NewServeMux()
	mux.Handle(jobPath, jobConnectHandler)
	mux.Handle(internalPath, internalConnectHandler)

	// gRPC reflection for gateway discovery
	if cfg.Service.EnableReflection {
		reflector := grpcreflect.NewStaticReflector(
			handler.JobServiceName,
			handler.InternalJobServiceName,
		)
		mux.Handle(grpcreflect.NewHandlerV1(reflector))
		mux.Handle(grpcreflect.NewHandlerV1Alpha(reflector))
		log.Printf("gRPC reflection enabled for %s & %s", handler.JobServiceName, handler.InternalJobServiceName)
	}

	// Health check endpoint
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	// Ready check endpoint
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		if err := db.Ping(); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte("Database not ready"))
			return
		}
		if err := redisClient.Ping(context.Background()).Err(); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte("Redis not ready"))
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("Ready"))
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

	// Job expiry cron: mark open jobs with deadline < now as expired
	cronCtx, cronCancel := context.WithCancel(context.Background())
	defer cronCancel()
	if cfg.Job.ExpiryCheckInterval > 0 {
		go runExpiryCron(cronCtx, jobService, cfg.Job.ExpiryCheckInterval)
		log.Printf("Job expiry cron started (interval=%s)", cfg.Job.ExpiryCheckInterval)
	}

	dispatcherCtx, dispatcherCancel := context.WithCancel(context.Background())
	defer dispatcherCancel()
	go jobService.StartWorkflowOutboxDispatcher(dispatcherCtx)

	// Wait for interrupt signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down server...")
	cronCancel() // stop expiry cron
	dispatcherCancel()
	if eventsConsumer != nil {
		if err := eventsConsumer.Stop(); err != nil {
			log.Printf("Video lifecycle consumer stop failed: %v", err)
		}
	}

	// Graceful shutdown with timeout
	ctx, cancel = context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Printf("Server forced to shutdown: %v", err)
	}

	log.Println("Server stopped")
}

// runExpiryCron runs ExpireDueJobs at the given interval until ctx is cancelled.
func runExpiryCron(ctx context.Context, jobService *service.JobService, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := jobService.ExpireDueJobs(context.Background()); err != nil {
				log.Printf("[Job] expiry cron error: %v", err)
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
