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
	"git.xsenth.com/neosenth/vihi-booking-service/internal/accountdeletion"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/client"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/config"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/handler"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/holds"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/middleware"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/payment"
	paymentdeletion "git.xsenth.com/neosenth/vihi-booking-service/internal/payment/accountdeletion"
	paymenthandler "git.xsenth.com/neosenth/vihi-booking-service/internal/payment/handler"
	paymentrepository "git.xsenth.com/neosenth/vihi-booking-service/internal/payment/repository"
	paymentservice "git.xsenth.com/neosenth/vihi-booking-service/internal/payment/service"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/service"
	natspkg "git.xsenth.com/neosenth/vihi-booking-service/pkg/nats"
	"git.xsenth.com/neosenth/vihi-booking-service/pkg/s3"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
	"github.com/redis/go-redis/v9"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

func main() {
	log.Println("Starting vihi-booking-service...")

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

	// The in-process payment rail keeps its OWN database (vihi_payment_db) on a
	// second pool — the two schemas never share a connection or a transaction.
	paymentDB, err := connectDB(cfg.PaymentDatabase)
	if err != nil {
		log.Fatalf("Failed to connect to payment database: %v", err)
	}
	defer paymentDB.Close()
	log.Println("Connected to payment PostgreSQL")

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
	ratingRepo := repository.NewRatingRepositoryWithWeighting(db, cfg.Rating.RatingWeightBase, cfg.Rating.RatingWeightFullAt)
	catalogRepo := repository.NewCatalogRepository(db)
	catalogItemRepo := repository.NewCatalogItemRepository(db)
	workingHoursRepo := repository.NewWorkingHoursRepository(db)
	bookingRepo := repository.NewBookingRepository(db)
	cartRepo := repository.NewCartRepository(db)
	bannerRepo := repository.NewHomeBannerRepository(db)

	// S3/R2 client for curated catalog + banner image uploads (presigned PUT).
	s3Client, err := s3.NewClient(s3.ClientConfig{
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
	log.Printf("S3/R2 client initialized: bucket=%s", cfg.S3.MediaBucket)

	// Initialize user client (provider storefront, serviceability, pro listing).
	userClient := client.NewUserClient(cfg.UserService.BaseURL, 5*time.Second)
	log.Printf("User service client initialized: %s", cfg.UserService.BaseURL)

	// Payment-service client (escrow rail; bookings drive money directly with
	// idempotency-key discipline — see internal/service/booking.go).
	paymentClient := client.NewPaymentClient(cfg.PaymentService.BaseURL, cfg.PaymentService.Timeout)
	log.Printf("Payment service client initialized: %s", cfg.PaymentService.BaseURL)

	// ---- In-process payment rail (formerly vihi-payment-service) ----
	// payment.v1.PaymentService (public) + payment.v1.InternalPaymentService
	// (machine-only) served from this binary, against the payment DB pool.
	paymentRepo := paymentrepository.NewRepository(paymentDB)

	// Optional NATS producer for payment internal events; the message flow is
	// unchanged (subject vihi.payment.events.v1), only the publisher now lives
	// in the same process as its consumer.
	var paymentProducer *natspkg.Producer
	if len(cfg.NATS.Servers) > 0 && cfg.NATS.Subjects.PaymentEvents != "" {
		paymentProducer, err = natspkg.NewProducer(cfg.NATS.Servers, cfg.NATS.AuthToken, cfg.NATS.Subjects.PaymentEvents)
		if err != nil {
			log.Fatalf("Failed to create payment events NATS producer: %v", err)
		}
		defer paymentProducer.Close()
		log.Printf("Payment events NATS producer initialized: subject=%s", cfg.NATS.Subjects.PaymentEvents)
	} else {
		log.Println("NATS not configured; payment event publishing disabled")
	}

	var paymentEmit payment.EmitFunc
	if paymentProducer != nil {
		paymentEmit = paymentProducer.EmitFunc()
	}

	// PaymentProvider (mock today; razorpay/cashfree return an explicit
	// unimplemented error — never a fake — PIVOT_IMPLEMENTATION_PLAN.md §2.6).
	paymentProvider, err := payment.NewProvider(payment.ProviderParams{
		Provider:    cfg.PaymentRail.Provider,
		MockMode:    cfg.PaymentRail.MockMode,
		Currency:    cfg.PaymentRail.Currency,
		SettleDelay: cfg.PaymentRail.MockSettleDelay,
		Emit:        paymentEmit,
	})
	if err != nil {
		log.Fatalf("Failed to construct payment provider: %v", err)
	}
	log.Printf("Payment provider initialized: %s (mock mode=%s)", paymentProvider.Name(), cfg.PaymentRail.MockMode)

	paymentSvc := paymentservice.NewPaymentService(paymentRepo, paymentProvider, paymentEmit, paymentservice.Config{
		Provider:       cfg.PaymentRail.Provider,
		PlatformFeeBPS: cfg.PaymentRail.PlatformFeeBPS,
		Currency:       cfg.PaymentRail.Currency,
	})
	paymentPublicHandler := paymenthandler.NewPaymentHandler(paymentSvc)
	paymentInternalHandler := paymenthandler.NewInternalPaymentHandler(paymentSvc)

	// Booking service (booking.v1).
	bookingService := service.NewBookingService(bookingRepo, paymentClient, cfg.PaymentService.PlatformFeeBPS, cfg.PaymentService.Currency)
	bookingService.SetRatingStore(ratingRepo)
	bookingService.SetHoldTTL(cfg.Booking.HoldTTL)
	bookingHandler := handler.NewBookingHandler(catalogRepo, catalogItemRepo, workingHoursRepo, userClient, ratingRepo, bookingService, bookingRepo, cartRepo, bannerRepo, cfg.Home.SearchHints, cfg.Home.DefaultCity)
	internalBookingHandler := handler.NewInternalBookingHandler(bookingService, catalogRepo, catalogItemRepo, bannerRepo, ratingRepo, bookingRepo, s3Client, cfg.Service.MediaCDNDomain)

	// Account-deletion worker (PII purge on user account deletion).
	deletionWorkerCtx, deletionWorkerCancel := context.WithCancel(context.Background())
	defer deletionWorkerCancel()
	deletionWorker := accountdeletion.NewWorker(db, cfg.NATS.Servers, cfg.NATS.AuthToken, cfg.NATS.Subjects.UserEvents, cfg.NATS.Subjects.LocalizationDelete)
	if err := deletionWorker.Start(deletionWorkerCtx); err != nil {
		log.Printf("Account deletion worker disabled: %v", err)
	} else {
		defer deletionWorker.Stop()
		log.Println("Account deletion worker started")
	}

	// Payment account-deletion participant (redact-not-delete financial rows).
	// Keeps its own durable (vihi-payment-service-account-deletion) and saga
	// service_name ("payment") so the user-service deletion saga is unchanged.
	paymentDeletionWorker := paymentdeletion.NewWorker(paymentDB, cfg.NATS.Servers, cfg.NATS.AuthToken, cfg.NATS.Subjects.UserEvents)
	if err := paymentDeletionWorker.Start(deletionWorkerCtx); err != nil {
		log.Printf("Payment account deletion worker disabled: %v", err)
	} else {
		defer paymentDeletionWorker.Stop()
		log.Println("Payment account deletion worker started")
	}

	// Slot-hold sweeper: releases abandoned checkout holds so their slots free up.
	holdSweeperCtx, holdSweeperCancel := context.WithCancel(context.Background())
	defer holdSweeperCancel()
	holdSweeper := holds.NewSweeper(bookingRepo, cfg.Booking.SweepInterval)
	holdSweeper.Start(holdSweeperCtx)
	defer holdSweeper.Stop()
	log.Println("Slot-hold sweeper started")

	// Create interceptors
	interceptors := connect.WithInterceptors(
		middleware.NewAuthInterceptor(cfg),
	)

	// Register Connect-RPC handlers
	bookingPath, bookingConnectHandler := handler.NewBookingServiceHandler(bookingHandler, interceptors)
	internalBookingPath, internalBookingConnectHandler := handler.NewInternalBookingServiceHandler(internalBookingHandler, interceptors)

	// Payment rail handlers are mounted with NO auth interceptor, exactly like
	// the standalone vihi-payment-service (its main.go used empty interceptors):
	// PaymentService is gateway-fronted, InternalPaymentService is machine-only
	// behind the network boundary. Connect interceptors attach per-handler, so
	// booking's auth interceptor does not apply to the payment.v1 paths.
	paymentInterceptors := connect.WithInterceptors()
	paymentPublicPath, paymentPublicConnectHandler := paymenthandler.NewPaymentServiceHandler(paymentPublicHandler, paymentInterceptors)
	paymentInternalPath, paymentInternalConnectHandler := paymenthandler.NewInternalPaymentServiceHandler(paymentInternalHandler, paymentInterceptors)

	// Create HTTP mux
	mux := http.NewServeMux()
	mux.Handle(bookingPath, bookingConnectHandler)
	mux.Handle(internalBookingPath, internalBookingConnectHandler)
	mux.Handle(paymentPublicPath, paymentPublicConnectHandler)
	mux.Handle(paymentInternalPath, paymentInternalConnectHandler)

	// gRPC reflection for gateway discovery
	if cfg.Service.EnableReflection {
		reflector := grpcreflect.NewStaticReflector(
			handler.BookingServiceName,
			handler.InternalBookingServiceName,
			paymenthandler.PaymentServiceName,
			paymenthandler.InternalPaymentServiceName,
		)
		mux.Handle(grpcreflect.NewHandlerV1(reflector))
		mux.Handle(grpcreflect.NewHandlerV1Alpha(reflector))
		log.Printf("gRPC reflection enabled for %s, %s, %s & %s",
			handler.BookingServiceName, handler.InternalBookingServiceName,
			paymenthandler.PaymentServiceName, paymenthandler.InternalPaymentServiceName)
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
			readyCheck("payment_database", pingReady(r.Context(), paymentDB.PingContext)),
			readyCheck("redis", func() error {
				ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
				defer cancel()
				return redisClient.Ping(ctx).Err()
			}),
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

	// Wait for interrupt signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down server...")

	// Graceful shutdown with timeout
	ctx, cancel = context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Printf("Server forced to shutdown: %v", err)
	}

	log.Println("Server stopped")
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
