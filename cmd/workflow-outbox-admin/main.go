package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/config"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/service"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
)

func main() {
	if len(os.Args) < 2 {
		log.Fatalf("usage: workflow-outbox-admin <stats|replay|requeue-dead|rebuild|repair-chat> [flags]")
	}

	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	db, err := connectDB(cfg.Database)
	if err != nil {
		log.Fatalf("connect db: %v", err)
	}
	defer db.Close()

	svc := service.NewGigService(
		repository.NewGigRepository(db),
		repository.NewOrderRepository(db),
		repository.NewWorkflowRepository(db),
		repository.NewWorkflowEventRepository(db),
		repository.NewWorkflowOutboxRepository(db),
		repository.NewQuoteRepository(db),
		repository.NewQuotaRepository(db),
		repository.NewRatingRepository(db),
		repository.NewCancellationRepository(db),
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		cfg,
	)

	command := os.Args[1]
	switch command {
	case "stats":
		runStats(svc)
	case "replay":
		runReplay(svc, os.Args[2:])
	case "requeue-dead":
		runRequeueDead(svc, os.Args[2:])
	case "rebuild":
		runRebuild(svc, os.Args[2:])
	case "repair-chat":
		runRepairChat(svc, os.Args[2:])
	default:
		log.Fatalf("unknown command %q", command)
	}
}

func runStats(svc *service.GigService) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stats, err := svc.GetWorkflowOutboxStats(ctx)
	if err != nil {
		log.Fatalf("stats: %v", err)
	}
	oldest := ""
	if stats.OldestPendingAt.Valid {
		oldest = stats.OldestPendingAt.Time.UTC().Format(time.RFC3339)
	}
	log.Printf("pending=%d dead_letter=%d oldest_pending=%s", stats.PendingCount, stats.DeadLetterCount, oldest)
}

func runReplay(svc *service.GigService, args []string) {
	filter := mustParseFilter(args)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	count, err := svc.ReplayWorkflowOutbox(ctx, filter)
	if err != nil {
		log.Fatalf("replay: %v", err)
	}
	log.Printf("replayed=%d", count)
}

func runRequeueDead(svc *service.GigService, args []string) {
	filter := mustParseFilter(args)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	count, err := svc.RequeueWorkflowDeadLetters(ctx, filter)
	if err != nil {
		log.Fatalf("requeue dead letters: %v", err)
	}
	log.Printf("requeued_dead_letters=%d", count)
}

func runRebuild(svc *service.GigService, args []string) {
	filter := mustParseFilter(args)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	count, err := svc.RebuildWorkflowOutbox(ctx, filter)
	if err != nil {
		log.Fatalf("rebuild: %v", err)
	}
	log.Printf("rebuilt_events=%d", count)
}

func runRepairChat(svc *service.GigService, args []string) {
	filter := mustParseFilter(args)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	result, err := svc.RepairWorkflowChatViews(ctx, filter)
	if err != nil {
		log.Fatalf("repair chat: %v", err)
	}
	log.Printf(
		"repaired_workflows=%d replayed_chat_outbox_rows=%d",
		result.WorkflowCount,
		result.OutboxCount,
	)
}

func mustParseFilter(args []string) service.WorkflowRepairFilter {
	fs := flag.NewFlagSet("workflow-outbox-filter", flag.ExitOnError)
	workflowID := fs.String("workflow-id", "", "workflow instance UUID")
	gigID := fs.String("gig-id", "", "gig UUID")
	conversationID := fs.String("conversation-id", "", "conversation UUID")
	fromText := fs.String("from", "", "UTC RFC3339 lower bound")
	toText := fs.String("to", "", "UTC RFC3339 upper bound")
	if err := fs.Parse(args); err != nil {
		log.Fatalf("parse flags: %v", err)
	}

	return service.WorkflowRepairFilter{
		WorkflowInstanceID: parseOptionalUUID("workflow-id", *workflowID),
		GigID:              parseOptionalUUID("gig-id", *gigID),
		ConversationID:     parseOptionalUUID("conversation-id", *conversationID),
		From:               parseOptionalTime("from", *fromText),
		To:                 parseOptionalTime("to", *toText),
	}
}

func parseOptionalUUID(name, raw string) uuid.UUID {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return uuid.Nil
	}
	id, err := uuid.Parse(raw)
	if err != nil {
		log.Fatalf("invalid %s: %v", name, err)
	}
	return id
}

func parseOptionalTime(name, raw string) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}
	}
	parsed, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		log.Fatalf("invalid %s: %v", name, err)
	}
	return parsed.UTC()
}

func connectDB(cfg config.DatabaseConfig) (*sqlx.DB, error) {
	dsn := fmt.Sprintf(
		"host=%s port=%d user=%s password=%s dbname=%s sslmode=%s",
		cfg.Host,
		cfg.Port,
		cfg.User,
		cfg.Password,
		cfg.Database,
		cfg.SSLMode,
	)
	db, err := sqlx.Connect("postgres", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.ConnMaxLifetime)
	return db, nil
}
