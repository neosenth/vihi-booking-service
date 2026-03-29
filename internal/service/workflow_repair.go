package service

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"time"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/google/uuid"
)

type WorkflowRepairFilter struct {
	WorkflowInstanceID uuid.UUID
	GigID              uuid.UUID
	ConversationID     uuid.UUID
	From               time.Time
	To                 time.Time
}

type WorkflowOutboxStats struct {
	PendingCount    int64
	DeadLetterCount int64
	OldestPendingAt sql.NullTime
}

type WorkflowChatRepairResult struct {
	WorkflowCount int
	OutboxCount   int64
}

func (s *GigService) GetWorkflowOutboxStats(ctx context.Context) (*WorkflowOutboxStats, error) {
	if s == nil || s.outboxRepo == nil {
		return nil, fmt.Errorf("workflow outbox unavailable")
	}
	pending, dead, oldest, err := s.outboxRepo.Stats(ctx)
	if err != nil {
		return nil, err
	}
	return &WorkflowOutboxStats{
		PendingCount:    pending,
		DeadLetterCount: dead,
		OldestPendingAt: oldest,
	}, nil
}

func (s *GigService) ReplayWorkflowOutbox(ctx context.Context, filter WorkflowRepairFilter) (int64, error) {
	if s == nil || s.outboxRepo == nil {
		return 0, fmt.Errorf("workflow outbox unavailable")
	}
	return s.outboxRepo.ReplayByFilter(ctx, filter.WorkflowInstanceID, filter.GigID, filter.ConversationID, filter.From, filter.To)
}

func (s *GigService) RequeueWorkflowDeadLetters(ctx context.Context, filter WorkflowRepairFilter) (int64, error) {
	if s == nil || s.outboxRepo == nil {
		return 0, fmt.Errorf("workflow outbox unavailable")
	}
	return s.outboxRepo.RequeueDeadLetters(ctx, filter.WorkflowInstanceID, filter.GigID, filter.ConversationID, filter.From, filter.To)
}

func (s *GigService) RebuildWorkflowOutbox(ctx context.Context, filter WorkflowRepairFilter) (int, error) {
	if s == nil || s.workflowEventRepo == nil || s.outboxRepo == nil {
		return 0, fmt.Errorf("workflow outbox unavailable")
	}
	events, err := s.workflowEventRepo.ListByFilter(ctx, filter.WorkflowInstanceID, filter.GigID, filter.ConversationID, filter.From, filter.To)
	if err != nil {
		return 0, err
	}
	rebuilt := 0
	for _, event := range events {
		if event == nil {
			continue
		}
		tx, txErr := s.quoteRepo.BeginTx(ctx)
		if txErr != nil {
			return rebuilt, fmt.Errorf("begin rebuild tx for workflow event %s: %w", event.ID, txErr)
		}
		if rebuildErr := s.rebuildWorkflowOutboxFromEventTx(ctx, tx, event); rebuildErr != nil {
			_ = tx.Rollback()
			return rebuilt, fmt.Errorf("rebuild outbox for workflow event %s: %w", event.ID, rebuildErr)
		}
		if commitErr := tx.Commit(); commitErr != nil {
			_ = tx.Rollback()
			return rebuilt, fmt.Errorf("commit rebuild tx for workflow event %s: %w", event.ID, commitErr)
		}
		rebuilt++
	}
	return rebuilt, nil
}

func (s *GigService) RepairWorkflowChatViews(
	ctx context.Context,
	filter WorkflowRepairFilter,
) (*WorkflowChatRepairResult, error) {
	if s == nil || s.workflowEventRepo == nil || s.outboxRepo == nil {
		return nil, fmt.Errorf("workflow outbox unavailable")
	}
	events, err := s.workflowEventRepo.ListByFilter(
		ctx,
		filter.WorkflowInstanceID,
		filter.GigID,
		filter.ConversationID,
		filter.From,
		filter.To,
	)
	if err != nil {
		return nil, err
	}

	latestActive := make(map[uuid.UUID]*models.GigWorkflowEvent)
	for _, event := range events {
		if event == nil || !event.WorkflowInstanceID.Valid {
			continue
		}
		if models.IsWorkflowTerminal(event.WorkflowState) {
			continue
		}
		workflowID := event.WorkflowInstanceID.UUID
		current := latestActive[workflowID]
		if current == nil ||
			event.WorkflowVersion > current.WorkflowVersion ||
			(event.WorkflowVersion == current.WorkflowVersion &&
				event.CreatedAt.After(current.CreatedAt)) {
			latestActive[workflowID] = event
		}
	}

	if len(latestActive) == 0 {
		return &WorkflowChatRepairResult{}, nil
	}

	workflowEventIDs := make([]uuid.UUID, 0, len(latestActive))
	for workflowID, event := range latestActive {
		tx, txErr := s.quoteRepo.BeginTx(ctx)
		if txErr != nil {
			return nil, fmt.Errorf(
				"begin repair tx for workflow %s event %s: %w",
				workflowID,
				event.ID,
				txErr,
			)
		}
		if rebuildErr := s.rebuildWorkflowChatOutboxFromEventTx(ctx, tx, event); rebuildErr != nil {
			_ = tx.Rollback()
			return nil, fmt.Errorf(
				"rebuild chat outbox for workflow %s event %s: %w",
				workflowID,
				event.ID,
				rebuildErr,
			)
		}
		if commitErr := tx.Commit(); commitErr != nil {
			_ = tx.Rollback()
			return nil, fmt.Errorf(
				"commit repair tx for workflow %s event %s: %w",
				workflowID,
				event.ID,
				commitErr,
			)
		}
		workflowEventIDs = append(workflowEventIDs, event.ID)
	}

	replayed, err := s.outboxRepo.ReplayChatApplyEventsByWorkflowEventIDs(ctx, workflowEventIDs)
	if err != nil {
		return nil, err
	}

	result := &WorkflowChatRepairResult{
		WorkflowCount: len(workflowEventIDs),
		OutboxCount:   replayed,
	}
	log.Printf(
		"[workflow-repair] repaired workflow chat views workflows=%d replayed_outbox_rows=%d",
		result.WorkflowCount,
		result.OutboxCount,
	)
	return result, nil
}
