package service

import (
	"context"
	"log"
	"time"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"git.xsenth.com/neosenth/vihi-gig-service/pkg/errutil"
)

// workflowExpiryBatchSize bounds how many stale workflows one sweep handles.
const workflowExpiryBatchSize = 50

// ExpireStaleAcceptedQuotes declines accepted quotes whose client never hired
// within the configured TTL. It reuses the standard decline path on behalf of
// the inactive client, so the pro gets the normal "not selected" outcome, the
// quote quota is refunded, and the chat/notification projections stay
// consistent. Returns how many workflows were expired.
func (s *GigService) ExpireStaleAcceptedQuotes(ctx context.Context) (int, error) {
	if s == nil || s.workflowRepo == nil {
		return 0, nil
	}
	ttl := s.cfg.Gig.AwaitingHireTTL
	if ttl <= 0 {
		return 0, nil
	}
	cutoff := time.Now().UTC().Add(-ttl)
	stale, err := s.workflowRepo.ListStaleAwaitingHire(ctx, cutoff, workflowExpiryBatchSize)
	if err != nil {
		return 0, err
	}
	expired := 0
	for _, workflow := range stale {
		if workflow == nil {
			continue
		}
		// Decline as the client: the shortlist expired through their
		// inactivity, which keeps actor semantics and consumer copy intact.
		if err := s.RejectQuote(ctx, workflow.ClientID, workflow.QuoteID); err != nil {
			log.Printf("[WorkflowExpiry] WARNING: failed to expire workflow %s (quote %s): %v",
				workflow.ID, workflow.QuoteID, err)
			continue
		}
		expired++
	}
	if expired > 0 {
		log.Printf("[WorkflowExpiry] expired %d stale awaiting-hire workflow(s) older than %s", expired, ttl)
	}
	return expired, nil
}

// SendStartReminders nudges pros who were hired but never requested a start
// within the configured delay, once per workflow, via the normal workflow
// projection path (chat milestone + localized push).
func (s *GigService) SendStartReminders(ctx context.Context) (int, error) {
	if s == nil || s.workflowRepo == nil {
		return 0, nil
	}
	delay := s.cfg.Gig.StartReminderAfter
	if delay <= 0 {
		return 0, nil
	}
	cutoff := time.Now().UTC().Add(-delay)
	stale, err := s.workflowRepo.ListStaleAwaitingProStart(ctx, cutoff, workflowExpiryBatchSize)
	if err != nil {
		return 0, err
	}
	sent := 0
	for _, workflow := range stale {
		if workflow == nil {
			continue
		}
		if err := s.sendStartReminder(ctx, workflow); err != nil {
			log.Printf("[WorkflowExpiry] WARNING: start reminder failed workflow=%s: %v", workflow.ID, err)
			continue
		}
		sent++
	}
	if sent > 0 {
		log.Printf("[WorkflowExpiry] sent %d start reminder(s) after %s", sent, delay)
	}
	return sent, nil
}

func (s *GigService) sendStartReminder(ctx context.Context, workflow *models.GigWorkflowInstance) error {
	gig, err := s.gigRepo.GetByID(ctx, workflow.GigID)
	if err != nil || gig == nil {
		return errutil.WrapError(errutil.ErrInternal, "load gig for start reminder")
	}
	quote, err := s.quoteRepo.GetByID(ctx, workflow.QuoteID)
	if err != nil || quote == nil {
		return errutil.WrapError(errutil.ErrInternal, "load quote for start reminder")
	}
	next := *workflow
	next.StartReminderSentAt = makeNullTime(time.Now().UTC())
	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "begin start reminder tx")
	}
	defer tx.Rollback()
	updated, err := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, workflow.Version, &next)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "mark start reminder")
	}
	if updated == nil {
		return errutil.ErrWorkflowVersionConflict
	}
	milestone := workflowMilestoneCard(updated, gig, quote, "Start pending", "Reminder: the gig is hired but has not started yet.")
	if milestone != nil {
		milestone.WorkflowEventType = workflowEventTypeStartReminder
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeStartReminder,
		ActorID:   workflow.ClientID,
		Workflow:  updated,
		Gig:       gig,
		Quote:     quote,
		Milestone: milestone,
	}); err != nil {
		return errutil.WrapError(errutil.ErrInternal, "enqueue start reminder projection")
	}
	return tx.Commit()
}

// StartWorkflowExpiryLoop runs the expiry sweep on the configured interval
// until ctx is cancelled. Call from main; no-op when the TTL is disabled.
func (s *GigService) StartWorkflowExpiryLoop(ctx context.Context) {
	if s == nil ||
		(s.cfg.Gig.AwaitingHireTTL <= 0 && s.cfg.Gig.StartReminderAfter <= 0) {
		log.Println("[WorkflowExpiry] disabled (GIG_AWAITING_HIRE_TTL and GIG_START_REMINDER_AFTER <= 0)")
		return
	}
	interval := s.cfg.Gig.WorkflowExpiryInterval
	if interval <= 0 {
		interval = time.Hour
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				sweepCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
				if _, err := s.ExpireStaleAcceptedQuotes(sweepCtx); err != nil {
					log.Printf("[WorkflowExpiry] sweep failed: %v", err)
				}
				if _, err := s.SendStartReminders(sweepCtx); err != nil {
					log.Printf("[WorkflowExpiry] reminder sweep failed: %v", err)
				}
				cancel()
			}
		}
	}()
	log.Printf("[WorkflowExpiry] started (ttl=%s interval=%s)", s.cfg.Gig.AwaitingHireTTL, interval)
}
