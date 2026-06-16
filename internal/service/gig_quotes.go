package service

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/client"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"git.xsenth.com/neosenth/vihi-gig-service/pkg/errutil"
	natspkg "git.xsenth.com/neosenth/vihi-gig-service/pkg/nats"
	"github.com/google/uuid"
)

// ==================== QUOTING ====================

// PlaceQuote places a quote on an open gig (with quota check)
func (s *GigService) PlaceQuote(ctx context.Context, userID uuid.UUID, quote *models.Quote) (*models.Quote, *models.QuoteQuota, error) {
	// 1. Validate the gig exists and is open
	gig, err := s.gigRepo.GetByID(ctx, quote.GigID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get gig for quote: %v", err))
	}
	if gig == nil {
		return nil, nil, errutil.ErrNotFound
	}
	if gig.Status != models.GigStatusOpen {
		return nil, nil, errutil.ErrGigClosed
	}
	if err := s.ensureLinkedContentAvailable(ctx, gig); err != nil {
		return nil, nil, err
	}
	if quote.Currency == "" {
		quote.Currency = gig.Currency
	}
	if err := s.validateQuoteForWrite(quote); err != nil {
		return nil, nil, err
	}

	// 2. Can't quote on own gig
	if gig.ClientID == userID {
		return nil, nil, errutil.ErrSelfQuote
	}

	if err := s.ensureQuoteEligibility(ctx, userID, "place_quote"); err != nil {
		return nil, nil, err
	}

	// 3. Check for duplicate quote
	exists, err := s.quoteRepo.ExistsByGigAndQuoter(ctx, quote.GigID, userID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("check existing quote: %v", err))
	}
	if exists {
		existingQuote, getErr := s.quoteRepo.GetByGigAndQuoter(ctx, quote.GigID, userID)
		if getErr != nil {
			return nil, nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get existing quote: %v", getErr))
		}
		identityKey, identityErr := s.resolveQuotaIdentity(ctx, userID)
		if identityErr != nil {
			return nil, nil, identityErr
		}
		quota, quotaErr := s.quotaRepo.GetOrCreate(ctx, identityKey, s.cfg.Gig.DefaultQuoteQuota)
		if quotaErr != nil {
			return nil, nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get quota: %v", quotaErr))
		}
		if existingQuote != nil {
			return existingQuote, quota, nil
		}
		return nil, nil, errutil.ErrAlreadyQuote
	}

	// 4. Resolve quota identity key (phone first, fallback email)
	identityKey, err := s.resolveQuotaIdentity(ctx, userID)
	if err != nil {
		return nil, nil, err
	}

	// 5. Check quota
	quota, err := s.quotaRepo.GetOrCreate(ctx, identityKey, s.cfg.Gig.DefaultQuoteQuota)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get quota: %v", err))
	}
	if quota.Remaining() <= 0 {
		return nil, nil, errutil.ErrQuotaExhausted
	}

	// 6. Atomic: increment quota + insert quote in transaction
	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "begin tx")
	}
	defer tx.Rollback()

	if err := s.quotaRepo.IncrementUsedTx(ctx, tx, identityKey); err != nil {
		return nil, nil, errutil.ErrQuotaExhausted
	}

	quote.QuoterID = userID
	quote.Status = models.QuoteStatusPending

	created, err := s.quoteRepo.CreateTx(ctx, tx, quote)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("create quote: %v", err))
	}

	// Increment total_quote_count on gig
	if _, err := tx.ExecContext(ctx, `UPDATE gigs SET total_quote_count = total_quote_count + 1 WHERE id = $1`, quote.GigID); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "increment quote count")
	}
	gig.TotalQuoteCount++
	if err := s.enqueueGigLifecycleOutboxTx(ctx, tx, gig, created, userID, natspkg.GigEventPayload{
		Event:    natspkg.EventQuotePlaced,
		ActorID:  userID.String(),
		ClientID: gig.ClientID.String(),
		QuoterID: userID.String(),
		GigTitle: gig.Title,
		Amount:   created.Amount,
	}); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue quote placed outbox")
	}

	if err := tx.Commit(); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "commit tx")
	}

	// Re-fetch updated quota for response
	updatedQuota, _ := s.quotaRepo.GetOrCreate(ctx, identityKey, s.cfg.Gig.DefaultQuoteQuota)
	if updatedQuota == nil {
		updatedQuota = quota
		updatedQuota.UsedCount++
	}

	log.Printf("[Quote] User %s placed quote %s on gig %s (amount=%d)", userID, created.ID, quote.GigID, quote.Amount)
	return created, updatedQuota, nil
}

// WithdrawQuote withdraws a pending quote (refunds quota)
func (s *GigService) WithdrawQuote(ctx context.Context, userID uuid.UUID, quoteID uuid.UUID) (*models.QuoteQuota, error) {
	quote, err := s.quoteRepo.GetByID(ctx, quoteID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get quote: %v", err))
	}
	if quote == nil {
		return nil, errutil.ErrNotFound
	}
	if quote.QuoterID != userID {
		return nil, errutil.ErrNotQuoter
	}
	if quote.Status != models.QuoteStatusPending && quote.Status != models.QuoteStatusAccepted {
		return nil, errutil.ErrQuoteNotPending
	}
	gig, err := s.gigRepo.GetByID(ctx, quote.GigID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get gig: %v", err))
	}
	if gig == nil {
		return nil, errutil.ErrNotFound
	}
	workflow, wfErr := s.workflowRepo.GetLatestActiveByQuoteID(ctx, quote.ID)
	if wfErr != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load workflow for withdrawn quote")
	}

	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin withdraw quote tx")
	}
	defer tx.Rollback()
	if err := s.quoteRepo.UpdateStatusTx(ctx, tx, quoteID, models.QuoteStatusWithdrawn); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("withdraw quote: %v", err))
	}
	if quote.Status == models.QuoteStatusAccepted {
		if err := s.gigRepo.DecrementAcceptedQuoteCountByTx(ctx, tx, quote.GigID, 1); err != nil {
			return nil, errutil.WrapError(errutil.ErrInternal, "decrement accepted quote count")
		}
	}
	if workflow != nil && !models.IsWorkflowTerminal(workflow.State) {
		next := *workflow
		next.State = models.WorkflowStateCancelledByPro
		next.CancellationReason = makeNullString("Quote withdrawn")
		updated, updateErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, workflow.Version, &next)
		if updateErr != nil {
			return nil, errutil.WrapError(errutil.ErrInternal, "update workflow for withdrawn quote")
		}
		if updated == nil {
			return nil, errutil.ErrWorkflowVersionConflict
		}
		if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
			EventType: workflowEventTypeQuoteWithdrawn,
			ActorID:   userID,
			Workflow:  updated,
			Gig:       gig,
			Quote:     quote,
			Milestone: workflowMilestoneCard(updated, gig, quote, "Quote withdrawn", "The pro withdrew this quote."),
			GigEvent: &natspkg.GigEventPayload{
				Event:    natspkg.EventQuoteWithdrawn,
				GigID:    quote.GigID.String(),
				QuoteID:  quote.ID.String(),
				ActorID:  userID.String(),
				QuoterID: userID.String(),
				ClientID: gig.ClientID.String(),
			},
		}); err != nil {
			return nil, errutil.WrapError(errutil.ErrInternal, "enqueue withdrawn workflow projection")
		}
	}
	if workflow == nil {
		if err := s.enqueueGigLifecycleOutboxTx(ctx, tx, gig, quote, userID, natspkg.GigEventPayload{
			Event:    natspkg.EventQuoteWithdrawn,
			ActorID:  userID.String(),
			QuoterID: userID.String(),
			ClientID: gig.ClientID.String(),
		}); err != nil {
			return nil, errutil.WrapError(errutil.ErrInternal, "enqueue withdrawn quote outbox")
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit withdraw quote tx")
	}
	quote.Status = models.QuoteStatusWithdrawn

	// Resolve identity key for quota refund
	identityKey, err := s.resolveQuotaIdentity(ctx, userID)
	if err != nil {
		log.Printf("[Quota] WARNING: failed to resolve identity for quota refund (quote %s): %v", quoteID, err)
	}

	if identityKey != "" {
		refundKey := fmt.Sprintf("quote_withdraw:%s", quote.ID)
		if err := s.refundQuotaWithRetry(ctx, refundKey, identityKey, quote.CreatedAt); err != nil {
			log.Printf("[Quota] WARNING: failed to refund quota for quote %s: %v", quoteID, err)
		}
		s.invalidateQuotaCache(ctx, identityKey)
	}

	var quota *models.QuoteQuota
	if identityKey != "" {
		quota, _ = s.quotaRepo.GetOrCreate(ctx, identityKey, s.cfg.Gig.DefaultQuoteQuota)
	}

	log.Printf("[Quote] User %s withdrew quote %s", userID, quoteID)
	return quota, nil
}

// GetGigQuotes lists quotes for a gig (client can see all; open quoting)
func (s *GigService) GetGigQuotes(ctx context.Context, gigID uuid.UUID, status string, page, pageSize int) ([]*models.Quote, int64, error) {
	quotes, total, err := s.quoteRepo.ListByGigID(ctx, gigID, status, page, pageSize)
	if err != nil {
		return nil, 0, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("list gig quotes: %v", err))
	}
	return quotes, total, nil
}

// GetMyQuotes lists quotes placed by the user
func (s *GigService) GetMyQuotes(ctx context.Context, userID uuid.UUID, status string, page, pageSize int) ([]*models.Quote, int64, error) {
	quotes, total, err := s.quoteRepo.ListByQuoterID(ctx, userID, status, page, pageSize)
	if err != nil {
		return nil, 0, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("list my quotes: %v", err))
	}
	return quotes, total, nil
}

// ==================== ACCEPT / REJECT ====================

// AcceptQuote accepts a quote (client only, gig must be OPEN).
// Creates or reuses the direct conversation, stores conversation_id on the quote,
// and seeds the workflow instance that drives cards, milestones, ribbon items, and notifications.
func (s *GigService) AcceptQuote(ctx context.Context, userID uuid.UUID, quoteID uuid.UUID) (*models.Quote, error) {
	quote, err := s.quoteRepo.GetByID(ctx, quoteID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get quote")
	}
	if quote == nil {
		return nil, errutil.ErrNotFound
	}
	gig, err := s.gigRepo.GetByID(ctx, quote.GigID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get gig")
	}
	if gig == nil {
		return nil, errutil.ErrNotFound
	}
	if gig.ClientID != userID {
		return nil, errutil.ErrNotGigPoster
	}
	if gig.Status != models.GigStatusOpen {
		return nil, errutil.ErrGigClosed
	}
	if err := s.ensureLinkedContentAvailable(ctx, gig); err != nil {
		return nil, err
	}
	// Idempotent: repeated accept on an already accepted quote should return success.
	if quote.Status == models.QuoteStatusAccepted {
		return quote, nil
	}
	if quote.Status != models.QuoteStatusPending {
		return nil, errutil.ErrQuoteNotPending
	}
	if err := s.ensureQuoteEligibility(ctx, quote.QuoterID, "accept_quote"); err != nil {
		return nil, err
	}

	// 1. Create (or get) chat conversation between client and quoter.
	conversationID, err := s.chatClient.GetOrCreateConversation(ctx, userID.String(), quote.QuoterID.String(), gig.ID.String())
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrUnavailable, fmt.Sprintf("create conversation for accepted quote: %v", err))
	}
	convUUID, err := uuid.Parse(strings.TrimSpace(conversationID))
	if err != nil || convUUID == uuid.Nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "accepted quote conversation id is invalid")
	}

	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin tx")
	}
	defer tx.Rollback()

	// 2. Update quote status to accepted and persist conversation_id atomically.
	if err := s.quoteRepo.SetConversationIDTx(ctx, tx, quoteID, convUUID); err != nil {
		if err == sql.ErrNoRows {
			return nil, errutil.ErrQuoteNotPending
		}
		return nil, errutil.WrapError(errutil.ErrInternal, "accept quote with conversation")
	}
	quote.ConversationID = uuid.NullUUID{UUID: convUUID, Valid: true}

	// 3. Increment accepted_quote_count in the same transaction.
	if err := s.gigRepo.IncrementAcceptedQuoteCountTx(ctx, tx, gig.ID); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "increment accepted quote count")
	}
	workflow, err := s.ensureAcceptedWorkflowTx(ctx, tx, gig, quote)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "create accepted workflow")
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeQuoteAccepted,
		ActorID:   userID,
		Workflow:  workflow,
		Gig:       gig,
		Quote:     quote,
		Milestone: workflowMilestoneCard(workflow, gig, quote, "Quote accepted", "This quote was accepted. Continue from this chat."),
		GigEvent: &natspkg.GigEventPayload{
			Event:          natspkg.EventQuoteAccepted,
			GigID:          gig.ID.String(),
			QuoteID:        quote.ID.String(),
			ConversationID: convUUID.String(),
			ActorID:        userID.String(),
			ClientID:       gig.ClientID.String(),
			QuoterID:       quote.QuoterID.String(),
			GigTitle:       gig.Title,
		},
	}); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "enqueue accepted workflow projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit accept quote tx")
	}

	quote.Status = models.QuoteStatusAccepted
	log.Printf("[Quote] Client %s accepted quote %s on gig %s (conversation=%s)", userID, quoteID, gig.ID, conversationID)
	return quote, nil
}

// RejectQuote rejects a quote (client only, refunds quota to quoter)
func (s *GigService) RejectQuote(ctx context.Context, userID uuid.UUID, quoteID uuid.UUID) error {
	quote, err := s.quoteRepo.GetByID(ctx, quoteID)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "get quote")
	}
	if quote == nil {
		return errutil.ErrNotFound
	}

	gig, err := s.gigRepo.GetByID(ctx, quote.GigID)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "get gig")
	}
	if gig == nil {
		return errutil.ErrNotFound
	}
	if gig.ClientID != userID {
		return errutil.ErrNotGigPoster
	}
	if quote.Status != models.QuoteStatusPending && quote.Status != models.QuoteStatusAccepted {
		return errutil.ErrQuoteNotPending
	}
	workflow, wfErr := s.workflowRepo.GetLatestActiveByQuoteID(ctx, quote.ID)
	if wfErr != nil {
		return errutil.WrapError(errutil.ErrInternal, "load workflow for rejected quote")
	}

	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "begin reject quote tx")
	}
	defer tx.Rollback()
	if err := s.quoteRepo.UpdateStatusTx(ctx, tx, quoteID, models.QuoteStatusRejected); err != nil {
		if err == sql.ErrNoRows {
			return errutil.ErrQuoteNotPending
		}
		return errutil.WrapError(errutil.ErrInternal, "reject quote")
	}
	if quote.Status == models.QuoteStatusAccepted {
		if err := s.gigRepo.DecrementAcceptedQuoteCountByTx(ctx, tx, gig.ID, 1); err != nil {
			return errutil.WrapError(errutil.ErrInternal, "decrement accepted quote count")
		}
	}
	if workflow != nil && !models.IsWorkflowTerminal(workflow.State) {
		next := *workflow
		next.State = models.WorkflowStateCancelledByClient
		next.CancellationReason = makeNullString("Quote rejected")
		updated, updateErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, workflow.Version, &next)
		if updateErr != nil {
			return errutil.WrapError(errutil.ErrInternal, "update workflow after quote rejection")
		}
		if updated == nil {
			return errutil.ErrWorkflowVersionConflict
		}
		if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
			EventType: workflowEventTypeQuoteRejected,
			ActorID:   userID,
			Workflow:  updated,
			Gig:       gig,
			Quote:     quote,
			Milestone: workflowMilestoneCard(updated, gig, quote, "Quote declined", "This quote was declined."),
			GigEvent: &natspkg.GigEventPayload{
				Event:         natspkg.EventQuoteRejected,
				GigID:         gig.ID.String(),
				QuoteID:       quote.ID.String(),
				ActorID:       userID.String(),
				ClientID:      gig.ClientID.String(),
				QuoterID:      quote.QuoterID.String(),
				GigTitle:      gig.Title,
				QuotaRefunded: true,
			},
		}); err != nil {
			return errutil.WrapError(errutil.ErrInternal, "enqueue rejected workflow projection")
		}
	}
	if workflow == nil {
		if err := s.enqueueGigLifecycleOutboxTx(ctx, tx, gig, quote, userID, natspkg.GigEventPayload{
			Event:         natspkg.EventQuoteRejected,
			ActorID:       userID.String(),
			ClientID:      gig.ClientID.String(),
			QuoterID:      quote.QuoterID.String(),
			GigTitle:      gig.Title,
			QuotaRefunded: true,
		}); err != nil {
			return errutil.WrapError(errutil.ErrInternal, "enqueue rejected quote outbox")
		}
	}
	if err := tx.Commit(); err != nil {
		return errutil.WrapError(errutil.ErrInternal, "commit reject quote tx")
	}
	quote.Status = models.QuoteStatusRejected

	// Refund quota to the quoter — resolve canonical quota identity.
	identityKey, err := s.resolveQuotaIdentity(ctx, quote.QuoterID)
	if err != nil {
		log.Printf("[Quota] WARNING: failed to resolve quoter identity for quota refund (quote %s): %v", quoteID, err)
	}
	if identityKey != "" {
		refundKey := fmt.Sprintf("quote_reject:%s", quote.ID)
		if err := s.refundQuotaWithRetry(ctx, refundKey, identityKey, quote.CreatedAt); err != nil {
			log.Printf("[Quota] WARNING: failed to refund quota for rejected quote %s: %v", quoteID, err)
		}
		s.invalidateQuotaCache(ctx, identityKey)
	}

	log.Printf("[Quote] Client %s rejected quote %s", userID, quoteID)
	return nil
}

// ==================== HIRING ====================

// HireQuoter hires a specific quoter (client only, auto-rejects all other quotes)
func (s *GigService) HireQuoter(ctx context.Context, userID uuid.UUID, quoteID uuid.UUID) (*models.Gig, *models.Quote, error) {
	quote, err := s.quoteRepo.GetByID(ctx, quoteID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "get quote")
	}
	if quote == nil {
		return nil, nil, errutil.ErrNotFound
	}
	gig, err := s.gigRepo.GetByID(ctx, quote.GigID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "get gig")
	}
	if gig == nil {
		return nil, nil, errutil.ErrNotFound
	}
	if gig.ClientID != userID {
		return nil, nil, errutil.ErrNotGigPoster
	}
	// Idempotent: if this exact quote is already hired for this gig, return current state.
	if gig.Status == models.GigStatusHired && gig.HiredQuoteID.Valid && gig.HiredQuoteID.UUID == quoteID {
		quote.Status = models.QuoteStatusHired
		return gig, quote, nil
	}
	if gig.Status != models.GigStatusOpen {
		return nil, nil, errutil.ErrGigClosed
	}
	if err := s.ensureLinkedContentAvailable(ctx, gig); err != nil {
		return nil, nil, err
	}
	if quote.Status != models.QuoteStatusAccepted {
		return nil, nil, errutil.ErrQuoteNotAccepted
	}
	if err := s.ensureQuoteEligibility(ctx, quote.QuoterID, "hire_quoter"); err != nil {
		return nil, nil, err
	}

	otherQuotesByID := map[uuid.UUID]*models.Quote{}
	if s.workflowRepo != nil {
		if workflows, listErr := s.workflowRepo.ListActiveByGigID(ctx, gig.ID); listErr == nil {
			otherQuoteIDs := make([]uuid.UUID, 0, len(workflows))
			for _, workflow := range workflows {
				if workflow == nil || workflow.ID == uuid.Nil || workflow.QuoteID == quote.ID {
					continue
				}
				otherQuoteIDs = append(otherQuoteIDs, workflow.QuoteID)
			}
			if len(otherQuoteIDs) > 0 {
				if loaded, batchErr := s.quoteRepo.BatchGetByIDs(ctx, otherQuoteIDs); batchErr == nil {
					otherQuotesByID = loaded
				}
			}
		}
	}

	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "begin tx")
	}
	defer tx.Rollback()

	// 1. Set quote as hired
	if err := s.quoteRepo.SetHiredTx(ctx, tx, quoteID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil, errutil.ErrQuoteNotAccepted
		}
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "set quote hired")
	}
	if !quote.ConversationID.Valid {
		return nil, nil, errutil.WrapError(errutil.ErrInvalidInput, "accepted quote is missing conversation_id")
	}

	// 2. Set gig as hired and snapshot the accepted price. Prefer a price already
	// agreed via a pre-hire price change over the original quote amount.
	hiredPrice := quote.Amount
	if gig.AcceptedPrice.Valid && gig.AcceptedPrice.Int64 > 0 {
		hiredPrice = gig.AcceptedPrice.Int64
	}
	if err := s.gigRepo.SetHiredTx(ctx, tx, gig.ID, quoteID, quote.QuoterID, hiredPrice); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil, errutil.ErrGigClosed
		}
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "set gig hired")
	}

	// 3. Auto-reject all other pending/accepted quotes.
	rejected, err := s.quoteRepo.RejectAllPendingAndAcceptedTx(ctx, tx, gig.ID, quoteID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "auto-reject quotes")
	}
	acceptedDemotions := acceptedDemotionsCount(rejected, true)
	if err := s.gigRepo.DecrementAcceptedQuoteCountByTx(ctx, tx, gig.ID, acceptedDemotions); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "decrement accepted quote count")
	}
	estimated := int64(0)
	if gig.EstimatedPrice.Valid {
		estimated = gig.EstimatedPrice.Int64
	}
	order, err := s.orderRepo.UpsertActiveByGigTx(ctx, tx, &models.GigOrder{
		GigID:          gig.ID,
		ClientID:       gig.ClientID,
		ProID:          quote.QuoterID,
		HiredQuoteID:   quote.ID,
		EstimatedPrice: estimated,
		AcceptedPrice:  hiredPrice,
		Currency:       quote.Currency,
		Status:         models.OrderStatusActive,
	})
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "upsert order")
	}

	workflow, wfErr := s.ensureAcceptedWorkflowTx(ctx, tx, gig, quote)
	if wfErr != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "load accepted workflow before hire")
	}
	next := *workflow
	// Pivot (celebrations escrow): HIRE always routes to awaiting_advance_payment
	// (clean cutover, no flag, no record-only fallback). The pro can only start
	// once the client pays the advance into escrow and the EscrowHeld event
	// advances the workflow to awaiting_pro_start.
	next.State = models.WorkflowStateAwaitingAdvancePayment
	updatedWorkflow, updateErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, workflow.Version, &next)
	if updateErr != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "transition hired workflow")
	}
	if updatedWorkflow == nil {
		return nil, nil, errutil.ErrWorkflowVersionConflict
	}
	superseded, err := s.workflowRepo.SupersedeOtherAcceptedByGigTx(ctx, tx, gig.ID, updatedWorkflow.ID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "supersede other accepted workflows")
	}
	rejectedIDs := make([]string, 0, len(rejected))
	for _, r := range rejected {
		rejectedIDs = append(rejectedIDs, r.QuoterID.String())
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeProHired,
		ActorID:   userID,
		Workflow:  updatedWorkflow,
		Gig:       gig,
		Quote:     quote,
		Milestone: workflowMilestoneCard(updatedWorkflow, gig, quote, "Hire confirmed", "The client hired this pro for the gig."),
		GigEvent: &natspkg.GigEventPayload{
			Event:             natspkg.EventHired,
			GigID:             gig.ID.String(),
			QuoteID:           quote.ID.String(),
			ConversationID:    quote.ConversationID.UUID.String(),
			ClientID:          gig.ClientID.String(),
			HiredUserID:       quote.QuoterID.String(),
			GigTitle:          gig.Title,
			RejectedQuoterIDs: rejectedIDs,
		},
	}); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue hired workflow projection")
	}
	for _, other := range superseded {
		if other == nil {
			continue
		}
		otherQuote := otherQuotesByID[other.QuoteID]
		if otherQuote == nil {
			continue
		}
		if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
			EventType: workflowEventTypeWorkflowSuperseded,
			ActorID:   userID,
			Workflow:  other,
			Gig:       gig,
			Quote:     otherQuote,
			Milestone: workflowMilestoneCard(other, gig, otherQuote, "Position filled", "Another pro was hired for this gig."),
		}); err != nil {
			return nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue superseded workflow projection")
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "commit hire quoter tx")
	}

	log.Printf("[Gig] Auto-rejected %d quotes for gig %s", len(rejected), gig.ID)
	// Refund rejected quoter quotas using one batched user lookup.
	go s.refundRejectedQuoterQuotas(context.Background(), rejected)

	quote.Status = models.QuoteStatusHired
	gig.Status = models.GigStatusHired
	gig.HiredQuoteID = uuid.NullUUID{UUID: quoteID, Valid: true}
	gig.HiredUserID = uuid.NullUUID{UUID: quote.QuoterID, Valid: true}
	gig.AcceptedPrice = sql.NullInt64{Int64: hiredPrice, Valid: true}
	_ = order

	log.Printf("[Gig] Client %s hired quoter %s (quote %s) for gig %s", userID, quote.QuoterID, quoteID, gig.ID)
	return gig, quote, nil
}

// refundRejectedQuoterQuotas refunds quota for rejected quotes using a single batch user lookup.
func (s *GigService) refundRejectedQuoterQuotas(ctx context.Context, rejected []models.RejectedQuoteInfo) {
	if len(rejected) == 0 {
		return
	}
	userIDs := make([]uuid.UUID, 0, len(rejected))
	for _, r := range rejected {
		userIDs = append(userIDs, r.QuoterID)
	}
	users, err := s.userClient.BatchGetUsers(ctx, userIDs)
	if err != nil {
		log.Printf("[Quota] WARNING: batch user lookup for rejected quotes failed: %v", err)
		// Fallback to per-quote flow to avoid dropping refunds.
		for _, r := range rejected {
			s.refundQuoterQuota(ctx, r)
		}
		return
	}
	for _, r := range rejected {
		u := users[r.QuoterID]
		identityKey, identityErr := client.QuotaIdentityFromUser(u)
		if identityErr != nil {
			log.Printf("[Quota] WARNING: missing quota identity for quoter %s while refunding quote %s", r.QuoterID, r.ID)
			continue
		}
		refundKey := fmt.Sprintf("auto_reject:%s", r.ID)
		if err := s.refundQuotaWithRetry(ctx, refundKey, identityKey, r.CreatedAt); err != nil {
			log.Printf("[Quota] WARNING: failed to refund quota for quote %s: %v", r.ID, err)
			continue
		}
		s.invalidateQuotaCache(ctx, identityKey)
	}
}

// refundQuoterQuota looks up a rejected quoter's quota identity and refunds their quota.
// Runs in background goroutine — failures are logged but non-fatal.
func (s *GigService) refundQuoterQuota(ctx context.Context, info models.RejectedQuoteInfo) {
	identityKey, err := s.resolveQuotaIdentity(ctx, info.QuoterID)
	if err != nil {
		log.Printf("[Quota] WARNING: failed to resolve identity for quote %s (quoter %s): %v", info.ID, info.QuoterID, err)
		return
	}
	refundKey := fmt.Sprintf("auto_reject:%s", info.ID)
	if err := s.refundQuotaWithRetry(ctx, refundKey, identityKey, info.CreatedAt); err != nil {
		log.Printf("[Quota] WARNING: failed to refund quota for quote %s: %v", info.ID, err)
		return
	}
	s.invalidateQuotaCache(ctx, identityKey)
	log.Printf("[Quota] Refunded quota for quote %s (quoter %s, identity %s)", info.ID, info.QuoterID, identityKey)
}

// CompleteGig marks a gig as completed (client or hired pro)
func (s *GigService) CompleteGig(ctx context.Context, userID uuid.UUID, gigID uuid.UUID) (*models.Gig, error) {
	gig, err := s.gigRepo.GetByID(ctx, gigID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get gig")
	}
	if gig == nil {
		return nil, errutil.ErrNotFound
	}
	if gig.Status != models.GigStatusHired {
		return nil, errutil.ErrGigNotHired
	}
	if err := s.ensureLinkedContentAvailable(ctx, gig); err != nil {
		return nil, err
	}
	// Only client or hired pro can complete
	if gig.ClientID != userID && (!gig.HiredUserID.Valid || gig.HiredUserID.UUID != userID) {
		return nil, errutil.ErrNotParticipant
	}
	order, conversationID, _, err := s.loadOrderAndConversation(ctx, gig)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load order")
	}
	return s.completeGigAndEmit(ctx, userID, gig, order, conversationID)
}

// CancelHiring cancels a hire (client only, with optional reopen)
func (s *GigService) CancelHiring(ctx context.Context, userID uuid.UUID, gigID uuid.UUID, reason string, reopenGig bool) (*models.Gig, bool, error) {
	workflow, err := s.workflowRepo.GetActiveHiredByGigID(ctx, gigID)
	if err != nil {
		return nil, false, errutil.WrapError(errutil.ErrInternal, "load active workflow")
	}
	if workflow == nil {
		return nil, false, errutil.ErrNotFound
	}
	return s.cancelHiringForWorkflowAction(ctx, userID, workflow.ID, gigID, workflow.Version, reason, reopenGig)
}

// ProCancelAfterHire lets the hired pro back out after being hired. Gig reopens (OPEN), pro gets +1
// cancellation record, and their quote quota is refunded (quote set to WITHDRAWN).
func (s *GigService) ProCancelAfterHire(ctx context.Context, userID uuid.UUID, gigID uuid.UUID, reason string) (*models.Gig, error) {
	workflow, err := s.workflowRepo.GetActiveHiredByGigID(ctx, gigID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load active workflow")
	}
	if workflow == nil {
		return nil, errutil.ErrNotFound
	}
	return s.proCancelAfterHireForWorkflowAction(ctx, userID, workflow.ID, gigID, workflow.Version, reason)
}

func (s *GigService) cancelHiringForWorkflowAction(ctx context.Context, userID, workflowID, gigID uuid.UUID, expectedVersion int64, reason string, reopenGig bool) (*models.Gig, bool, error) {
	workflow, gig, quote, _, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, gigID, uuid.Nil, expectedVersion)
	if err != nil {
		return nil, false, err
	}
	if gig.Status != models.GigStatusHired {
		return nil, false, errutil.ErrGigNotHired
	}
	if workflow.ClientID != userID || gig.ClientID != userID {
		return nil, false, errutil.ErrNotGigPoster
	}
	cleanCancelAllowed := workflow.State == models.WorkflowStateAwaitingAdvancePayment ||
		workflow.State == models.WorkflowStateAwaitingProStart ||
		workflow.State == models.WorkflowStateAwaitingStartApproval ||
		workflow.State == models.WorkflowStateDisputeRaised
	if !cleanCancelAllowed && workflow.State == models.WorkflowStateInProgress {
		// One-sided start safeguard: the client keeps a no-penalty
		// cancel-and-reopen window for a grace period after the work started,
		// so the pro cannot remove it by starting the instant they are hired.
		grace := s.cfg.Gig.StartCleanCancelGrace
		if grace > 0 && workflow.StartedAt.Valid &&
			time.Since(workflow.StartedAt.Time) < grace {
			cleanCancelAllowed = true
		}
	}
	if !cleanCancelAllowed {
		return nil, false, errutil.ErrInvalidWorkflowTransition
	}

	newStatus := models.GigStatusCancelled
	if reopenGig {
		newStatus = models.GigStatusOpen
	}

	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, false, errutil.WrapError(errutil.ErrInternal, "begin cancel hiring tx")
	}
	defer tx.Rollback()
	if quote != nil {
		if err := s.quoteRepo.UpdateStatusTx(ctx, tx, quote.ID, models.QuoteStatusRejected); err != nil {
			return nil, false, errutil.WrapError(errutil.ErrInternal, "reset hired quote status")
		}
	}
	if err := s.gigRepo.ClearHiredWithStatusTx(ctx, tx, gigID, newStatus); err != nil {
		return nil, false, errutil.WrapError(errutil.ErrInternal, "clear gig hired")
	}
	if s.orderRepo != nil {
		if err := s.orderRepo.CloseByGigIDTx(ctx, tx, gigID, models.OrderStatusCancelledByClient); err != nil {
			return nil, false, errutil.WrapError(errutil.ErrInternal, "close order for client cancel")
		}
	}
	record := &models.CancellationRecord{
		GigID:  gigID,
		UserID: userID,
		Role:   models.RaterRoleClient,
	}
	if reason != "" {
		record.Reason = sql.NullString{String: reason, Valid: true}
	}
	if _, err := s.cancellationRepo.CreateTx(ctx, tx, record); err != nil {
		return nil, false, errutil.WrapError(errutil.ErrInternal, "create client cancellation record")
	}

	proID := ""
	if workflow.ProID != uuid.Nil {
		proID = workflow.ProID.String()
	}

	gig.Status = newStatus
	gig.HiredQuoteID = uuid.NullUUID{}
	gig.HiredUserID = uuid.NullUUID{}
	gig.AcceptedPrice = sql.NullInt64{}
	nextWorkflow := *workflow
	nextWorkflow.State = models.WorkflowStateCancelledByClient
	nextWorkflow.CancelledAt = makeNullTime(time.Now().UTC())
	nextWorkflow.CancellationReason = makeNullString(reason)
	updatedWorkflow, updateErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &nextWorkflow)
	if updateErr != nil {
		return nil, false, errutil.WrapError(errutil.ErrInternal, "update workflow cancellation state")
	}
	if updatedWorkflow == nil {
		return nil, false, errutil.ErrWorkflowVersionConflict
	}
	// Pivot (celebrations escrow): if the advance is in escrow when the client
	// cancels, enqueue a refund via the payment saga in the SAME tx as the
	// cancelled-state write. RefundCompleted will finalize escrow_status; the
	// workflow is already terminal-cancelled.
	if workflowHasHeldEscrow(updatedWorkflow) {
		bookingID := ""
		if order, orderErr := s.orderRepo.GetByGigID(ctx, gigID); orderErr == nil && order != nil {
			bookingID = order.ID.String()
		}
		if err := s.enqueuePaymentOutboxTx(ctx, tx, updatedWorkflow, userID, models.WorkflowOutboxOperationPaymentRefund, paymentOutboxPayload{
			BookingID: bookingID,
			Reason:    firstNonEmpty(reason, "Cancelled by client"),
		}); err != nil {
			return nil, false, errutil.WrapError(errutil.ErrInternal, "enqueue cancel refund")
		}
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeCancelledByClient,
		ActorID:   userID,
		Workflow:  updatedWorkflow,
		Gig:       gig,
		Quote:     quote,
		Milestone: workflowMilestoneCard(updatedWorkflow, gig, quote, "Gig cancelled", "The client cancelled this gig."),
		GigEvent: &natspkg.GigEventPayload{
			Event:          natspkg.EventCancelled,
			GigID:          gig.ID.String(),
			QuoteID:        workflow.QuoteID.String(),
			ConversationID: workflow.ConversationID.String(),
			ClientID:       gig.ClientID.String(),
			ProID:          proID,
			GigTitle:       gig.Title,
			CancelledBy:    "client",
		},
	}); err != nil {
		return nil, false, errutil.WrapError(errutil.ErrInternal, "enqueue client cancellation projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, false, errutil.WrapError(errutil.ErrInternal, "commit cancel hiring tx")
	}
	log.Printf("[Gig] Client %s cancelled hiring on gig %s (reopen=%v workflow=%s)", userID, gigID, reopenGig, workflowID)
	return gig, reopenGig, nil
}

func (s *GigService) proCancelAfterHireForWorkflowAction(ctx context.Context, userID, workflowID, gigID uuid.UUID, expectedVersion int64, reason string) (*models.Gig, error) {
	workflow, gig, quote, _, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, gigID, uuid.Nil, expectedVersion)
	if err != nil {
		return nil, err
	}
	if gig.Status != models.GigStatusHired {
		return nil, errutil.ErrGigNotHired
	}
	if workflow.ProID != userID || !gig.HiredUserID.Valid || gig.HiredUserID.UUID != userID {
		return nil, errutil.ErrNotHiredWorker
	}
	if workflow.State != models.WorkflowStateAwaitingAdvancePayment &&
		workflow.State != models.WorkflowStateAwaitingProStart &&
		workflow.State != models.WorkflowStateAwaitingStartApproval {
		return nil, errutil.ErrInvalidWorkflowTransition
	}

	record := &models.CancellationRecord{
		GigID:  gigID,
		UserID: userID,
		Role:   models.RaterRolePro,
	}
	if reason != "" {
		record.Reason = sql.NullString{String: reason, Valid: true}
	}
	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin pro cancel tx")
	}
	defer tx.Rollback()
	if _, err := s.cancellationRepo.CreateTx(ctx, tx, record); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "create pro cancellation record")
	}
	if err := s.quoteRepo.UpdateStatusTx(ctx, tx, quote.ID, models.QuoteStatusWithdrawn); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "update quote status")
	}

	if err := s.gigRepo.ClearHiredTx(ctx, tx, gigID); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "clear gig hired")
	}
	if s.orderRepo != nil {
		if err := s.orderRepo.CloseByGigIDTx(ctx, tx, gigID, models.OrderStatusCancelledByPro); err != nil {
			return nil, errutil.WrapError(errutil.ErrInternal, "close order for pro cancel")
		}
	}

	gig.Status = models.GigStatusOpen
	gig.HiredQuoteID = uuid.NullUUID{}
	gig.HiredUserID = uuid.NullUUID{}
	gig.AcceptedPrice = sql.NullInt64{}
	nextWorkflow := *workflow
	nextWorkflow.State = models.WorkflowStateCancelledByPro
	nextWorkflow.CancelledAt = makeNullTime(time.Now().UTC())
	nextWorkflow.CancellationReason = makeNullString(reason)
	updatedWorkflow, updateErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &nextWorkflow)
	if updateErr != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "update workflow pro cancellation state")
	}
	if updatedWorkflow == nil {
		return nil, errutil.ErrWorkflowVersionConflict
	}
	// Pivot (celebrations escrow): the pro backing out after the advance is held
	// must refund the client's escrowed advance.
	if workflowHasHeldEscrow(updatedWorkflow) {
		bookingID := ""
		if order, orderErr := s.orderRepo.GetByGigID(ctx, gigID); orderErr == nil && order != nil {
			bookingID = order.ID.String()
		}
		if err := s.enqueuePaymentOutboxTx(ctx, tx, updatedWorkflow, userID, models.WorkflowOutboxOperationPaymentRefund, paymentOutboxPayload{
			BookingID: bookingID,
			Reason:    firstNonEmpty(reason, "Cancelled by pro"),
		}); err != nil {
			return nil, errutil.WrapError(errutil.ErrInternal, "enqueue pro-cancel refund")
		}
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeCancelledByPro,
		ActorID:   userID,
		Workflow:  updatedWorkflow,
		Gig:       gig,
		Quote:     quote,
		Milestone: workflowMilestoneCard(updatedWorkflow, gig, quote, "Gig cancelled", "The pro backed out before the gig started."),
		GigEvent: &natspkg.GigEventPayload{
			Event:          natspkg.EventCancelled,
			GigID:          gigID.String(),
			QuoteID:        quote.ID.String(),
			ConversationID: workflow.ConversationID.String(),
			ClientID:       gig.ClientID.String(),
			ProID:          userID.String(),
			GigTitle:       gig.Title,
			CancelledBy:    "pro",
		},
	}); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "enqueue pro cancellation projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit pro cancel tx")
	}
	identityKey, err := s.resolveQuotaIdentity(ctx, userID)
	if err != nil {
		log.Printf("[Quota] WARNING: failed to resolve pro identity for quota refund (gig %s): %v", gigID, err)
	} else if identityKey != "" {
		refundKey := fmt.Sprintf("pro_cancel:%s", quote.ID)
		if err := s.refundQuotaWithRetry(ctx, refundKey, identityKey, quote.CreatedAt); err != nil {
			log.Printf("[Quota] WARNING: failed to refund quota for pro cancel (gig %s): %v", gigID, err)
		}
		s.invalidateQuotaCache(ctx, identityKey)
	}
	log.Printf("[Gig] Pro %s cancelled after hire on gig %s; workflow=%s gig reopened", userID, gigID, workflowID)
	return gig, nil
}
