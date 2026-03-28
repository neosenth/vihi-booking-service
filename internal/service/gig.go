package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"math"
	neturl "net/url"
	"path"
	"strings"
	"time"

	contentv1 "git.xsenth.com/neosenth/vihi-gen-go/content/v1"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/client"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/config"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-gig-service/pkg/errutil"
	natspkg "git.xsenth.com/neosenth/vihi-gig-service/pkg/nats"
	s3storage "git.xsenth.com/neosenth/vihi-gig-service/pkg/s3"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	maxGigTitleLength          = 255
	maxGigDescriptionLength    = 5000
	maxEstimatedDurationLength = 100
	maxGigTags                 = 20
	maxTagLength               = 50
	maxQuotePitchLength          = 1000
	maxServiceRadiusKm         = 500.0
	defaultReviewPageSize      = 20
	maxReviewMediaFileSize     = 100 * 1024 * 1024 // 100 MB
)

// GigService coordinates business logic for all gig operations
type GigService struct {
	gigRepo           *repository.GigRepository
	orderRepo         *repository.OrderRepository
	workflowRepo      *repository.WorkflowRepository
	workflowEventRepo *repository.WorkflowEventRepository
	outboxRepo        *repository.WorkflowOutboxRepository
	quoteRepo           *repository.QuoteRepository
	quotaRepo         *repository.QuotaRepository
	ratingRepo        *repository.RatingRepository
	cancellationRepo  *repository.CancellationRepository
	userClient        *client.UserClient
	chatClient        *client.ChatClient
	contentClient     *client.ContentClient
	s3Client          *s3storage.Client
	redisClient       *redis.Client
	gigProducer       *natspkg.Producer
	cfg               *config.Config
}

// NewGigService creates a new gig service
func NewGigService(
	gigRepo *repository.GigRepository,
	orderRepo *repository.OrderRepository,
	workflowRepo *repository.WorkflowRepository,
	workflowEventRepo *repository.WorkflowEventRepository,
	outboxRepo *repository.WorkflowOutboxRepository,
	quoteRepo *repository.QuoteRepository,
	quotaRepo *repository.QuotaRepository,
	ratingRepo *repository.RatingRepository,
	cancellationRepo *repository.CancellationRepository,
	userClient *client.UserClient,
	chatClient *client.ChatClient,
	contentClient *client.ContentClient,
	s3Client *s3storage.Client,
	redisClient *redis.Client,
	gigProducer *natspkg.Producer,
	cfg *config.Config,
) *GigService {
	return &GigService{
		gigRepo:           gigRepo,
		orderRepo:         orderRepo,
		workflowRepo:      workflowRepo,
		workflowEventRepo: workflowEventRepo,
		outboxRepo:        outboxRepo,
		quoteRepo:           quoteRepo,
		quotaRepo:         quotaRepo,
		ratingRepo:        ratingRepo,
		cancellationRepo:  cancellationRepo,
		userClient:        userClient,
		chatClient:        chatClient,
		contentClient:     contentClient,
		s3Client:          s3Client,
		redisClient:       redisClient,
		gigProducer:       gigProducer,
		cfg:               cfg,
	}
}

// gigContentThumbnailURL resolves the linked content thumbnail for NATS payloads.
func (s *GigService) gigContentThumbnailURL(ctx context.Context, contentID uuid.UUID) string {
	if s.contentClient == nil || contentID == uuid.Nil {
		return ""
	}
	items, err := s.contentClient.BatchGetContentsByIDs(ctx, []string{contentID.String()})
	if err != nil {
		log.Printf("[gig-content] thumbnail lookup content=%s: %v", contentID, err)
		return ""
	}
	item := items[contentID.String()]
	if item == nil || item.GetHeroMedia() == nil {
		return ""
	}
	return strings.TrimSpace(item.GetHeroMedia().GetThumbnailUrl())
}

// ==================== GIG CRUD ====================

// CreateGig creates a new gig posting.
func (s *GigService) CreateGig(ctx context.Context, userID uuid.UUID, gig *models.Gig, reservationID string) (*models.Gig, error) {
	gig.PosterID = userID
	gig.Status = models.GigStatusOpen

	if gig.Currency == "" {
		gig.Currency = s.cfg.Gig.DefaultCurrency
	}
	if gig.GigType == "" {
		gig.GigType = models.GigTypeOnSite
	}
	if gig.Urgency == "" {
		gig.Urgency = models.GigUrgencyNormal
	}
	if !gig.LocationLat.Valid || !gig.LocationLng.Valid {
		return nil, errutil.ErrInvalidInput
	}
	if err := s.validateGigForWrite(gig); err != nil {
		return nil, err
	}

	existingByContent, err := s.gigRepo.GetByContentID(ctx, gig.ContentID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("check existing gig by content: %v", err))
	}
	if existingByContent != nil {
		return nil, errutil.ErrAlreadyExists
	}

	todayUTC := time.Now().UTC().Truncate(24 * time.Hour)
	postedToday, err := s.gigRepo.CountPostedByPosterSince(ctx, userID, todayUTC)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("count gigs posted today: %v", err))
	}
	if s.cfg.Gig.MaxGigsPerDay > 0 && postedToday >= int64(s.cfg.Gig.MaxGigsPerDay) {
		return nil, errutil.ErrGigPostLimit
	}

	if reservationID != "" {
		if err := s.consumeGigPostReservation(ctx, userID, reservationID); err != nil {
			return nil, err
		}
	}
	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		if reservationID != "" {
			s.restoreGigPostReservation(context.Background(), userID, reservationID)
		}
		return nil, errutil.WrapError(errutil.ErrInternal, "begin create gig tx")
	}
	defer tx.Rollback()

	created, err := s.gigRepo.CreateTx(ctx, tx, gig)
	if err != nil {
		if reservationID != "" {
			s.restoreGigPostReservation(context.Background(), userID, reservationID)
		}
		log.Printf(
			"[GigCreate] db create failed user=%s content=%s reservation_present=%t err=%v",
			userID,
			gig.ContentID,
			reservationID != "",
			err,
		)
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("create gig: %v", err))
	}
	if err := s.enqueueGigLifecycleOutboxTx(ctx, tx, created, nil, userID, natspkg.GigEventPayload{
		Event:    natspkg.EventCreated,
		PosterID: created.PosterID.String(),
		GigTitle: created.Title,
	}); err != nil {
		if reservationID != "" {
			s.restoreGigPostReservation(context.Background(), userID, reservationID)
		}
		return nil, errutil.WrapError(errutil.ErrInternal, "enqueue create gig outbox")
	}
	if err := tx.Commit(); err != nil {
		if reservationID != "" {
			s.restoreGigPostReservation(context.Background(), userID, reservationID)
		}
		return nil, errutil.WrapError(errutil.ErrInternal, "commit create gig tx")
	}

	log.Printf("[Gig] Created gig %s for content %s by user %s", created.ID, created.ContentID, userID)
	return created, nil
}

// GetGig retrieves a gig by ID
func (s *GigService) GetGig(ctx context.Context, gigID uuid.UUID) (*models.Gig, error) {
	gig, err := s.gigRepo.GetByID(ctx, gigID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get gig: %v", err))
	}
	if gig == nil {
		return nil, errutil.ErrNotFound
	}
	return gig, nil
}

// UpdateGig updates a gig (only the poster can, only while OPEN)
func (s *GigService) UpdateGig(ctx context.Context, userID uuid.UUID, gig *models.Gig) (*models.Gig, error) {
	existing, err := s.gigRepo.GetByID(ctx, gig.ID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get gig for update: %v", err))
	}
	if existing == nil {
		return nil, errutil.ErrNotFound
	}
	if existing.PosterID != userID {
		return nil, errutil.ErrNotGigPoster
	}
	if existing.Status != models.GigStatusOpen {
		return nil, errutil.ErrGigClosed
	}
	if err := s.validateGigForWrite(gig); err != nil {
		return nil, err
	}

	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin update gig tx")
	}
	defer tx.Rollback()

	updated, err := s.gigRepo.UpdateTx(ctx, tx, gig)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("update gig: %v", err))
	}
	if updated == nil {
		return nil, errutil.ErrGigClosed
	}
	if err := s.enqueueGigLifecycleOutboxTx(ctx, tx, updated, nil, userID, natspkg.GigEventPayload{
		Event:    natspkg.EventUpdated,
		PosterID: updated.PosterID.String(),
		GigTitle: updated.Title,
	}); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "enqueue update gig outbox")
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit update gig tx")
	}
	return updated, nil
}

// CancelGig cancels a gig (only the poster can)
func (s *GigService) CancelGig(ctx context.Context, userID uuid.UUID, gigID uuid.UUID) error {
	gig, err := s.gigRepo.GetByID(ctx, gigID)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get gig for cancel: %v", err))
	}
	if gig == nil {
		return errutil.ErrNotFound
	}
	if gig.PosterID != userID {
		return errutil.ErrNotGigPoster
	}
	if gig.Status != models.GigStatusOpen {
		return errutil.ErrGigClosed
	}

	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "begin cancel gig tx")
	}
	defer tx.Rollback()
	if err := s.gigRepo.UpdateStatusTx(ctx, tx, gigID, models.GigStatusCancelled); err != nil {
		return errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("cancel gig: %v", err))
	}
	// Safety net: if an order exists in an inconsistent state, close it.
	if s.orderRepo != nil {
		if err := s.orderRepo.CloseByGigIDTx(ctx, tx, gigID, models.OrderStatusCancelledByPoster); err != nil {
			return errutil.WrapError(errutil.ErrInternal, "close order on cancel gig")
		}
	}
	gig.Status = models.GigStatusCancelled
	if err := s.enqueueGigLifecycleOutboxTx(ctx, tx, gig, nil, userID, natspkg.GigEventPayload{
		Event:       natspkg.EventCancelled,
		PosterID:    gig.PosterID.String(),
		GigTitle:    gig.Title,
		CancelledBy: "poster",
	}); err != nil {
		return errutil.WrapError(errutil.ErrInternal, "enqueue cancel gig outbox")
	}
	if err := tx.Commit(); err != nil {
		return errutil.WrapError(errutil.ErrInternal, "commit cancel gig tx")
	}
	log.Printf("[Gig] Cancelled gig %s by user %s", gigID, userID)
	return nil
}

// ListMyPostedGigs lists gigs posted by the user
func (s *GigService) ListMyPostedGigs(ctx context.Context, userID uuid.UUID, status string, page, pageSize int) ([]*models.Gig, int64, error) {
	gigs, total, err := s.gigRepo.ListByPosterID(ctx, userID, status, page, pageSize)
	if err != nil {
		return nil, 0, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("list posted gigs: %v", err))
	}
	return gigs, total, nil
}

// ExpireDueGigs marks open gigs with deadline < now as expired. Called periodically by the expiry cron.
// Returns the number of gigs expired. Quote quota is not refunded on expiry.
func (s *GigService) ExpireDueGigs(ctx context.Context) (int64, error) {
	n, err := s.gigRepo.ExpireGigsWithDeadlineBefore(ctx, time.Now())
	if err != nil {
		return 0, err
	}
	if n > 0 {
		log.Printf("[Gig] Expired %d gig(s) (deadline passed)", n)
	}
	return n, nil
}

// ==================== QUOTING ====================

// PlaceQuote places a quote on an open gig (with quota check)
func (s *GigService) PlaceQuote(ctx context.Context, userID uuid.UUID, quote *models.Quote) (*models.Quote, *models.QuoteQuota, error) {
	if err := s.validateQuoteForWrite(quote); err != nil {
		return nil, nil, err
	}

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

	// 2. Can't quote on own gig
	if gig.PosterID == userID {
		return nil, nil, errutil.ErrSelfQuote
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
	if quote.Currency == "" {
		quote.Currency = s.cfg.Gig.DefaultCurrency
	}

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
		PosterID: gig.PosterID.String(),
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
		next.State = models.WorkflowStateCancelledByWorker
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
			Quote:       quote,
			Milestone: workflowMilestoneCard(updated, gig, quote, "Quote withdrawn", "The quoter withdrew from this accepted quote path."),
			GigEvent: &natspkg.GigEventPayload{
				Event:    natspkg.EventQuoteWithdrawn,
				GigID:    quote.GigID.String(),
				QuoteID:    quote.ID.String(),
				ActorID:  userID.String(),
				QuoterID: userID.String(),
				PosterID: gig.PosterID.String(),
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
			PosterID: gig.PosterID.String(),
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

// GetGigQuotes lists quotes for a gig (poster can see all; open quoting)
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

// AcceptQuote accepts a quote (poster only, gig must be OPEN).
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
	if gig.PosterID != userID {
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

	// 1. Create (or get) chat conversation between poster and quoter.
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
		Quote:       quote,
		Milestone: workflowMilestoneCard(workflow, gig, quote, "Quote accepted", "This quote was accepted and now has its own workflow in chat."),
		GigEvent: &natspkg.GigEventPayload{
			Event:          natspkg.EventQuoteAccepted,
			GigID:          gig.ID.String(),
			QuoteID:          quote.ID.String(),
			ConversationID: convUUID.String(),
			ActorID:        userID.String(),
			PosterID:       gig.PosterID.String(),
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
	log.Printf("[Quote] Poster %s accepted quote %s on gig %s (conversation=%s)", userID, quoteID, gig.ID, conversationID)
	return quote, nil
}

// RejectQuote rejects a quote (poster only, refunds quota to quoter)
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
	if gig.PosterID != userID {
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
		next.State = models.WorkflowStateCancelledByPoster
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
			Quote:       quote,
			Milestone: workflowMilestoneCard(updated, gig, quote, "Quote rejected", "The poster rejected this accepted quote path."),
			GigEvent: &natspkg.GigEventPayload{
				Event:         natspkg.EventQuoteRejected,
				GigID:         gig.ID.String(),
				QuoteID:         quote.ID.String(),
				ActorID:       userID.String(),
				PosterID:      gig.PosterID.String(),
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
			PosterID:      gig.PosterID.String(),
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

	log.Printf("[Quote] Poster %s rejected quote %s", userID, quoteID)
	return nil
}

// ==================== HIRING ====================

// HireQuoter hires a specific quoter (poster only, auto-rejects all other quotes)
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
	if gig.PosterID != userID {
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

	// 2. Set gig as hired and snapshot accepted price from hired quote amount.
	if err := s.gigRepo.SetHiredTx(ctx, tx, gig.ID, quoteID, quote.QuoterID, quote.Amount); err != nil {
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
		PosterID:       gig.PosterID,
		WorkerID:       quote.QuoterID,
		HiredQuoteID:     quote.ID,
		EstimatedPrice: estimated,
		AcceptedPrice:  quote.Amount,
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
	next.State = models.WorkflowStateAwaitingWorkerStart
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
		EventType: workflowEventTypeWorkerHired,
		ActorID:   userID,
		Workflow:  updatedWorkflow,
		Gig:       gig,
		Quote:       quote,
		Milestone: workflowMilestoneCard(updatedWorkflow, gig, quote, "Worker hired", "The poster hired this quoter for the gig."),
		GigEvent: &natspkg.GigEventPayload{
			Event:             natspkg.EventHired,
			GigID:             gig.ID.String(),
			QuoteID:             quote.ID.String(),
			ConversationID:    quote.ConversationID.UUID.String(),
			PosterID:          gig.PosterID.String(),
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
			Quote:       otherQuote,
			Milestone: workflowMilestoneCard(other, gig, otherQuote, "Position closed", "Another accepted quote path was hired for this gig."),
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
	gig.AcceptedPrice = sql.NullInt64{Int64: quote.Amount, Valid: true}
	_ = order

	log.Printf("[Gig] Poster %s hired quoter %s (quote %s) for gig %s", userID, quote.QuoterID, quoteID, gig.ID)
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

// CompleteGig marks a gig as completed (poster or hired worker)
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
	// Only poster or hired worker can complete
	if gig.PosterID != userID && (!gig.HiredUserID.Valid || gig.HiredUserID.UUID != userID) {
		return nil, errutil.ErrNotParticipant
	}
	order, conversationID, _, err := s.loadOrderAndConversation(ctx, gig)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load order")
	}
	if gig.HiredUserID.Valid && gig.HiredUserID.UUID == userID && order.HappyCode.Valid && strings.TrimSpace(order.HappyCode.String) != "" {
		return nil, errutil.ErrHappyCodeRequired
	}
	return s.completeGigAndEmit(ctx, userID, gig, order, conversationID)
}

// CancelHiring cancels a hire (poster only, with optional reopen)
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

// WorkerCancelAfterHire lets the hired worker back out after being hired. Gig reopens (OPEN), worker gets +1
// cancellation record, and their quote quota is refunded (quote set to WITHDRAWN).
func (s *GigService) WorkerCancelAfterHire(ctx context.Context, userID uuid.UUID, gigID uuid.UUID, reason string) (*models.Gig, error) {
	workflow, err := s.workflowRepo.GetActiveHiredByGigID(ctx, gigID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load active workflow")
	}
	if workflow == nil {
		return nil, errutil.ErrNotFound
	}
	return s.workerCancelAfterHireForWorkflowAction(ctx, userID, workflow.ID, gigID, workflow.Version, reason)
}

func (s *GigService) cancelHiringForWorkflowAction(ctx context.Context, userID, workflowID, gigID uuid.UUID, expectedVersion int64, reason string, reopenGig bool) (*models.Gig, bool, error) {
	workflow, gig, quote, _, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, gigID, uuid.Nil, expectedVersion)
	if err != nil {
		return nil, false, err
	}
	if gig.Status != models.GigStatusHired {
		return nil, false, errutil.ErrGigNotHired
	}
	if workflow.PosterID != userID || gig.PosterID != userID {
		return nil, false, errutil.ErrNotGigPoster
	}
	if workflow.State != models.WorkflowStateAwaitingWorkerStart &&
		workflow.State != models.WorkflowStateAwaitingStartApproval {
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
		if err := s.orderRepo.CloseByGigIDTx(ctx, tx, gigID, models.OrderStatusCancelledByPoster); err != nil {
			return nil, false, errutil.WrapError(errutil.ErrInternal, "close order for poster cancel")
		}
	}
	record := &models.CancellationRecord{
		GigID:  gigID,
		UserID: userID,
		Role:   models.RaterRolePoster,
	}
	if reason != "" {
		record.Reason = sql.NullString{String: reason, Valid: true}
	}
	if _, err := s.cancellationRepo.CreateTx(ctx, tx, record); err != nil {
		return nil, false, errutil.WrapError(errutil.ErrInternal, "create poster cancellation record")
	}

	workerID := ""
	if workflow.WorkerID != uuid.Nil {
		workerID = workflow.WorkerID.String()
	}

	gig.Status = newStatus
	gig.HiredQuoteID = uuid.NullUUID{}
	gig.HiredUserID = uuid.NullUUID{}
	gig.AcceptedPrice = sql.NullInt64{}
	nextWorkflow := *workflow
	nextWorkflow.State = models.WorkflowStateCancelledByPoster
	nextWorkflow.CancelledAt = makeNullTime(time.Now().UTC())
	nextWorkflow.CancellationReason = makeNullString(reason)
	updatedWorkflow, updateErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &nextWorkflow)
	if updateErr != nil {
		return nil, false, errutil.WrapError(errutil.ErrInternal, "update workflow cancellation state")
	}
	if updatedWorkflow == nil {
		return nil, false, errutil.ErrWorkflowVersionConflict
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeCancelledByPoster,
		ActorID:   userID,
		Workflow:  updatedWorkflow,
		Gig:       gig,
		Quote:       quote,
		Milestone: workflowMilestoneCard(updatedWorkflow, gig, quote, "Workflow cancelled", "The poster cancelled this hire attempt."),
		GigEvent: &natspkg.GigEventPayload{
			Event:          natspkg.EventCancelled,
			GigID:          gig.ID.String(),
			QuoteID:          workflow.QuoteID.String(),
			ConversationID: workflow.ConversationID.String(),
			PosterID:       gig.PosterID.String(),
			WorkerID:       workerID,
			GigTitle:       gig.Title,
			CancelledBy:    "poster",
		},
	}); err != nil {
		return nil, false, errutil.WrapError(errutil.ErrInternal, "enqueue poster cancellation projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, false, errutil.WrapError(errutil.ErrInternal, "commit cancel hiring tx")
	}
	log.Printf("[Gig] Poster %s cancelled hiring on gig %s (reopen=%v workflow=%s)", userID, gigID, reopenGig, workflowID)
	return gig, reopenGig, nil
}

func (s *GigService) workerCancelAfterHireForWorkflowAction(ctx context.Context, userID, workflowID, gigID uuid.UUID, expectedVersion int64, reason string) (*models.Gig, error) {
	workflow, gig, quote, _, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, gigID, uuid.Nil, expectedVersion)
	if err != nil {
		return nil, err
	}
	if gig.Status != models.GigStatusHired {
		return nil, errutil.ErrGigNotHired
	}
	if workflow.WorkerID != userID || !gig.HiredUserID.Valid || gig.HiredUserID.UUID != userID {
		return nil, errutil.ErrNotHiredWorker
	}
	if workflow.State != models.WorkflowStateAwaitingWorkerStart &&
		workflow.State != models.WorkflowStateAwaitingStartApproval {
		return nil, errutil.ErrInvalidWorkflowTransition
	}

	record := &models.CancellationRecord{
		GigID:  gigID,
		UserID: userID,
		Role:   models.RaterRoleWorker,
	}
	if reason != "" {
		record.Reason = sql.NullString{String: reason, Valid: true}
	}
	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin worker cancel tx")
	}
	defer tx.Rollback()
	if _, err := s.cancellationRepo.CreateTx(ctx, tx, record); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "create worker cancellation record")
	}
	if err := s.quoteRepo.UpdateStatusTx(ctx, tx, quote.ID, models.QuoteStatusWithdrawn); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "update quote status")
	}

	if err := s.gigRepo.ClearHiredTx(ctx, tx, gigID); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "clear gig hired")
	}
	if s.orderRepo != nil {
		if err := s.orderRepo.CloseByGigIDTx(ctx, tx, gigID, models.OrderStatusCancelledByWorker); err != nil {
			return nil, errutil.WrapError(errutil.ErrInternal, "close order for worker cancel")
		}
	}

	gig.Status = models.GigStatusOpen
	gig.HiredQuoteID = uuid.NullUUID{}
	gig.HiredUserID = uuid.NullUUID{}
	gig.AcceptedPrice = sql.NullInt64{}
	nextWorkflow := *workflow
	nextWorkflow.State = models.WorkflowStateCancelledByWorker
	nextWorkflow.CancelledAt = makeNullTime(time.Now().UTC())
	nextWorkflow.CancellationReason = makeNullString(reason)
	updatedWorkflow, updateErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &nextWorkflow)
	if updateErr != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "update workflow worker cancellation state")
	}
	if updatedWorkflow == nil {
		return nil, errutil.ErrWorkflowVersionConflict
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeCancelledByWorker,
		ActorID:   userID,
		Workflow:  updatedWorkflow,
		Gig:       gig,
		Quote:       quote,
		Milestone: workflowMilestoneCard(updatedWorkflow, gig, quote, "Workflow cancelled", "The worker backed out before the gig started."),
		GigEvent: &natspkg.GigEventPayload{
			Event:          natspkg.EventCancelled,
			GigID:          gigID.String(),
			QuoteID:          quote.ID.String(),
			ConversationID: workflow.ConversationID.String(),
			PosterID:       gig.PosterID.String(),
			WorkerID:       userID.String(),
			GigTitle:       gig.Title,
			CancelledBy:    "worker",
		},
	}); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "enqueue worker cancellation projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit worker cancel tx")
	}
	identityKey, err := s.resolveQuotaIdentity(ctx, userID)
	if err != nil {
		log.Printf("[Quota] WARNING: failed to resolve worker identity for quota refund (gig %s): %v", gigID, err)
	} else if identityKey != "" {
		refundKey := fmt.Sprintf("worker_cancel:%s", quote.ID)
		if err := s.refundQuotaWithRetry(ctx, refundKey, identityKey, quote.CreatedAt); err != nil {
			log.Printf("[Quota] WARNING: failed to refund quota for worker cancel (gig %s): %v", gigID, err)
		}
		s.invalidateQuotaCache(ctx, identityKey)
	}
	log.Printf("[Gig] Worker %s cancelled after hire on gig %s; workflow=%s gig reopened", userID, gigID, workflowID)
	return gig, nil
}

// ==================== QUOTA ====================

// GetMyQuoteQuota returns the current user's quote quota
func (s *GigService) GetMyQuoteQuota(ctx context.Context, userID uuid.UUID) (*models.QuoteQuota, error) {
	identityKey, err := s.resolveQuotaIdentity(ctx, userID)
	if err != nil {
		return nil, err
	}

	quota, err := s.quotaRepo.GetOrCreate(ctx, identityKey, s.cfg.Gig.DefaultQuoteQuota)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get quota")
	}
	return quota, nil
}

// ==================== DISCOVERY ====================

// SearchGigs searches for open gigs.
func (s *GigService) SearchGigs(ctx context.Context, query string, tags []string, gigType, urgency string, estimatedPriceMin, estimatedPriceMax int64, page, pageSize int) ([]*models.Gig, int64, error) {
	if estimatedPriceMin > 0 && estimatedPriceMax > 0 && estimatedPriceMin > estimatedPriceMax {
		return nil, 0, errutil.ErrInvalidInput
	}
	return s.gigRepo.SearchGigs(ctx, query, tags, gigType, urgency, estimatedPriceMin, estimatedPriceMax, page, pageSize)
}

// GetNearbyGigs finds nearby open gigs
func (s *GigService) GetNearbyGigs(ctx context.Context, lat, lng, radiusKm float64, page, pageSize int) ([]*models.Gig, int64, error) {
	if !validLatitude(lat) || !validLongitude(lng) || radiusKm <= 0 || radiusKm > maxServiceRadiusKm {
		return nil, 0, errutil.ErrInvalidInput
	}
	return s.gigRepo.GetNearbyGigs(ctx, lat, lng, radiusKm, page, pageSize)
}

// ==================== RATINGS ====================
type reviewUploadSession struct {
	UploadID    string `json:"upload_id"`
	UserID      string `json:"user_id"`
	S3Key       string `json:"s3_key"`
	S3Bucket    string `json:"s3_bucket"`
	ContentType string `json:"content_type"`
	MediaKind   string `json:"media_kind"`
}

const reviewUploadSessionTTL = 24 * time.Hour

func (s *GigService) reviewUploadSessionKey(uploadID string) string {
	return fmt.Sprintf("%s:review_upload_session:%s", s.cfg.Redis.KeyPrefix, uploadID)
}

// InitiateReviewMediaUpload creates a presigned URL in review/* prefixes.
func (s *GigService) InitiateReviewMediaUpload(
	ctx context.Context,
	userID uuid.UUID,
	filename string,
	fileSize int64,
	contentType string,
	mediaKind string,
) (uploadID, uploadURL string, headers map[string]string, expiresAt int64, err error) {
	if fileSize <= 0 || fileSize > maxReviewMediaFileSize {
		return "", "", nil, 0, errutil.ErrInvalidInput
	}
	filename = strings.TrimSpace(filename)
	contentType = strings.TrimSpace(contentType)
	if filename == "" || contentType == "" {
		return "", "", nil, 0, errutil.ErrInvalidInput
	}
	kind := strings.ToLower(strings.TrimSpace(mediaKind))
	switch kind {
	case "image", "video":
	default:
		return "", "", nil, 0, errutil.ErrInvalidInput
	}

	if s.s3Client == nil {
		return "", "", nil, 0, errutil.WrapError(errutil.ErrUnavailable, "review media storage unavailable")
	}
	result, callErr := s.s3Client.GenerateReviewMediaUploadURL(ctx, contentType, filename, kind)
	if callErr != nil {
		return "", "", nil, 0, errutil.WrapError(errutil.ErrUnavailable, "initiate review media upload")
	}
	session := reviewUploadSession{
		UploadID:    result.UploadID,
		UserID:      userID.String(),
		S3Key:       result.S3Key,
		S3Bucket:    result.S3Bucket,
		ContentType: contentType,
		MediaKind:   kind,
	}
	raw, marshalErr := json.Marshal(session)
	if marshalErr != nil {
		return "", "", nil, 0, errutil.WrapError(errutil.ErrInternal, "encode review upload session")
	}
	if setErr := s.redisClient.Set(ctx, s.reviewUploadSessionKey(result.UploadID), raw, reviewUploadSessionTTL).Err(); setErr != nil {
		return "", "", nil, 0, errutil.WrapError(errutil.ErrInternal, "store review upload session")
	}
	return result.UploadID, result.UploadURL, result.Headers, result.ExpiresAt.Unix(), nil
}

// ConfirmReviewMediaUpload confirms an uploaded review media file.
func (s *GigService) ConfirmReviewMediaUpload(
	ctx context.Context,
	userID uuid.UUID,
	uploadID string,
	etag string,
) (mediaURL string, thumbnailURL string, err error) {
	uploadID = strings.TrimSpace(uploadID)
	etag = strings.TrimSpace(etag)
	if uploadID == "" || etag == "" {
		return "", "", errutil.ErrInvalidInput
	}
	if s.s3Client == nil {
		return "", "", errutil.WrapError(errutil.ErrUnavailable, "review media storage unavailable")
	}
	data, getErr := s.redisClient.Get(ctx, s.reviewUploadSessionKey(uploadID)).Bytes()
	if getErr != nil {
		return "", "", errutil.WrapError(errutil.ErrInvalidInput, "upload session expired or not found")
	}
	var session reviewUploadSession
	if err := json.Unmarshal(data, &session); err != nil {
		return "", "", errutil.WrapError(errutil.ErrInternal, "decode upload session")
	}
	if session.UserID != userID.String() {
		return "", "", errutil.ErrForbidden
	}
	if _, err := s.s3Client.HeadObject(ctx, session.S3Bucket, session.S3Key); err != nil {
		return "", "", errutil.WrapError(errutil.ErrUnavailable, "uploaded media not found")
	}
	_ = s.redisClient.Del(ctx, s.reviewUploadSessionKey(uploadID)).Err()

	token, tokenErr := s.generateMediaToken()
	if tokenErr != nil {
		return "", "", errutil.WrapError(errutil.ErrInternal, "generate media token")
	}
	mediaURL = s.getCDNURL(session.S3Key, token)
	if mediaURL == "" {
		return "", "", errutil.WrapError(errutil.ErrInternal, "build media URL")
	}
	if session.MediaKind == "image" {
		thumbnailURL = mediaURL
	}
	return mediaURL, thumbnailURL, nil
}

// SubmitRating creates a new rating for a completed gig.
func (s *GigService) SubmitRating(
	ctx context.Context, userID uuid.UUID, gigID uuid.UUID,
	score int, reviewText string, photoURLs, videoURLs []string,
) (*models.Rating, error) {
	start := time.Now()
	if score < 1 || score > 5 {
		return nil, errutil.ErrInvalidScore
	}
	reviewText = strings.TrimSpace(reviewText)
	if len(reviewText) > s.cfg.Gig.ReviewMaxTextLength {
		return nil, errutil.ErrInvalidInput
	}

	photoURLs, err := s.normalizeAndValidateReviewMediaURLs(photoURLs, true)
	if err != nil {
		return nil, err
	}
	videoURLs, err = s.normalizeAndValidateReviewMediaURLs(videoURLs, false)
	if err != nil {
		return nil, err
	}
	if err := s.enforceReviewRateLimit(ctx, userID); err != nil {
		return nil, err
	}

	gig, err := s.gigRepo.GetByID(ctx, gigID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get gig")
	}
	if gig == nil {
		return nil, errutil.ErrNotFound
	}
	if gig.Status != models.GigStatusCompleted {
		return nil, errutil.ErrGigNotCompleted
	}

	// Determine rater role and rated user
	var raterRole string
	var ratedUserID uuid.UUID
	if gig.PosterID == userID {
		raterRole = models.RaterRolePoster
		if !gig.HiredUserID.Valid {
			return nil, errutil.ErrNotParticipant
		}
		ratedUserID = gig.HiredUserID.UUID
	} else if gig.HiredUserID.Valid && gig.HiredUserID.UUID == userID {
		raterRole = models.RaterRoleWorker
		ratedUserID = gig.PosterID
	} else {
		return nil, errutil.ErrNotParticipant
	}

	// Prevent duplicate rating
	exists, err := s.ratingRepo.ExistsByGigAndRater(ctx, gigID, userID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "check existing rating")
	}
	if exists {
		return nil, errutil.ErrAlreadyRated
	}

	rating := &models.Rating{
		GigID:       gigID,
		RaterID:     userID,
		RatedUserID: ratedUserID,
		RaterRole:   raterRole,
		Score:       score,
		PhotoURLs:   models.StringArray(photoURLs),
		VideoURLs:   models.StringArray(videoURLs),
	}
	if reviewText != "" {
		rating.ReviewText = sql.NullString{String: reviewText, Valid: true}
	}

	workflow, err := s.workflowRepo.GetLatestByGigID(ctx, gigID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load latest workflow")
	}
	if workflow == nil {
		return nil, errutil.ErrNotFound
	}
	quote, err := s.quoteRepo.GetByID(ctx, workflow.QuoteID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load workflow quote")
	}
	if quote == nil {
		return nil, errutil.ErrNotFound
	}

	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin rating tx")
	}
	defer tx.Rollback()

	created, err := s.ratingRepo.CreateTx(ctx, tx, rating)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "create rating")
	}

	next := *workflow
	updatedWorkflow, err := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, workflow.Version, &next)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "update workflow rating projection state")
	}
	if updatedWorkflow == nil {
		return nil, errutil.ErrWorkflowVersionConflict
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeRatingSubmitted,
		ActorID:   userID,
		Workflow:  updatedWorkflow,
		Gig:       gig,
		Quote:       quote,
		Milestone: workflowMilestoneCard(updatedWorkflow, gig, quote, "Review submitted", "A review was submitted for this gig."),
	}); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "enqueue rating projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit rating tx")
	}

	log.Printf(
		"[Rating] user=%s role=%s rated_user=%s gig=%s score=%d photos=%d videos=%d elapsed_ms=%d",
		userID, raterRole, ratedUserID, gigID, score, len(photoURLs), len(videoURLs), time.Since(start).Milliseconds(),
	)
	return created, nil
}

// GetGigRatings returns all ratings for a specific gig.
func (s *GigService) GetGigRatings(ctx context.Context, gigID uuid.UUID) ([]*models.Rating, error) {
	ratings, _, err := s.ratingRepo.GetByGigIDPaginated(ctx, gigID, 1, defaultReviewPageSize)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get gig ratings")
	}
	return ratings, nil
}

// GetGigRatingsPaginated returns paginated ratings for a gig.
func (s *GigService) GetGigRatingsPaginated(
	ctx context.Context,
	gigID uuid.UUID,
	page int,
	pageSize int,
) ([]*models.Rating, int64, error) {
	ratings, total, err := s.ratingRepo.GetByGigIDPaginated(ctx, gigID, page, pageSize)
	if err != nil {
		return nil, 0, errutil.WrapError(errutil.ErrInternal, "get gig ratings")
	}
	return ratings, total, nil
}

// GetUserRatings returns paginated ratings received by a user.
func (s *GigService) GetUserRatings(
	ctx context.Context,
	targetUserID uuid.UUID,
	page int,
	pageSize int,
) ([]*models.Rating, int64, error) {
	ratings, total, err := s.ratingRepo.GetByRatedUserIDPaginated(ctx, targetUserID, page, pageSize)
	if err != nil {
		return nil, 0, errutil.WrapError(errutil.ErrInternal, "get user ratings")
	}
	return ratings, total, nil
}

// GetUserRatingSummary returns an aggregated rating summary for a user.
func (s *GigService) GetUserRatingSummary(ctx context.Context, targetUserID uuid.UUID) (*models.UserRatingSummary, error) {
	summary, err := s.ratingRepo.GetUserRatingSummary(ctx, targetUserID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get user rating summary")
	}
	return summary, nil
}

// ==================== INTERNAL ====================

// GetGigByContentID retrieves a gig by content ID (internal).
func (s *GigService) GetGigByContentID(ctx context.Context, contentID uuid.UUID) (*models.Gig, error) {
	gig, err := s.gigRepo.GetByContentID(ctx, contentID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get gig by content id")
	}
	if gig == nil {
		return nil, errutil.ErrNotFound
	}
	return gig, nil
}

// BatchGetGigsByContentIDs retrieves gigs by multiple content IDs (internal).
func (s *GigService) BatchGetGigsByContentIDs(ctx context.Context, contentIDs []uuid.UUID) (map[uuid.UUID]*models.Gig, error) {
	return s.gigRepo.BatchGetByContentIDs(ctx, contentIDs)
}

func (s *GigService) CanArchiveContent(ctx context.Context, contentID, actorID uuid.UUID) (bool, string, string, error) {
	gig, err := s.gigRepo.GetByContentID(ctx, contentID)
	if err != nil {
		return false, "", "", errutil.WrapError(errutil.ErrInternal, "get gig by content id")
	}
	if gig == nil {
		return true, "ok", "content can be archived", nil
	}
	if gig.PosterID != actorID {
		return false, "not_owner", "only the poster can archive this gig post", nil
	}
	active, err := s.workflowRepo.ListActiveByGigID(ctx, gig.ID)
	if err != nil {
		return false, "", "", errutil.WrapError(errutil.ErrInternal, "list active workflows")
	}
	for _, workflow := range active {
		switch workflow.State {
		case models.WorkflowStateAwaitingHire:
			continue
		default:
			return false, "active_workflow", "cannot archive a gig post after hire or while work is active", nil
		}
	}
	if gig.Status == models.GigStatusHired || gig.Status == models.GigStatusCompleted {
		return false, "gig_terminal_locked", "cannot archive a hired or completed gig post", nil
	}
	return true, "ok", "content can be archived", nil
}

func (s *GigService) CanBlockUsers(ctx context.Context, blockerID, blockedID uuid.UUID) (bool, string, string, error) {
	if blockerID == uuid.Nil || blockedID == uuid.Nil {
		return false, "invalid_user", "valid blocker and blocked users are required", errutil.ErrInvalidInput
	}
	if blockerID == blockedID {
		return false, "self_block", "cannot block yourself", errutil.ErrInvalidInput
	}
	if s.orderRepo == nil {
		return true, "ok", "users can be blocked", nil
	}
	activeOrder, err := s.orderRepo.HasActiveOrderBetweenUsers(ctx, blockerID, blockedID)
	if err != nil {
		return false, "", "", errutil.WrapError(errutil.ErrInternal, "check active order between users")
	}
	if activeOrder {
		return false, "active_order", "cannot block while an active hired gig exists between these users", nil
	}
	return true, "ok", "users can be blocked", nil
}

func (s *GigService) syncGigContentProjectionByGigID(ctx context.Context, gigID uuid.UUID) error {
	if s.contentClient == nil || gigID == uuid.Nil {
		return nil
	}
	gig, err := s.gigRepo.GetByID(ctx, gigID)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "get gig for content sync")
	}
	if gig == nil {
		return nil
	}

	req := &contentv1.AttachGigExtensionRequest{
		ContentId: gig.ContentID.String(),
		Gig: &contentv1.GigExtensionSummary{
			GigId:          gig.ID.String(),
			Title:          gig.Title,
			Currency:       gig.Currency,
			EstimatedPrice: nullableInt64(gig.EstimatedPrice),
			AcceptedPrice:  nullableInt64(gig.AcceptedPrice),
			GigStatus:      gig.Status,
			QuoteCount:       int32(gig.TotalQuoteCount),
			Urgency:        gig.Urgency,
			LocationName:   nullableString(gig.LocationName),
		},
	}
	if err := s.contentClient.AttachGigExtension(ctx, req); err != nil {
		return errutil.WrapError(errutil.ErrUnavailable, "attach gig extension")
	}
	return nil
}

// BatchGetGigsByGigIDs retrieves gigs by multiple gig IDs (internal, for GetGigDoneFeed)
func (s *GigService) BatchGetGigsByGigIDs(ctx context.Context, gigIDs []uuid.UUID) (map[uuid.UUID]*models.Gig, error) {
	return s.gigRepo.BatchGetByGigIDs(ctx, gigIDs)
}

func (s *GigService) ensureLinkedContentAvailable(ctx context.Context, gig *models.Gig) error {
	if s.contentClient == nil || gig == nil || gig.ContentID == uuid.Nil {
		return nil
	}
	items, err := s.contentClient.BatchGetContentsByIDs(ctx, []string{gig.ContentID.String()})
	if err != nil {
		return errutil.WrapError(errutil.ErrUnavailable, "verify linked content")
	}
	if items[gig.ContentID.String()] == nil {
		return errutil.ErrNotFound
	}
	return nil
}

func acceptedDemotionsCount(rejected []models.RejectedQuoteInfo, includeSelected bool) int {
	out := 0
	if includeSelected {
		out = 1
	}
	for _, r := range rejected {
		if r.Status == models.QuoteStatusAccepted {
			out++
		}
	}
	return out
}

// BatchGetQuoteStatesByQuoter retrieves quote IDs by gig for a quoter (internal).
func (s *GigService) BatchGetQuoteStatesByQuoter(ctx context.Context, gigIDs []uuid.UUID, quoterID uuid.UUID) (map[uuid.UUID]uuid.UUID, error) {
	return s.quoteRepo.BatchGetQuoteIDByGigsAndQuoter(ctx, gigIDs, quoterID)
}

// GetGigOrder fetches the order/contract row for a gig.
func (s *GigService) GetGigOrder(ctx context.Context, gigID uuid.UUID) (*models.GigOrder, error) {
	if s.orderRepo == nil {
		return nil, errutil.ErrUnavailable
	}
	order, err := s.orderRepo.GetByGigID(ctx, gigID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get gig order")
	}
	if order == nil {
		return nil, errutil.ErrNotFound
	}
	return order, nil
}

// GetGigOrderForUser fetches a gig order and enforces participant access.
func (s *GigService) GetGigOrderForUser(ctx context.Context, userID, gigID uuid.UUID) (*models.GigOrder, error) {
	order, err := s.GetGigOrder(ctx, gigID)
	if err != nil {
		return nil, err
	}
	if order.PosterID != userID && order.WorkerID != userID {
		return nil, errutil.ErrNotParticipant
	}
	return order, nil
}

// ListMyOrders fetches orders where user is poster or worker.
func (s *GigService) ListMyOrders(ctx context.Context, userID uuid.UUID, status string, page, pageSize int) ([]*models.GigOrder, int64, error) {
	if s.orderRepo == nil {
		return nil, 0, errutil.ErrUnavailable
	}
	return s.orderRepo.ListByUser(ctx, userID, status, page, pageSize)
}

// ChatGigRibbonEntry holds data for one gig ribbon item in chat (one per gig).
type ChatGigRibbonEntry struct {
	GigID         string
	QuoteID         string
	Title         string
	Description   string
	TruncatedDesc string
	StatusLabel   string
	MediaURL      string
	ContentID     string
	IsUrgent      bool
	LocationName  string
	ScheduledTime int64
	Price         int64
	Currency      string
	CanCancel     bool
	CanStart      bool
	CanMarkDone   bool
	CanHire       bool
	CanReject     bool
	IsPoster      bool
}

const (
	statusLabelGigHiringPending = "Gig Hiring Pending"
	statusLabelGigStartPending  = "Gig start pending"
	statusLabelGigInProgress    = "Gig in progress"
	statusLabelGigCompleted     = "Gig Completed"
	maxTruncatedDescLen         = 45
)

// ListActiveGigsForConversation returns ribbon items for active workflow instances in a conversation.
// One entry per workflow instance. User must be poster or quoter for each returned workflow.
func (s *GigService) ListActiveGigsForConversation(ctx context.Context, userID uuid.UUID, conversationID uuid.UUID) ([]*ChatGigRibbonEntry, error) {
	items, err := s.ListWorkflowItemsForConversation(ctx, userID, conversationID)
	if err != nil {
		return nil, err
	}
	out := make([]*ChatGigRibbonEntry, 0, len(items))
	for _, item := range items {
		if item == nil {
			continue
		}
		entry := &ChatGigRibbonEntry{
			GigID:         item.GetGigId(),
			QuoteID:         item.GetQuoteId(),
			Title:         item.GetTitle(),
			Description:   item.GetDescription(),
			TruncatedDesc: item.GetTruncatedDescription(),
			StatusLabel:   item.GetStateLabel(),
			MediaURL:      item.GetMediaUrl(),
			ContentID:     item.GetContentId(),
			IsUrgent:      item.GetIsUrgent(),
			LocationName:  item.GetLocationName(),
			ScheduledTime: item.GetScheduledTime(),
			Price:         item.GetPrice(),
			Currency:      item.GetCurrency(),
			IsPoster:      item.GetViewerRole() == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_POSTER,
		}
		if primary := item.GetPrimaryAction(); primary != nil {
			switch primary.GetActionType() {
			case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_HIRE:
				entry.CanHire = true
			case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_START_GIG:
				entry.CanStart = true
			case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REQUEST_COMPLETION:
				entry.CanMarkDone = true
			case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_CANCEL_AND_REOPEN,
				gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_CANCEL_GIG:
				entry.CanCancel = true
			}
		}
		for _, action := range item.GetSecondaryActions() {
			switch action.GetActionType() {
			case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REJECT:
				entry.CanReject = true
			case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_START_GIG:
				entry.CanStart = true
			case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REQUEST_COMPLETION:
				entry.CanMarkDone = true
			case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_CANCEL_AND_REOPEN,
				gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_CANCEL_GIG,
				gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_BACK_OUT:
				entry.CanCancel = true
			}
		}
		out = append(out, entry)
	}
	return out, nil
}

// ==================== HELPERS ====================

func (s *GigService) invalidateQuotaCache(ctx context.Context, identityKey string) {
	if s.redisClient == nil {
		return
	}
	key := fmt.Sprintf("%s:quota:%s", s.cfg.Redis.KeyPrefix, identityKey)
	s.redisClient.Del(ctx, key)
}

func (s *GigService) refundQuotaWithRetry(ctx context.Context, refundKey, identityKey string, consumedAt time.Time) error {
	if identityKey == "" {
		return nil
	}
	marker := fmt.Sprintf("%s:quota:refund:%s", s.cfg.Redis.KeyPrefix, refundKey)
	shouldRun := true
	if s.redisClient != nil {
		ok, err := s.redisClient.SetNX(ctx, marker, "1", 7*24*time.Hour).Result()
		if err != nil {
			log.Printf("[Quota] WARNING: refund marker set failed key=%s err=%v", marker, err)
		} else {
			shouldRun = ok
		}
	}
	if !shouldRun {
		return nil
	}

	var lastErr error
	backoff := 200 * time.Millisecond
	for attempt := 1; attempt <= 3; attempt++ {
		if err := s.quotaRepo.DecrementUsed(ctx, identityKey, consumedAt); err == nil {
			return nil
		} else {
			lastErr = err
		}
		time.Sleep(backoff)
		backoff *= 2
	}
	if s.redisClient != nil {
		_ = s.redisClient.Del(ctx, marker).Err()
	}
	return lastErr
}

func (s *GigService) resolveQuotaIdentity(ctx context.Context, userID uuid.UUID) (string, error) {
	identityKey, err := s.userClient.GetQuotaIdentity(ctx, userID)
	if err != nil {
		return "", errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("resolve quota identity: %v", err))
	}
	return identityKey, nil
}

func (s *GigService) normalizeAndValidateReviewMediaURLs(urls []string, isPhoto bool) ([]string, error) {
	maxAllowed := s.cfg.Gig.ReviewMaxVideos
	typePrefix := "review/videos/"
	if isPhoto {
		maxAllowed = s.cfg.Gig.ReviewMaxPhotos
		typePrefix = "review/images/"
	}
	if len(urls) > maxAllowed {
		return nil, errutil.ErrInvalidInput
	}
	seen := make(map[string]struct{}, len(urls))
	out := make([]string, 0, len(urls))
	for _, raw := range urls {
		u := strings.TrimSpace(raw)
		if u == "" {
			continue
		}
		if _, ok := seen[u]; ok {
			continue
		}
		parsed, err := neturl.Parse(u)
		if err != nil || parsed.Scheme == "" || parsed.Host == "" {
			return nil, errutil.ErrInvalidInput
		}
		host := strings.ToLower(strings.TrimSpace(parsed.Hostname()))
		cfgHost := strings.ToLower(strings.TrimSpace(s.cfg.Service.MediaCDNDomain))
		cfgHost = strings.TrimPrefix(cfgHost, "https://")
		cfgHost = strings.TrimPrefix(cfgHost, "http://")
		if host != cfgHost {
			return nil, errutil.ErrInvalidInput
		}
		cleanPath := strings.TrimPrefix(path.Clean(parsed.Path), "/")
		if cleanPath == "." {
			return nil, errutil.ErrInvalidInput
		}
		if !strings.HasPrefix(cleanPath, typePrefix) {
			return nil, errutil.ErrInvalidInput
		}
		seen[u] = struct{}{}
		out = append(out, u)
	}
	return out, nil
}

func (s *GigService) enforceReviewRateLimit(ctx context.Context, userID uuid.UUID) error {
	limit := s.cfg.Gig.ReviewRateLimitPerHour
	if limit <= 0 || s.redisClient == nil {
		return nil
	}
	now := time.Now().UTC()
	key := fmt.Sprintf("%s:review:rl:%s:%s", s.cfg.Redis.KeyPrefix, userID.String(), now.Format("2006010215"))
	count, err := s.redisClient.Incr(ctx, key).Result()
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "review rate limit")
	}
	if count == 1 {
		_ = s.redisClient.Expire(ctx, key, time.Hour).Err()
	}
	if int(count) > limit {
		return errutil.ErrQuotaExhausted
	}
	return nil
}

func (s *GigService) validateGigForWrite(gig *models.Gig) error {
	gig.Title = strings.TrimSpace(gig.Title)
	if gig.Title == "" || len(gig.Title) > maxGigTitleLength {
		return errutil.ErrInvalidInput
	}
	if !isValidGigType(gig.GigType) || !isValidGigUrgency(gig.Urgency) {
		return errutil.ErrInvalidInput
	}
	gig.Currency = strings.ToUpper(strings.TrimSpace(gig.Currency))
	if gig.Currency == "" {
		gig.Currency = s.cfg.Gig.DefaultCurrency
	}
	if gig.Currency != "INR" {
		return errutil.ErrInvalidInput
	}
	if gig.Description.Valid {
		gig.Description.String = strings.TrimSpace(gig.Description.String)
		if len(gig.Description.String) > maxGigDescriptionLength {
			return errutil.ErrInvalidInput
		}
	}
	if gig.EstimatedDuration.Valid {
		gig.EstimatedDuration.String = strings.TrimSpace(gig.EstimatedDuration.String)
		if len(gig.EstimatedDuration.String) > maxEstimatedDurationLength {
			return errutil.ErrInvalidInput
		}
	}
	if len(gig.Tags) > maxGigTags {
		return errutil.ErrInvalidInput
	}
	normalizedTags := make(models.StringArray, 0, len(gig.Tags))
	for _, t := range gig.Tags {
		tag := strings.TrimSpace(t)
		if tag == "" || len(tag) > maxTagLength {
			return errutil.ErrInvalidInput
		}
		normalizedTags = append(normalizedTags, tag)
	}
	gig.Tags = normalizedTags
	if !gig.EstimatedPrice.Valid || gig.EstimatedPrice.Int64 <= 0 {
		return errutil.ErrInvalidInput
	}
	if gig.AcceptedPrice.Valid && gig.AcceptedPrice.Int64 <= 0 {
		return errutil.ErrInvalidInput
	}
	if gig.LocationLat.Valid != gig.LocationLng.Valid {
		return errutil.ErrInvalidInput
	}
	if gig.LocationLat.Valid && !validLatitude(gig.LocationLat.Float64) {
		return errutil.ErrInvalidInput
	}
	if gig.LocationLng.Valid && !validLongitude(gig.LocationLng.Float64) {
		return errutil.ErrInvalidInput
	}
	if gig.ServiceRadiusKm.Valid && (gig.ServiceRadiusKm.Float64 <= 0 || gig.ServiceRadiusKm.Float64 > maxServiceRadiusKm) {
		return errutil.ErrInvalidInput
	}
	now := time.Now().UTC()
	if gig.Deadline.Valid {
		gig.Deadline.Time = gig.Deadline.Time.UTC()
		if !gig.Deadline.Time.After(now) {
			return errutil.ErrInvalidInput
		}
	}
	if gig.GigStartBy.Valid {
		gig.GigStartBy.Time = gig.GigStartBy.Time.UTC()
	}
	if gig.GigEndBy.Valid {
		gig.GigEndBy.Time = gig.GigEndBy.Time.UTC()
	}
	if gig.GigStartBy.Valid && gig.GigEndBy.Valid && gig.GigStartBy.Time.After(gig.GigEndBy.Time) {
		return errutil.ErrInvalidInput
	}
	if gig.Deadline.Valid && gig.GigStartBy.Valid && gig.Deadline.Time.After(gig.GigStartBy.Time) {
		return errutil.ErrInvalidInput
	}
	return nil
}

func (s *GigService) validateQuoteForWrite(quote *models.Quote) error {
	if quote.Amount <= 0 {
		return errutil.ErrInvalidInput
	}
	quote.Currency = strings.ToUpper(strings.TrimSpace(quote.Currency))
	if quote.Currency == "" {
		quote.Currency = s.cfg.Gig.DefaultCurrency
	}
	if quote.Currency != "INR" {
		return errutil.ErrInvalidInput
	}
	if quote.Pitch.Valid {
		quote.Pitch.String = strings.TrimSpace(quote.Pitch.String)
		if len(quote.Pitch.String) > maxQuotePitchLength {
			return errutil.ErrInvalidInput
		}
	}
	if quote.StartDate.Valid {
		quote.StartDate.Time = quote.StartDate.Time.UTC()
	}
	if quote.CompletionDate.Valid {
		quote.CompletionDate.Time = quote.CompletionDate.Time.UTC()
	}
	if quote.StartDate.Valid && quote.CompletionDate.Valid && quote.StartDate.Time.After(quote.CompletionDate.Time) {
		return errutil.ErrInvalidInput
	}
	return nil
}

func isValidGigType(t string) bool {
	switch t {
	case models.GigTypeOnSite, models.GigTypeRemote, models.GigTypeHybrid:
		return true
	default:
		return false
	}
}

func isValidGigUrgency(u string) bool {
	switch u {
	case models.GigUrgencyNormal, models.GigUrgencyUrgent, models.GigUrgencyFlexible:
		return true
	default:
		return false
	}
}

func validLatitude(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= -90 && v <= 90
}

func validLongitude(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= -180 && v <= 180
}

func nullableString(value sql.NullString) string {
	if !value.Valid {
		return ""
	}
	return value.String
}

func nullableInt64(value sql.NullInt64) int64 {
	if !value.Valid {
		return 0
	}
	return value.Int64
}
