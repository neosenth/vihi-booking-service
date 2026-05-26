package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"strings"
	"time"

	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	contentv1 "git.xsenth.com/neosenth/vihi-gen-go/content/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/client"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/config"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/locale"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-gig-service/pkg/errutil"
	natspkg "git.xsenth.com/neosenth/vihi-gig-service/pkg/nats"
	s3storage "git.xsenth.com/neosenth/vihi-gig-service/pkg/s3"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/redis/go-redis/v9"
	xcurrency "golang.org/x/text/currency"
)

const (
	maxGigTitleLength          = 255
	maxGigDescriptionLength    = 5000
	maxEstimatedDurationLength = 100
	maxQuotePitchLength        = 1000
	maxServiceRadiusKm         = 500.0
	defaultReviewPageSize      = 20
	maxReviewMediaFileSize     = 100 * 1024 * 1024 // 100 MB
	maxReviewThumbnailFileSize = 10 * 1024 * 1024  // 10 MB
)

// GigService coordinates business logic for all gig operations
type GigService struct {
	gigRepo            *repository.GigRepository
	orderRepo          *repository.OrderRepository
	workflowRepo       *repository.WorkflowRepository
	workflowEventRepo  *repository.WorkflowEventRepository
	outboxRepo         *repository.WorkflowOutboxRepository
	quoteRepo          *repository.QuoteRepository
	quotaRepo          *repository.QuotaRepository
	ratingRepo         *repository.RatingRepository
	cancellationRepo   *repository.CancellationRepository
	userClient         *client.UserClient
	chatClient         *client.ChatClient
	contentClient      *client.ContentClient
	verificationClient *client.VerificationClient
	s3Client           *s3storage.Client
	redisClient        *redis.Client
	gigProducer        *natspkg.Producer
	cfg                *config.Config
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
	verificationClient *client.VerificationClient,
	s3Client *s3storage.Client,
	redisClient *redis.Client,
	gigProducer *natspkg.Producer,
	cfg *config.Config,
) *GigService {
	return &GigService{
		gigRepo:            gigRepo,
		orderRepo:          orderRepo,
		workflowRepo:       workflowRepo,
		workflowEventRepo:  workflowEventRepo,
		outboxRepo:         outboxRepo,
		quoteRepo:          quoteRepo,
		quotaRepo:          quotaRepo,
		ratingRepo:         ratingRepo,
		cancellationRepo:   cancellationRepo,
		userClient:         userClient,
		chatClient:         chatClient,
		contentClient:      contentClient,
		verificationClient: verificationClient,
		s3Client:           s3Client,
		redisClient:        redisClient,
		gigProducer:        gigProducer,
		cfg:                cfg,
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

func (s *GigService) ensureQuoteEligibility(ctx context.Context, userID uuid.UUID, action string) error {
	if !s.cfg.VerificationService.EnforcementEnabled {
		return nil
	}
	if s.verificationClient == nil {
		return errutil.WrapError(errutil.ErrUnavailable, "verification service client is not configured")
	}
	summary, err := s.gigRepo.GetUserGigSummary(ctx, userID)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get completed gig count for verification policy: %v", err))
	}
	completedProGigs := 0
	if summary != nil {
		completedProGigs = summary.CompletedGigsAsProCount
	}
	decision, err := s.verificationClient.EvaluateQuoteEligibility(ctx, client.QuoteEligibilityRequest{
		UserID:                userID,
		CompletedProGigsCount: completedProGigs,
		Action:                action,
	})
	if err != nil {
		return errutil.WrapError(errutil.ErrUnavailable, fmt.Sprintf("evaluate verification policy: %v", err))
	}
	if decision == nil {
		return errutil.WrapError(errutil.ErrUnavailable, "verification service returned an empty policy decision")
	}
	if decision.Allowed {
		return nil
	}
	message := strings.TrimSpace(decision.Message)
	if message == "" {
		message = "identity verification is required before this gig action"
	}
	return errutil.NewVerificationRequiredError(decision.RequiredVerification, decision.ReasonCode, message)
}

// ==================== GIG CRUD ====================

// CreateGig creates a new gig posting.
func (s *GigService) CreateGig(ctx context.Context, userID uuid.UUID, gig *models.Gig, reservationID string) (*models.Gig, error) {
	gig.ClientID = userID
	gig.Status = models.GigStatusOpen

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
		ClientID: created.ClientID.String(),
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
	s.publishGigLocalizationUpserts(context.Background(), created)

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

// UpdateGig updates a gig (only the client can, only while OPEN)
func (s *GigService) UpdateGig(ctx context.Context, userID uuid.UUID, gig *models.Gig) (*models.Gig, error) {
	existing, err := s.gigRepo.GetByID(ctx, gig.ID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get gig for update: %v", err))
	}
	if existing == nil {
		return nil, errutil.ErrNotFound
	}
	if existing.ClientID != userID {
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
		ClientID: updated.ClientID.String(),
		GigTitle: updated.Title,
	}); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "enqueue update gig outbox")
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit update gig tx")
	}
	s.publishGigLocalizationUpserts(context.Background(), updated)
	return updated, nil
}

// CancelGig cancels a gig (only the client can)
func (s *GigService) CancelGig(ctx context.Context, userID uuid.UUID, gigID uuid.UUID) error {
	gig, err := s.gigRepo.GetByID(ctx, gigID)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get gig for cancel: %v", err))
	}
	if gig == nil {
		return errutil.ErrNotFound
	}
	if gig.ClientID != userID {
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
		if err := s.orderRepo.CloseByGigIDTx(ctx, tx, gigID, models.OrderStatusCancelledByClient); err != nil {
			return errutil.WrapError(errutil.ErrInternal, "close order on cancel gig")
		}
	}
	gig.Status = models.GigStatusCancelled
	if err := s.enqueueGigLifecycleOutboxTx(ctx, tx, gig, nil, userID, natspkg.GigEventPayload{
		Event:       natspkg.EventCancelled,
		ClientID:    gig.ClientID.String(),
		GigTitle:    gig.Title,
		CancelledBy: "client",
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
	gigs, total, err := s.gigRepo.ListByClientID(ctx, userID, status, page, pageSize)
	if err != nil {
		return nil, 0, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("list posted gigs: %v", err))
	}
	return gigs, total, nil
}

func (s *GigService) ListGigsForReview(ctx context.Context, userID *uuid.UUID, status, query string, page, pageSize int) ([]*models.Gig, int64, error) {
	if page <= 0 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 50
	}
	if pageSize > 100 {
		pageSize = 100
	}
	return s.gigRepo.ListForReview(ctx, userID, status, query, page, pageSize)
}

func (s *GigService) CancelGigForStaff(ctx context.Context, gigID uuid.UUID, actorID uuid.UUID, reason string) (*models.Gig, error) {
	reason = strings.TrimSpace(reason)
	gig, err := s.gigRepo.GetByID(ctx, gigID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get gig for staff cancel: %v", err))
	}
	if gig == nil {
		return nil, errutil.ErrNotFound
	}
	if gig.Status == models.GigStatusCompleted || gig.Status == models.GigStatusCancelled || gig.Status == models.GigStatusExpired {
		return gig, nil
	}
	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin staff cancel gig tx")
	}
	defer tx.Rollback()
	if err := s.gigRepo.UpdateStatusTx(ctx, tx, gigID, models.GigStatusCancelled); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("staff cancel gig: %v", err))
	}
	if s.orderRepo != nil {
		if err := s.orderRepo.CloseByGigIDTx(ctx, tx, gigID, models.OrderStatusCancelledByClient); err != nil {
			return nil, errutil.WrapError(errutil.ErrInternal, "close order on staff cancel gig")
		}
	}
	gig.Status = models.GigStatusCancelled
	if err := s.enqueueGigLifecycleOutboxTx(ctx, tx, gig, nil, actorID, natspkg.GigEventPayload{
		Event:       natspkg.EventCancelled,
		ClientID:    gig.ClientID.String(),
		GigTitle:    gig.Title,
		CancelledBy: "staff",
	}); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "enqueue staff cancel gig outbox")
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit staff cancel gig tx")
	}
	log.Printf("[Gig] Staff cancelled gig %s by actor %s reason=%q", gigID, actorID, reason)
	return s.gigRepo.GetByID(ctx, gigID)
}

func (s *GigService) GigStatsForStaff(ctx context.Context) (int64, error) {
	return s.gigRepo.CountCreatedSince(ctx, time.Now().Add(-24*time.Hour))
}

// ListCompletedGigsAsPro lists gigs completed by the user as the hired pro for another client's gig.
func (s *GigService) ListCompletedGigsAsPro(ctx context.Context, userID uuid.UUID, page, pageSize int) ([]*models.Gig, int64, error) {
	gigs, total, err := s.gigRepo.ListCompletedAsPro(ctx, userID, page, pageSize)
	if err != nil {
		return nil, 0, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("list completed gigs as pro: %v", err))
	}
	return gigs, total, nil
}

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
			Milestone: workflowMilestoneCard(updated, gig, quote, "Quote withdrawn", "The quoter withdrew from this accepted quote path."),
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
		Milestone: workflowMilestoneCard(workflow, gig, quote, "Quote accepted", "This quote was accepted and now has its own workflow in chat."),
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
			Milestone: workflowMilestoneCard(updated, gig, quote, "Quote rejected", "The client rejected this accepted quote path."),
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
		ClientID:       gig.ClientID,
		ProID:          quote.QuoterID,
		HiredQuoteID:   quote.ID,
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
	next.State = models.WorkflowStateAwaitingProStart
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
		Milestone: workflowMilestoneCard(updatedWorkflow, gig, quote, "Pro hired", "The client hired this quoter for the gig."),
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
	if workflow.State != models.WorkflowStateAwaitingProStart &&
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
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeCancelledByClient,
		ActorID:   userID,
		Workflow:  updatedWorkflow,
		Gig:       gig,
		Quote:     quote,
		Milestone: workflowMilestoneCard(updatedWorkflow, gig, quote, "Gig cancelled", "The client cancelled this hire attempt."),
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
	if workflow.State != models.WorkflowStateAwaitingProStart &&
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
func (s *GigService) SearchGigs(ctx context.Context, query, gigType, urgency string, estimatedPriceMin, estimatedPriceMax int64, page, pageSize int) ([]*models.Gig, int64, error) {
	if estimatedPriceMin > 0 && estimatedPriceMax > 0 && estimatedPriceMin > estimatedPriceMax {
		return nil, 0, errutil.ErrInvalidInput
	}
	return s.gigRepo.SearchGigs(ctx, query, gigType, urgency, estimatedPriceMin, estimatedPriceMax, page, pageSize)
}

// GetNearbyGigs finds nearby open gigs
func (s *GigService) GetNearbyGigs(ctx context.Context, lat, lng, radiusKm float64, page, pageSize int) ([]*models.Gig, int64, error) {
	if !validLatitude(lat) || !validLongitude(lng) || radiusKm <= 0 || radiusKm > maxServiceRadiusKm {
		return nil, 0, errutil.ErrInvalidInput
	}
	return s.gigRepo.GetNearbyGigs(ctx, lat, lng, radiusKm, page, pageSize)
}

func (s *GigService) ListPriorityGigCandidates(ctx context.Context, lat, lng, radiusKm float64, limit int) ([]*models.Gig, error) {
	if !validLatitude(lat) || !validLongitude(lng) || radiusKm <= 0 || radiusKm > maxServiceRadiusKm {
		return nil, errutil.ErrInvalidInput
	}
	if limit <= 0 {
		limit = 50
	}
	return s.gigRepo.ListPriorityGigCandidates(ctx, lat, lng, radiusKm, limit)
}

// ==================== RATINGS ====================

type reviewUploadSession struct {
	UploadID    string `json:"upload_id"`
	UserID      string `json:"user_id"`
	S3Key       string `json:"s3_key"`
	S3Bucket    string `json:"s3_bucket"`
	FileSize    int64  `json:"file_size"`
	ContentType string `json:"content_type"`
	MediaKind   string `json:"media_kind"`
	AssetRole   string `json:"asset_role"`
}

type ReviewUploadAssetSpec struct {
	Filename    string
	FileSize    int64
	ContentType string
}

const (
	reviewUploadSessionTTL         = 24 * time.Hour
	reviewConfirmedUploadTTL       = 24 * time.Hour
	reviewEditDeleteWindow         = 7 * 24 * time.Hour
	reviewUploadAssetRoleSource    = "source"
	reviewUploadAssetRoleThumbnail = "thumbnail"
)

func (s *GigService) reviewUploadSessionKey(uploadID string) string {
	return fmt.Sprintf("%s:review_upload_session:%s", s.cfg.Redis.KeyPrefix, uploadID)
}

func (s *GigService) InitiateReviewMediaUpload(
	ctx context.Context,
	userID uuid.UUID,
	sourceSpec ReviewUploadAssetSpec,
	thumbnailSpec ReviewUploadAssetSpec,
	mediaKind string,
) (*s3storage.PresignedUploadResult, *s3storage.PresignedUploadResult, error) {
	kind := strings.ToLower(strings.TrimSpace(mediaKind))
	if kind != models.ReviewMediaKindImage && kind != models.ReviewMediaKindVideo {
		return nil, nil, errutil.ErrInvalidInput
	}
	if err := validateReviewUploadSpec(
		sourceSpec.Filename,
		sourceSpec.FileSize,
		sourceSpec.ContentType,
		kind,
		reviewUploadAssetRoleSource,
	); err != nil {
		return nil, nil, err
	}
	if err := validateReviewUploadSpec(
		thumbnailSpec.Filename,
		thumbnailSpec.FileSize,
		thumbnailSpec.ContentType,
		kind,
		reviewUploadAssetRoleThumbnail,
	); err != nil {
		return nil, nil, err
	}
	if s.s3Client == nil {
		return nil, nil, errutil.WrapError(errutil.ErrUnavailable, "review media storage unavailable")
	}

	sourceTarget, err := s.s3Client.GenerateReviewMediaUploadURL(
		ctx,
		sourceSpec.ContentType,
		sourceSpec.Filename,
		kind,
		reviewUploadAssetRoleSource,
	)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrUnavailable, "initiate review source upload")
	}
	thumbnailTarget, err := s.s3Client.GenerateReviewMediaUploadURL(
		ctx,
		thumbnailSpec.ContentType,
		thumbnailSpec.Filename,
		kind,
		reviewUploadAssetRoleThumbnail,
	)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrUnavailable, "initiate review thumbnail upload")
	}

	if err := s.storeReviewUploadSession(ctx, userID, sourceTarget, sourceSpec.ContentType, kind, reviewUploadAssetRoleSource, sourceSpec.FileSize); err != nil {
		return nil, nil, err
	}
	if err := s.storeReviewUploadSession(ctx, userID, thumbnailTarget, thumbnailSpec.ContentType, kind, reviewUploadAssetRoleThumbnail, thumbnailSpec.FileSize); err != nil {
		_ = s.redisClient.Del(ctx, s.reviewUploadSessionKey(sourceTarget.UploadID)).Err()
		return nil, nil, err
	}
	return sourceTarget, thumbnailTarget, nil
}

func (s *GigService) storeReviewUploadSession(
	ctx context.Context,
	userID uuid.UUID,
	target *s3storage.PresignedUploadResult,
	contentType string,
	mediaKind string,
	assetRole string,
	fileSize int64,
) error {
	session := reviewUploadSession{
		UploadID:    target.UploadID,
		UserID:      userID.String(),
		S3Key:       target.S3Key,
		S3Bucket:    target.S3Bucket,
		FileSize:    fileSize,
		ContentType: strings.TrimSpace(contentType),
		MediaKind:   mediaKind,
		AssetRole:   assetRole,
	}
	raw, err := json.Marshal(session)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "encode review upload session")
	}
	if err := s.redisClient.Set(ctx, s.reviewUploadSessionKey(target.UploadID), raw, reviewUploadSessionTTL).Err(); err != nil {
		return errutil.WrapError(errutil.ErrInternal, "store review upload session")
	}
	return nil
}

func (s *GigService) ConfirmReviewMediaUpload(
	ctx context.Context,
	userID uuid.UUID,
	mediaKind string,
	sourceUploadID string,
	sourceEtag string,
	thumbnailUploadID string,
	thumbnailEtag string,
) (*models.ConfirmedReviewUpload, error) {
	kind := strings.ToLower(strings.TrimSpace(mediaKind))
	sourceUploadID = strings.TrimSpace(sourceUploadID)
	sourceEtag = strings.Trim(strings.TrimSpace(sourceEtag), "\"")
	thumbnailUploadID = strings.TrimSpace(thumbnailUploadID)
	thumbnailEtag = strings.Trim(strings.TrimSpace(thumbnailEtag), "\"")
	if kind != models.ReviewMediaKindImage && kind != models.ReviewMediaKindVideo {
		return nil, errutil.ErrInvalidInput
	}
	if sourceUploadID == "" || sourceEtag == "" || thumbnailUploadID == "" || thumbnailEtag == "" {
		return nil, errutil.ErrInvalidInput
	}
	if s.s3Client == nil {
		return nil, errutil.WrapError(errutil.ErrUnavailable, "review media storage unavailable")
	}

	sourceSession, err := s.loadReviewUploadSession(ctx, sourceUploadID)
	if err != nil {
		return nil, err
	}
	thumbnailSession, err := s.loadReviewUploadSession(ctx, thumbnailUploadID)
	if err != nil {
		return nil, err
	}
	if sourceSession.UserID != userID.String() || thumbnailSession.UserID != userID.String() {
		return nil, errutil.ErrForbidden
	}
	if sourceSession.MediaKind != kind || thumbnailSession.MediaKind != kind {
		return nil, errutil.ErrInvalidInput
	}
	if sourceSession.AssetRole != reviewUploadAssetRoleSource || thumbnailSession.AssetRole != reviewUploadAssetRoleThumbnail {
		return nil, errutil.ErrInvalidInput
	}
	sourceObject, err := s.s3Client.HeadObject(ctx, sourceSession.S3Bucket, sourceSession.S3Key)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrUnavailable, "uploaded review source not found")
	}
	thumbnailObject, err := s.s3Client.HeadObject(ctx, thumbnailSession.S3Bucket, thumbnailSession.S3Key)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrUnavailable, "uploaded review thumbnail not found")
	}
	if err := validateConfirmedReviewUploadObject(sourceSession, sourceObject.ContentType, sourceObject.ContentLength, sourceObject.ETag, sourceEtag); err != nil {
		return nil, err
	}
	if err := validateConfirmedReviewUploadObject(thumbnailSession, thumbnailObject.ContentType, thumbnailObject.ContentLength, thumbnailObject.ETag, thumbnailEtag); err != nil {
		return nil, err
	}

	confirmed := &models.ConfirmedReviewUpload{
		OwnerUserID:  userID,
		MediaKind:    kind,
		SourceURL:    s.getCDNURL(sourceSession.S3Key, ""),
		ThumbnailURL: s.getCDNURL(thumbnailSession.S3Key, ""),
		MimeType:     sourceSession.ContentType,
	}
	if confirmed.SourceURL == "" || confirmed.ThumbnailURL == "" {
		return nil, errutil.WrapError(errutil.ErrInternal, "build review media URLs")
	}
	if err := s.ratingRepo.CreateConfirmedUpload(ctx, confirmed); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "create confirmed review upload")
	}
	_ = s.redisClient.Del(ctx, s.reviewUploadSessionKey(sourceUploadID), s.reviewUploadSessionKey(thumbnailUploadID)).Err()
	return confirmed, nil
}

func validateConfirmedReviewUploadObject(
	session *reviewUploadSession,
	objectContentType *string,
	objectSize *int64,
	objectETag *string,
	providedETag string,
) error {
	if session == nil {
		return errutil.ErrInvalidInput
	}
	normalizedProvidedETag := strings.Trim(strings.TrimSpace(providedETag), "\"")
	normalizedObjectETag := strings.Trim(strings.TrimSpace(derefString(objectETag)), "\"")
	if normalizedProvidedETag == "" || normalizedObjectETag == "" || normalizedProvidedETag != normalizedObjectETag {
		return errutil.WrapError(errutil.ErrInvalidInput, "review upload etag mismatch")
	}

	size := derefInt64(objectSize)
	if size <= 0 || size > maxReviewMediaFileSize {
		return errutil.ErrInvalidInput
	}
	if session.FileSize > 0 && size != session.FileSize {
		return errutil.WrapError(errutil.ErrInvalidInput, "review upload size mismatch")
	}

	contentType := normalizeReviewUploadContentType(derefString(objectContentType))
	if err := validateReviewUploadSpec(
		"uploaded-object",
		size,
		contentType,
		session.MediaKind,
		session.AssetRole,
	); err != nil {
		return err
	}
	if expected := normalizeReviewUploadContentType(session.ContentType); expected != "" && contentType != expected {
		return errutil.WrapError(errutil.ErrInvalidInput, "review upload content type mismatch")
	}
	return nil
}

func normalizeReviewUploadContentType(contentType string) string {
	contentType = strings.ToLower(strings.TrimSpace(contentType))
	if idx := strings.Index(contentType, ";"); idx >= 0 {
		contentType = strings.TrimSpace(contentType[:idx])
	}
	switch contentType {
	case "image/jpg":
		return "image/jpeg"
	case "image/heic-sequence", "image/heif-sequence":
		return "image/heic"
	case "video/x-m4v":
		return "video/mp4"
	default:
		return contentType
	}
}

func derefString(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func derefInt64(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}

func (s *GigService) loadReviewUploadSession(ctx context.Context, uploadID string) (*reviewUploadSession, error) {
	data, err := s.redisClient.Get(ctx, s.reviewUploadSessionKey(uploadID)).Bytes()
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInvalidInput, "upload session expired or not found")
	}
	var session reviewUploadSession
	if err := json.Unmarshal(data, &session); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "decode upload session")
	}
	return &session, nil
}

// SubmitRating creates a new rating for a completed gig.
func (s *GigService) SubmitRating(
	ctx context.Context,
	userID uuid.UUID,
	gigID uuid.UUID,
	score int,
	reviewText string,
	confirmedUploadIDs []string,
) (*models.Rating, error) {
	start := time.Now()
	if score < 1 || score > 5 {
		return nil, errutil.ErrInvalidScore
	}
	reviewText = strings.TrimSpace(reviewText)
	if len(reviewText) > s.cfg.Gig.ReviewMaxTextLength {
		return nil, errutil.ErrInvalidInput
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

	raterRole, ratedUserID, err := deriveRatingParticipants(gig, userID)
	if err != nil {
		return nil, err
	}

	exists, err := s.ratingRepo.ExistsByGigAndRater(ctx, gigID, userID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "check existing rating")
	}
	if exists {
		return nil, errutil.ErrAlreadyRated
	}

	reviewRateReservedAt := time.Now().UTC()
	if err := s.enforceReviewRateLimit(ctx, userID); err != nil {
		return nil, err
	}
	committed := false
	defer func() {
		if !committed {
			s.releaseReviewRateLimit(ctx, userID, reviewRateReservedAt)
		}
	}()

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

	rating := &models.Rating{
		GigID:       gigID,
		RaterID:     userID,
		RatedUserID: ratedUserID,
		RaterRole:   raterRole,
		Score:       score,
	}
	if reviewText != "" {
		rating.ReviewText = sql.NullString{String: reviewText, Valid: true}
	}

	created, err := s.ratingRepo.CreateTx(ctx, tx, rating)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "create rating")
	}
	if err := s.attachConfirmedUploadsToRatingTx(ctx, tx, created.ID, userID, confirmedUploadIDs); err != nil {
		return nil, err
	}

	next := *workflow
	now := time.Now().UTC()
	switch userID {
	case workflow.ClientID:
		next.ClientReviewSubmittedAt = makeNullTime(now)
	case workflow.ProID:
		next.ProReviewSubmittedAt = makeNullTime(now)
	}
	updatedWorkflow, err := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, workflow.Version, &next)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "update workflow rating projection state")
	}
	if updatedWorkflow == nil {
		return nil, errutil.ErrWorkflowVersionConflict
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeReviewStatusUpdated,
		ActorID:   userID,
		Workflow:  updatedWorkflow,
		Gig:       gig,
		Quote:     quote,
	}); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "enqueue rating projection")
	}

	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit rating tx")
	}
	committed = true

	stored, err := s.ratingRepo.GetByID(ctx, created.ID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "reload created rating")
	}
	if stored == nil {
		return nil, errutil.ErrNotFound
	}
	s.enrichRatingsForViewer(ctx, userID, []*models.Rating{stored})
	log.Printf(
		"[Rating] user=%s role=%s rated_user=%s gig=%s score=%d attachments=%d elapsed_ms=%d",
		userID, raterRole, ratedUserID, gigID, score, len(confirmedUploadIDs), time.Since(start).Milliseconds(),
	)
	return stored, nil
}

func (s *GigService) UpdateRating(
	ctx context.Context,
	userID uuid.UUID,
	ratingID uuid.UUID,
	score int,
	reviewText string,
	confirmedUploadIDs []string,
	replaceMedia bool,
) (*models.Rating, error) {
	if score < 1 || score > 5 {
		return nil, errutil.ErrInvalidScore
	}
	reviewText = strings.TrimSpace(reviewText)
	if len(reviewText) > s.cfg.Gig.ReviewMaxTextLength {
		return nil, errutil.ErrInvalidInput
	}

	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin update rating tx")
	}
	defer tx.Rollback()

	rating, err := s.ratingRepo.GetByIDForUpdateTx(ctx, tx, ratingID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load rating for update")
	}
	if rating == nil {
		return nil, errutil.ErrNotFound
	}
	if rating.RaterID != userID {
		return nil, errutil.ErrForbidden
	}
	if !canManageRating(rating.CreatedAt) {
		return nil, errutil.WrapError(errutil.ErrForbidden, "review edit window expired")
	}

	reviewNull := sql.NullString{}
	if reviewText != "" {
		reviewNull = sql.NullString{String: reviewText, Valid: true}
	}
	updated, err := s.ratingRepo.UpdateTx(ctx, tx, ratingID, score, reviewNull)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "update rating")
	}
	if updated == nil {
		return nil, errutil.ErrNotFound
	}
	if replaceMedia {
		if err := s.attachConfirmedUploadsToRatingTx(ctx, tx, ratingID, userID, confirmedUploadIDs); err != nil {
			return nil, err
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit update rating tx")
	}

	stored, err := s.ratingRepo.GetByID(ctx, ratingID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "reload updated rating")
	}
	if stored == nil {
		return nil, errutil.ErrNotFound
	}
	s.enrichRatingsForViewer(ctx, userID, []*models.Rating{stored})
	return stored, nil
}

func (s *GigService) DeleteRating(
	ctx context.Context,
	userID uuid.UUID,
	ratingID uuid.UUID,
) error {
	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "begin delete rating tx")
	}
	defer tx.Rollback()

	rating, err := s.ratingRepo.GetByIDForUpdateTx(ctx, tx, ratingID)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "load rating for delete")
	}
	if rating == nil {
		return errutil.ErrNotFound
	}
	if rating.RaterID != userID {
		return errutil.ErrForbidden
	}
	if !canManageRating(rating.CreatedAt) {
		return errutil.WrapError(errutil.ErrForbidden, "review delete window expired")
	}
	deleted, err := s.ratingRepo.SoftDeleteTx(ctx, tx, ratingID, userID)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "delete rating")
	}
	if !deleted {
		return errutil.ErrNotFound
	}
	if err := tx.Commit(); err != nil {
		return errutil.WrapError(errutil.ErrInternal, "commit delete rating tx")
	}
	return nil
}

func (s *GigService) SetRatingFeedback(
	ctx context.Context,
	userID uuid.UUID,
	ratingID uuid.UUID,
	vote string,
) (*models.RatingFeedbackSummary, error) {
	normalizedVote, err := normalizeRatingFeedbackVote(vote)
	if err != nil {
		return nil, err
	}

	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin rating feedback tx")
	}
	defer tx.Rollback()

	rating, err := s.ratingRepo.GetByIDForUpdateTx(ctx, tx, ratingID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load rating for feedback")
	}
	if rating == nil {
		return nil, errutil.ErrNotFound
	}
	if rating.RaterID == userID {
		return nil, errutil.ErrForbidden
	}

	feedback, err := s.ratingRepo.SetFeedbackVoteTx(ctx, tx, ratingID, userID, normalizedVote)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "set rating feedback")
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit rating feedback tx")
	}
	return feedback, nil
}

// GetGigRatings returns all ratings for a specific gig.
func (s *GigService) GetGigRatings(ctx context.Context, viewerID uuid.UUID, gigID uuid.UUID) ([]*models.Rating, error) {
	ratings, _, err := s.ratingRepo.GetByGigIDPaginated(ctx, gigID, 1, defaultReviewPageSize)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get gig ratings")
	}
	s.enrichRatingsForViewer(ctx, viewerID, ratings)
	return ratings, nil
}

// GetGigRatingsPaginated returns paginated ratings for a gig.
func (s *GigService) GetGigRatingsPaginated(
	ctx context.Context,
	viewerID uuid.UUID,
	gigID uuid.UUID,
	page int,
	pageSize int,
) ([]*models.Rating, int64, error) {
	ratings, total, err := s.ratingRepo.GetByGigIDPaginated(ctx, gigID, page, pageSize)
	if err != nil {
		return nil, 0, errutil.WrapError(errutil.ErrInternal, "get gig ratings")
	}
	s.enrichRatingsForViewer(ctx, viewerID, ratings)
	return ratings, total, nil
}

// GetUserRatings returns paginated ratings received by a user.
func (s *GigService) GetUserRatings(
	ctx context.Context,
	viewerID uuid.UUID,
	targetUserID uuid.UUID,
	page int,
	pageSize int,
	reviewsOnly bool,
	sortOrder string,
) ([]*models.Rating, int64, error) {
	ratings, total, err := s.ratingRepo.GetByRatedUserIDPaginated(
		ctx,
		targetUserID,
		page,
		pageSize,
		reviewsOnly,
		sortOrder,
	)
	if err != nil {
		return nil, 0, errutil.WrapError(errutil.ErrInternal, "get user ratings")
	}
	s.enrichRatingsForViewer(ctx, viewerID, ratings)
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

// GetUserGigSummary returns aggregated posted/completed gig counts for a user profile.
func (s *GigService) GetUserGigSummary(ctx context.Context, targetUserID uuid.UUID) (*models.UserGigSummary, error) {
	summary, err := s.gigRepo.GetUserGigSummary(ctx, targetUserID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get user gig summary")
	}
	return summary, nil
}

func (s *GigService) GetMyReviewForGig(ctx context.Context, userID uuid.UUID, gigID uuid.UUID) (*models.Rating, error) {
	rating, err := s.ratingRepo.GetByGigAndRater(ctx, gigID, userID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get my review for gig")
	}
	if rating == nil {
		return nil, nil
	}
	s.enrichRatingsForViewer(ctx, userID, []*models.Rating{rating})
	return rating, nil
}

func (s *GigService) enrichRatingsForViewer(ctx context.Context, viewerID uuid.UUID, ratings []*models.Rating) {
	s.attachRaterSummaries(ctx, ratings)
	s.attachViewerRatingState(ctx, viewerID, ratings)
}

func (s *GigService) attachRaterSummaries(ctx context.Context, ratings []*models.Rating) {
	if len(ratings) == 0 || s.userClient == nil {
		return
	}

	seen := make(map[uuid.UUID]struct{}, len(ratings))
	userIDs := make([]uuid.UUID, 0, len(ratings))
	for _, rating := range ratings {
		if rating == nil || rating.RaterID == uuid.Nil {
			continue
		}
		if _, ok := seen[rating.RaterID]; ok {
			continue
		}
		seen[rating.RaterID] = struct{}{}
		userIDs = append(userIDs, rating.RaterID)
	}
	if len(userIDs) == 0 {
		return
	}

	users, err := s.userClient.BatchGetUsers(ctx, userIDs)
	if err != nil {
		log.Printf("[Rating] WARNING: batch user lookup for raters failed: %v", err)
		return
	}

	for _, rating := range ratings {
		if rating == nil {
			continue
		}
		summary := users[rating.RaterID]
		if summary == nil {
			continue
		}
		rating.Rater = &models.RatingUserSummary{
			UserID:      summary.ID,
			Username:    strings.TrimSpace(summary.Username),
			DisplayName: strings.TrimSpace(summary.DisplayName),
			AvatarURL:   strings.TrimSpace(summary.AvatarURL),
		}
	}
}

func (s *GigService) attachViewerRatingState(ctx context.Context, viewerID uuid.UUID, ratings []*models.Rating) {
	if len(ratings) == 0 {
		return
	}

	ratingIDs := make([]uuid.UUID, 0, len(ratings))
	for _, rating := range ratings {
		if rating == nil || rating.ID == uuid.Nil {
			continue
		}
		ratingIDs = append(ratingIDs, rating.ID)
	}

	viewerVotes, err := s.ratingRepo.GetViewerVotesForRatings(ctx, viewerID, ratingIDs)
	if err != nil {
		log.Printf("[Rating] WARNING: load viewer rating votes failed: %v", err)
		viewerVotes = map[uuid.UUID]string{}
	}

	for _, rating := range ratings {
		if rating == nil {
			continue
		}
		viewerVote := viewerVotes[rating.ID]
		rating.Feedback = &models.RatingFeedbackSummary{
			HelpfulCount:    rating.HelpfulCount,
			NotHelpfulCount: rating.NotHelpfulCount,
			ViewerVote:      viewerVote,
		}
		rating.ViewerPermission = &models.RatingViewerPermissions{
			CanEdit:   viewerID == rating.RaterID && canManageRating(rating.CreatedAt),
			CanDelete: viewerID == rating.RaterID && canManageRating(rating.CreatedAt),
			CanVote:   viewerID != uuid.Nil && viewerID != rating.RaterID,
			CanReport: viewerID != uuid.Nil && viewerID != rating.RaterID,
		}
	}
}

func deriveRatingParticipants(gig *models.Gig, userID uuid.UUID) (string, uuid.UUID, error) {
	if gig == nil {
		return "", uuid.Nil, errutil.ErrNotFound
	}
	if gig.ClientID == userID {
		if !gig.HiredUserID.Valid {
			return "", uuid.Nil, errutil.ErrNotParticipant
		}
		return models.RaterRoleClient, gig.HiredUserID.UUID, nil
	}
	if gig.HiredUserID.Valid && gig.HiredUserID.UUID == userID {
		return models.RaterRolePro, gig.ClientID, nil
	}
	return "", uuid.Nil, errutil.ErrNotParticipant
}

func validateReviewUploadSpec(
	filename string,
	fileSize int64,
	contentType string,
	mediaKind string,
	assetRole string,
) error {
	filename = strings.TrimSpace(filename)
	contentType = normalizeReviewUploadContentType(contentType)
	if filename == "" || fileSize <= 0 || contentType == "" {
		return errutil.ErrInvalidInput
	}
	switch assetRole {
	case reviewUploadAssetRoleSource:
		if fileSize > maxReviewMediaFileSize {
			return errutil.ErrInvalidInput
		}
		switch mediaKind {
		case models.ReviewMediaKindImage:
			if !isAllowedReviewImageContentType(contentType) {
				return errutil.ErrInvalidInput
			}
		case models.ReviewMediaKindVideo:
			if !isAllowedReviewVideoContentType(contentType) {
				return errutil.ErrInvalidInput
			}
		default:
			return errutil.ErrInvalidInput
		}
	case reviewUploadAssetRoleThumbnail:
		if fileSize > maxReviewThumbnailFileSize || !isAllowedReviewThumbnailContentType(contentType) {
			return errutil.ErrInvalidInput
		}
	default:
		return errutil.ErrInvalidInput
	}
	return nil
}

func isAllowedReviewImageContentType(contentType string) bool {
	switch contentType {
	case "image/jpeg", "image/png", "image/webp", "image/heic", "image/heif":
		return true
	default:
		return false
	}
}

func isAllowedReviewVideoContentType(contentType string) bool {
	switch contentType {
	case "video/mp4", "video/quicktime", "video/webm":
		return true
	default:
		return false
	}
}

func isAllowedReviewThumbnailContentType(contentType string) bool {
	switch contentType {
	case "image/jpeg", "image/png", "image/webp":
		return true
	default:
		return false
	}
}

func (s *GigService) attachConfirmedUploadsToRatingTx(
	ctx context.Context,
	tx *sqlx.Tx,
	ratingID uuid.UUID,
	ownerUserID uuid.UUID,
	confirmedUploadIDs []string,
) error {
	media, uploadUUIDs, err := s.resolveConfirmedUploadsForAttachTx(ctx, tx, ownerUserID, confirmedUploadIDs)
	if err != nil {
		return err
	}
	if err := s.ratingRepo.ReplaceMediaTx(ctx, tx, ratingID, media); err != nil {
		return errutil.WrapError(errutil.ErrInternal, "replace review media")
	}
	if err := s.ratingRepo.MarkConfirmedUploadsConsumedTx(ctx, tx, uploadUUIDs, ratingID); err != nil {
		return errutil.WrapError(errutil.ErrInternal, "consume review uploads")
	}
	return nil
}

func (s *GigService) resolveConfirmedUploadsForAttachTx(
	ctx context.Context,
	tx *sqlx.Tx,
	ownerUserID uuid.UUID,
	confirmedUploadIDs []string,
) ([]*models.ReviewMedia, []uuid.UUID, error) {
	if len(confirmedUploadIDs) == 0 {
		return []*models.ReviewMedia{}, []uuid.UUID{}, nil
	}

	uploadUUIDs := make([]uuid.UUID, 0, len(confirmedUploadIDs))
	seen := make(map[uuid.UUID]struct{}, len(confirmedUploadIDs))
	for _, raw := range confirmedUploadIDs {
		parsed, err := uuid.Parse(strings.TrimSpace(raw))
		if err != nil {
			return nil, nil, errutil.ErrInvalidInput
		}
		if _, ok := seen[parsed]; ok {
			return nil, nil, errutil.ErrInvalidInput
		}
		seen[parsed] = struct{}{}
		uploadUUIDs = append(uploadUUIDs, parsed)
	}

	uploadsByID, err := s.ratingRepo.GetConfirmedUploadsForUpdateTx(ctx, tx, uploadUUIDs)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "load confirmed review uploads")
	}
	if len(uploadsByID) != len(uploadUUIDs) {
		return nil, nil, errutil.ErrInvalidInput
	}

	imageCount := 0
	videoCount := 0
	media := make([]*models.ReviewMedia, 0, len(uploadUUIDs))
	for index, uploadID := range uploadUUIDs {
		upload := uploadsByID[uploadID]
		if upload == nil || upload.OwnerUserID != ownerUserID {
			return nil, nil, errutil.ErrForbidden
		}
		if time.Since(upload.CreatedAt) > reviewConfirmedUploadTTL {
			return nil, nil, errutil.WrapError(errutil.ErrInvalidInput, "review upload expired")
		}
		if upload.ConsumedByRatingID.Valid {
			return nil, nil, errutil.WrapError(errutil.ErrInvalidInput, "review upload already consumed")
		}
		switch upload.MediaKind {
		case models.ReviewMediaKindImage:
			imageCount++
		case models.ReviewMediaKindVideo:
			videoCount++
		default:
			return nil, nil, errutil.ErrInvalidInput
		}
		media = append(media, &models.ReviewMedia{
			Kind:         upload.MediaKind,
			SourceURL:    strings.TrimSpace(upload.SourceURL),
			ThumbnailURL: strings.TrimSpace(upload.ThumbnailURL),
			MimeType:     strings.TrimSpace(upload.MimeType),
			Width:        upload.Width,
			Height:       upload.Height,
			DurationMs:   upload.DurationMs,
			SortOrder:    index,
		})
	}
	if imageCount > s.cfg.Gig.ReviewMaxPhotos || videoCount > s.cfg.Gig.ReviewMaxVideos {
		return nil, nil, errutil.ErrInvalidInput
	}
	return media, uploadUUIDs, nil
}

func normalizeRatingFeedbackVote(vote string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(vote)) {
	case "":
		return "", nil
	case models.RatingFeedbackVoteHelpful:
		return models.RatingFeedbackVoteHelpful, nil
	case models.RatingFeedbackVoteNotHelpful:
		return models.RatingFeedbackVoteNotHelpful, nil
	default:
		return "", errutil.ErrInvalidInput
	}
}

func canManageRating(createdAt time.Time) bool {
	return time.Since(createdAt) <= reviewEditDeleteWindow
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
	if gig.ClientID != actorID {
		return false, "not_owner", "only the client can archive this gig post", nil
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
			Title:          localizedText(gig.TitleLocale, gig.Title),
			Currency:       gig.Currency,
			EstimatedPrice: nullableInt64(gig.EstimatedPrice),
			AcceptedPrice:  nullableInt64(gig.AcceptedPrice),
			GigStatus:      gig.Status,
			QuoteCount:     int32(gig.TotalQuoteCount),
			Urgency:        protoUrgencyFromStorage(gig.Urgency),
			LocationName:   nullableString(gig.LocationName),
		},
	}
	if err := s.contentClient.AttachGigExtension(ctx, req); err != nil {
		return errutil.WrapError(errutil.ErrUnavailable, "attach gig extension")
	}
	return nil
}

func (s *GigService) publishGigLocalizationUpserts(ctx context.Context, gig *models.Gig) {
	if s == nil || s.gigProducer == nil || gig == nil {
		return
	}
	titleLocale := normalizeLocale(gig.TitleLocale)
	descriptionLocale := normalizeLocale(gig.DescriptionLocale)
	if err := s.gigProducer.PublishLocalizationTextUpsert(ctx, natspkg.LocalizationTextUpsertPayload{
		ResourceType: "gig",
		ResourceID:   gig.ID.String(),
		FieldName:    "title",
		OwnerService: "gig-service",
		SourceLocale: titleLocale,
		SourceText:   gig.Title,
	}); err != nil {
		log.Printf("[gig-localization] publish title upsert gig=%s: %v", gig.ID, err)
	}
	if strings.TrimSpace(gig.Description.String) != "" {
		if err := s.gigProducer.PublishLocalizationTextUpsert(ctx, natspkg.LocalizationTextUpsertPayload{
			ResourceType: "gig",
			ResourceID:   gig.ID.String(),
			FieldName:    "description",
			OwnerService: "gig-service",
			SourceLocale: descriptionLocale,
			SourceText:   gig.Description.String,
		}); err != nil {
			log.Printf("[gig-localization] publish description upsert gig=%s: %v", gig.ID, err)
		}
	}
}

func normalizeLocale(value string) string {
	return locale.Normalize(value, "")
}

func localizedText(sourceLocale, text string) *commonv1.LocalizedText {
	return &commonv1.LocalizedText{
		SourceLocale:  sourceLocale,
		DisplayLocale: sourceLocale,
		SourceText:    text,
		DisplayText:   text,
		Availability:  commonv1.TranslationAvailability_TRANSLATION_AVAILABILITY_SOURCE,
	}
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
	if order.ClientID != userID && order.ProID != userID {
		return nil, errutil.ErrNotParticipant
	}
	return order, nil
}

// ListMyOrders fetches orders where user is client or pro.
func (s *GigService) ListMyOrders(ctx context.Context, userID uuid.UUID, status string, page, pageSize int) ([]*models.GigOrder, int64, error) {
	if s.orderRepo == nil {
		return nil, 0, errutil.ErrUnavailable
	}
	return s.orderRepo.ListByUser(ctx, userID, status, page, pageSize)
}

const (
	maxTruncatedDescLen = 45
)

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

func (s *GigService) releaseReviewRateLimit(ctx context.Context, userID uuid.UUID, slotTime time.Time) {
	if s.redisClient == nil || s.cfg.Gig.ReviewRateLimitPerHour <= 0 {
		return
	}
	key := fmt.Sprintf("%s:review:rl:%s:%s", s.cfg.Redis.KeyPrefix, userID.String(), slotTime.UTC().Format("2006010215"))
	if n, err := s.redisClient.Decr(ctx, key).Result(); err == nil && n <= 0 {
		_ = s.redisClient.Del(ctx, key).Err()
	}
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
	if !isValidISO4217Currency(gig.Currency) {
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
	return nil
}

func (s *GigService) validateQuoteForWrite(quote *models.Quote) error {
	if quote.Amount <= 0 {
		return errutil.ErrInvalidInput
	}
	quote.Currency = strings.ToUpper(strings.TrimSpace(quote.Currency))
	if !isValidISO4217Currency(quote.Currency) {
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
	case models.GigTypeOnsite, models.GigTypeRemote, models.GigTypeHybrid:
		return true
	default:
		return false
	}
}

func isValidGigUrgency(u string) bool {
	switch u {
	case models.GigUrgencyRegular, models.GigUrgencyHighPriority, models.GigUrgencyUrgent:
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

func isValidISO4217Currency(code string) bool {
	if len(code) != 3 {
		return false
	}
	_, err := xcurrency.ParseISO(code)
	return err == nil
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
