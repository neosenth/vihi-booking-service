package service

import (
	"context"
	"database/sql"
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
	paymentClient      *client.PaymentClient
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
	paymentClient *client.PaymentClient,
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
		paymentClient:      paymentClient,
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

// QuoteBlockReason is the domain-level reason a user may not place a quote on a
// gig. It mirrors gig.v1.QuoteBlockReason; the handler maps it to the proto enum.
// QuoteBlockNone means the user is eligible to quote.
type QuoteBlockReason int

const (
	QuoteBlockNone QuoteBlockReason = iota
	QuoteBlockUserIsClient
	QuoteBlockGigClosed
	QuoteBlockAlreadyQuoted
	QuoteBlockSelfieRequired
	QuoteBlockGovernmentIDRequired
	QuoteBlockQuotaExhausted
)

// quoteVerificationDecision fetches the verification-service eligibility decision
// for a quote action. Returns (nil, nil) when enforcement is disabled (treated as
// allowed). Single source of truth for the verification gate, shared by the
// enforcing path (ensureQuoteEligibility) and the advisory path (EvaluateQuoteBlock).
func (s *GigService) quoteVerificationDecision(ctx context.Context, userID uuid.UUID, action string) (*client.QuoteEligibilityDecision, error) {
	if !s.cfg.VerificationService.EnforcementEnabled {
		return nil, nil
	}
	if s.verificationClient == nil {
		return nil, errutil.WrapError(errutil.ErrUnavailable, "verification service client is not configured")
	}
	summary, err := s.gigRepo.GetUserGigSummary(ctx, userID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get completed gig count for verification policy: %v", err))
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
		return nil, errutil.WrapError(errutil.ErrUnavailable, fmt.Sprintf("evaluate verification policy: %v", err))
	}
	if decision == nil {
		return nil, errutil.WrapError(errutil.ErrUnavailable, "verification service returned an empty policy decision")
	}
	return decision, nil
}

func (s *GigService) ensureQuoteEligibility(ctx context.Context, userID uuid.UUID, action string) error {
	decision, err := s.quoteVerificationDecision(ctx, userID, action)
	if err != nil {
		return err
	}
	if decision == nil || decision.Allowed {
		return nil
	}
	message := strings.TrimSpace(decision.Message)
	if message == "" {
		message = "identity verification is required before this gig action"
	}
	return errutil.NewVerificationRequiredError(decision.RequiredVerification, decision.ReasonCode, message)
}

// EvaluateQuoteBlock reports why userID may not place a quote on gig, reusing the
// exact verification/quota/state checks PlaceQuote enforces so the client never
// re-derives the policy. Returns QuoteBlockNone when the user is eligible. Callers
// must treat an error as "eligibility unknown" (do not fail the surrounding read).
func (s *GigService) EvaluateQuoteBlock(ctx context.Context, gig *models.Gig, userID uuid.UUID) (QuoteBlockReason, error) {
	if gig == nil || userID == uuid.Nil {
		return QuoteBlockNone, nil
	}
	if gig.ClientID == userID {
		return QuoteBlockUserIsClient, nil
	}
	if gig.Status != models.GigStatusOpen {
		return QuoteBlockGigClosed, nil
	}
	exists, err := s.quoteRepo.ExistsByGigAndQuoter(ctx, gig.ID, userID)
	if err != nil {
		return QuoteBlockNone, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("check existing quote: %v", err))
	}
	if exists {
		return QuoteBlockAlreadyQuoted, nil
	}
	decision, err := s.quoteVerificationDecision(ctx, userID, "place_quote")
	if err != nil {
		return QuoteBlockNone, err
	}
	if decision != nil && !decision.Allowed {
		if strings.EqualFold(decision.RequiredVerification, "government_id") {
			return QuoteBlockGovernmentIDRequired, nil
		}
		return QuoteBlockSelfieRequired, nil
	}
	identityKey, err := s.resolveQuotaIdentity(ctx, userID)
	if err != nil {
		return QuoteBlockNone, err
	}
	quota, err := s.quotaRepo.GetOrCreate(ctx, identityKey, s.cfg.Gig.DefaultQuoteQuota)
	if err != nil {
		return QuoteBlockNone, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get quota: %v", err))
	}
	if quota.Remaining() <= 0 {
		return QuoteBlockQuotaExhausted, nil
	}
	return QuoteBlockNone, nil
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

	if s.workflowRepo != nil {
		unresolvedNotPaid, countErr := s.workflowRepo.CountUnresolvedNotPaidByClient(ctx, userID)
		if countErr != nil {
			return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("count unresolved not-paid workflows: %v", countErr))
		}
		if unresolvedNotPaid > 0 {
			return nil, errutil.ErrUnpaidGigsBlockPosting
		}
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
