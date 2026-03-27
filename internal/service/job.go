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
	jobv1 "git.xsenth.com/neosenth/vihi-gen-go/job/v1"
	"git.xsenth.com/neosenth/vihi-job-service/internal/client"
	"git.xsenth.com/neosenth/vihi-job-service/internal/config"
	"git.xsenth.com/neosenth/vihi-job-service/internal/models"
	"git.xsenth.com/neosenth/vihi-job-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-job-service/pkg/errutil"
	natspkg "git.xsenth.com/neosenth/vihi-job-service/pkg/nats"
	s3storage "git.xsenth.com/neosenth/vihi-job-service/pkg/s3"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	maxJobTitleLength          = 255
	maxJobDescriptionLength    = 5000
	maxEstimatedDurationLength = 100
	maxJobTags                 = 20
	maxTagLength               = 50
	maxBidPitchLength          = 1000
	maxServiceRadiusKm         = 500.0
	defaultReviewPageSize      = 20
	maxReviewMediaFileSize     = 100 * 1024 * 1024 // 100 MB
)

// JobService coordinates business logic for all job operations
type JobService struct {
	jobRepo           *repository.JobRepository
	orderRepo         *repository.OrderRepository
	workflowRepo      *repository.WorkflowRepository
	workflowEventRepo *repository.WorkflowEventRepository
	outboxRepo        *repository.WorkflowOutboxRepository
	bidRepo           *repository.BidRepository
	quotaRepo         *repository.QuotaRepository
	ratingRepo        *repository.RatingRepository
	cancellationRepo  *repository.CancellationRepository
	userClient        *client.UserClient
	chatClient        *client.ChatClient
	contentClient     *client.ContentClient
	s3Client          *s3storage.Client
	redisClient       *redis.Client
	jobProducer       *natspkg.Producer
	cfg               *config.Config
}

// NewJobService creates a new job service
func NewJobService(
	jobRepo *repository.JobRepository,
	orderRepo *repository.OrderRepository,
	workflowRepo *repository.WorkflowRepository,
	workflowEventRepo *repository.WorkflowEventRepository,
	outboxRepo *repository.WorkflowOutboxRepository,
	bidRepo *repository.BidRepository,
	quotaRepo *repository.QuotaRepository,
	ratingRepo *repository.RatingRepository,
	cancellationRepo *repository.CancellationRepository,
	userClient *client.UserClient,
	chatClient *client.ChatClient,
	contentClient *client.ContentClient,
	s3Client *s3storage.Client,
	redisClient *redis.Client,
	jobProducer *natspkg.Producer,
	cfg *config.Config,
) *JobService {
	return &JobService{
		jobRepo:           jobRepo,
		orderRepo:         orderRepo,
		workflowRepo:      workflowRepo,
		workflowEventRepo: workflowEventRepo,
		outboxRepo:        outboxRepo,
		bidRepo:           bidRepo,
		quotaRepo:         quotaRepo,
		ratingRepo:        ratingRepo,
		cancellationRepo:  cancellationRepo,
		userClient:        userClient,
		chatClient:        chatClient,
		contentClient:     contentClient,
		s3Client:          s3Client,
		redisClient:       redisClient,
		jobProducer:       jobProducer,
		cfg:               cfg,
	}
}

// jobContentThumbnailURL resolves the linked content thumbnail for NATS payloads.
func (s *JobService) jobContentThumbnailURL(ctx context.Context, contentID uuid.UUID) string {
	if s.contentClient == nil || contentID == uuid.Nil {
		return ""
	}
	items, err := s.contentClient.BatchGetContentsByIDs(ctx, []string{contentID.String()})
	if err != nil {
		log.Printf("[job-content] thumbnail lookup content=%s: %v", contentID, err)
		return ""
	}
	item := items[contentID.String()]
	if item == nil || item.GetHeroMedia() == nil {
		return ""
	}
	return strings.TrimSpace(item.GetHeroMedia().GetThumbnailUrl())
}

// ==================== JOB CRUD ====================

// CreateJob creates a new job posting.
func (s *JobService) CreateJob(ctx context.Context, userID uuid.UUID, job *models.Job, reservationID string) (*models.Job, error) {
	job.PosterID = userID
	job.Status = models.JobStatusOpen

	if job.Currency == "" {
		job.Currency = s.cfg.Job.DefaultCurrency
	}
	if job.JobType == "" {
		job.JobType = models.JobTypeOnSite
	}
	if job.Urgency == "" {
		job.Urgency = models.JobUrgencyNormal
	}
	if !job.LocationLat.Valid || !job.LocationLng.Valid {
		return nil, errutil.ErrInvalidInput
	}
	if err := s.validateJobForWrite(job); err != nil {
		return nil, err
	}

	existingByContent, err := s.jobRepo.GetByContentID(ctx, job.ContentID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("check existing job by content: %v", err))
	}
	if existingByContent != nil {
		return nil, errutil.ErrAlreadyExists
	}

	todayUTC := time.Now().UTC().Truncate(24 * time.Hour)
	postedToday, err := s.jobRepo.CountPostedByPosterSince(ctx, userID, todayUTC)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("count jobs posted today: %v", err))
	}
	if s.cfg.Job.MaxJobsPerDay > 0 && postedToday >= int64(s.cfg.Job.MaxJobsPerDay) {
		return nil, errutil.ErrJobPostLimit
	}

	if reservationID != "" {
		if err := s.consumeJobPostReservation(ctx, userID, reservationID); err != nil {
			return nil, err
		}
	}
	tx, err := s.bidRepo.BeginTx(ctx)
	if err != nil {
		if reservationID != "" {
			s.restoreJobPostReservation(context.Background(), userID, reservationID)
		}
		return nil, errutil.WrapError(errutil.ErrInternal, "begin create job tx")
	}
	defer tx.Rollback()

	created, err := s.jobRepo.CreateTx(ctx, tx, job)
	if err != nil {
		if reservationID != "" {
			s.restoreJobPostReservation(context.Background(), userID, reservationID)
		}
		log.Printf(
			"[JobCreate] db create failed user=%s content=%s reservation_present=%t err=%v",
			userID,
			job.ContentID,
			reservationID != "",
			err,
		)
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("create job: %v", err))
	}
	if err := s.enqueueJobLifecycleOutboxTx(ctx, tx, created, nil, userID, natspkg.JobEventPayload{
		Event:    natspkg.EventCreated,
		PosterID: created.PosterID.String(),
		JobTitle: created.Title,
	}); err != nil {
		if reservationID != "" {
			s.restoreJobPostReservation(context.Background(), userID, reservationID)
		}
		return nil, errutil.WrapError(errutil.ErrInternal, "enqueue create job outbox")
	}
	if err := tx.Commit(); err != nil {
		if reservationID != "" {
			s.restoreJobPostReservation(context.Background(), userID, reservationID)
		}
		return nil, errutil.WrapError(errutil.ErrInternal, "commit create job tx")
	}

	log.Printf("[Job] Created job %s for content %s by user %s", created.ID, created.ContentID, userID)
	return created, nil
}

// GetJob retrieves a job by ID
func (s *JobService) GetJob(ctx context.Context, jobID uuid.UUID) (*models.Job, error) {
	job, err := s.jobRepo.GetByID(ctx, jobID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get job: %v", err))
	}
	if job == nil {
		return nil, errutil.ErrNotFound
	}
	return job, nil
}

// UpdateJob updates a job (only the poster can, only while OPEN)
func (s *JobService) UpdateJob(ctx context.Context, userID uuid.UUID, job *models.Job) (*models.Job, error) {
	existing, err := s.jobRepo.GetByID(ctx, job.ID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get job for update: %v", err))
	}
	if existing == nil {
		return nil, errutil.ErrNotFound
	}
	if existing.PosterID != userID {
		return nil, errutil.ErrNotJobPoster
	}
	if existing.Status != models.JobStatusOpen {
		return nil, errutil.ErrJobClosed
	}
	if err := s.validateJobForWrite(job); err != nil {
		return nil, err
	}

	tx, err := s.bidRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin update job tx")
	}
	defer tx.Rollback()

	updated, err := s.jobRepo.UpdateTx(ctx, tx, job)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("update job: %v", err))
	}
	if updated == nil {
		return nil, errutil.ErrJobClosed
	}
	if err := s.enqueueJobLifecycleOutboxTx(ctx, tx, updated, nil, userID, natspkg.JobEventPayload{
		Event:    natspkg.EventUpdated,
		PosterID: updated.PosterID.String(),
		JobTitle: updated.Title,
	}); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "enqueue update job outbox")
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit update job tx")
	}
	return updated, nil
}

// CancelJob cancels a job (only the poster can)
func (s *JobService) CancelJob(ctx context.Context, userID uuid.UUID, jobID uuid.UUID) error {
	job, err := s.jobRepo.GetByID(ctx, jobID)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get job for cancel: %v", err))
	}
	if job == nil {
		return errutil.ErrNotFound
	}
	if job.PosterID != userID {
		return errutil.ErrNotJobPoster
	}
	if job.Status != models.JobStatusOpen {
		return errutil.ErrJobClosed
	}

	tx, err := s.bidRepo.BeginTx(ctx)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "begin cancel job tx")
	}
	defer tx.Rollback()
	if err := s.jobRepo.UpdateStatusTx(ctx, tx, jobID, models.JobStatusCancelled); err != nil {
		return errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("cancel job: %v", err))
	}
	// Safety net: if an order exists in an inconsistent state, close it.
	if s.orderRepo != nil {
		if err := s.orderRepo.CloseByJobIDTx(ctx, tx, jobID, models.OrderStatusCancelledByPoster); err != nil {
			return errutil.WrapError(errutil.ErrInternal, "close order on cancel job")
		}
	}
	job.Status = models.JobStatusCancelled
	if err := s.enqueueJobLifecycleOutboxTx(ctx, tx, job, nil, userID, natspkg.JobEventPayload{
		Event:       natspkg.EventCancelled,
		PosterID:    job.PosterID.String(),
		JobTitle:    job.Title,
		CancelledBy: "poster",
	}); err != nil {
		return errutil.WrapError(errutil.ErrInternal, "enqueue cancel job outbox")
	}
	if err := tx.Commit(); err != nil {
		return errutil.WrapError(errutil.ErrInternal, "commit cancel job tx")
	}
	log.Printf("[Job] Cancelled job %s by user %s", jobID, userID)
	return nil
}

// ListMyPostedJobs lists jobs posted by the user
func (s *JobService) ListMyPostedJobs(ctx context.Context, userID uuid.UUID, status string, page, pageSize int) ([]*models.Job, int64, error) {
	jobs, total, err := s.jobRepo.ListByPosterID(ctx, userID, status, page, pageSize)
	if err != nil {
		return nil, 0, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("list posted jobs: %v", err))
	}
	return jobs, total, nil
}

// ExpireDueJobs marks open jobs with deadline < now as expired. Called periodically by the expiry cron.
// Returns the number of jobs expired. Bid quota is not refunded on expiry.
func (s *JobService) ExpireDueJobs(ctx context.Context) (int64, error) {
	n, err := s.jobRepo.ExpireJobsWithDeadlineBefore(ctx, time.Now())
	if err != nil {
		return 0, err
	}
	if n > 0 {
		log.Printf("[Job] Expired %d job(s) (deadline passed)", n)
	}
	return n, nil
}

// ==================== BIDDING ====================

// PlaceBid places a bid on an open job (with quota check)
func (s *JobService) PlaceBid(ctx context.Context, userID uuid.UUID, bid *models.Bid) (*models.Bid, *models.BidQuota, error) {
	if err := s.validateBidForWrite(bid); err != nil {
		return nil, nil, err
	}

	// 1. Validate the job exists and is open
	job, err := s.jobRepo.GetByID(ctx, bid.JobID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get job for bid: %v", err))
	}
	if job == nil {
		return nil, nil, errutil.ErrNotFound
	}
	if job.Status != models.JobStatusOpen {
		return nil, nil, errutil.ErrJobClosed
	}
	if err := s.ensureLinkedContentAvailable(ctx, job); err != nil {
		return nil, nil, err
	}

	// 2. Can't bid on own job
	if job.PosterID == userID {
		return nil, nil, errutil.ErrSelfBid
	}

	// 3. Check for duplicate bid
	exists, err := s.bidRepo.ExistsByJobAndBidder(ctx, bid.JobID, userID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("check existing bid: %v", err))
	}
	if exists {
		existingBid, getErr := s.bidRepo.GetByJobAndBidder(ctx, bid.JobID, userID)
		if getErr != nil {
			return nil, nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get existing bid: %v", getErr))
		}
		identityKey, identityErr := s.resolveQuotaIdentity(ctx, userID)
		if identityErr != nil {
			return nil, nil, identityErr
		}
		quota, quotaErr := s.quotaRepo.GetOrCreate(ctx, identityKey, s.cfg.Job.DefaultBidQuota)
		if quotaErr != nil {
			return nil, nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get quota: %v", quotaErr))
		}
		if existingBid != nil {
			return existingBid, quota, nil
		}
		return nil, nil, errutil.ErrAlreadyBid
	}

	// 4. Resolve quota identity key (phone first, fallback email)
	identityKey, err := s.resolveQuotaIdentity(ctx, userID)
	if err != nil {
		return nil, nil, err
	}

	// 5. Check quota
	quota, err := s.quotaRepo.GetOrCreate(ctx, identityKey, s.cfg.Job.DefaultBidQuota)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get quota: %v", err))
	}
	if quota.Remaining() <= 0 {
		return nil, nil, errutil.ErrQuotaExhausted
	}

	// 6. Atomic: increment quota + insert bid in transaction
	tx, err := s.bidRepo.BeginTx(ctx)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "begin tx")
	}
	defer tx.Rollback()

	if err := s.quotaRepo.IncrementUsedTx(ctx, tx, identityKey); err != nil {
		return nil, nil, errutil.ErrQuotaExhausted
	}

	bid.BidderID = userID
	bid.Status = models.BidStatusPending
	if bid.Currency == "" {
		bid.Currency = s.cfg.Job.DefaultCurrency
	}

	created, err := s.bidRepo.CreateTx(ctx, tx, bid)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("create bid: %v", err))
	}

	// Increment total_bid_count on job
	if _, err := tx.ExecContext(ctx, `UPDATE jobs SET total_bid_count = total_bid_count + 1 WHERE id = $1`, bid.JobID); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "increment bid count")
	}
	job.TotalBidCount++
	if err := s.enqueueJobLifecycleOutboxTx(ctx, tx, job, created, userID, natspkg.JobEventPayload{
		Event:    natspkg.EventBidPlaced,
		ActorID:  userID.String(),
		PosterID: job.PosterID.String(),
		BidderID: userID.String(),
		JobTitle: job.Title,
		Amount:   created.Amount,
	}); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue bid placed outbox")
	}

	if err := tx.Commit(); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "commit tx")
	}

	// Re-fetch updated quota for response
	updatedQuota, _ := s.quotaRepo.GetOrCreate(ctx, identityKey, s.cfg.Job.DefaultBidQuota)
	if updatedQuota == nil {
		updatedQuota = quota
		updatedQuota.UsedCount++
	}

	log.Printf("[Bid] User %s placed bid %s on job %s (amount=%d)", userID, created.ID, bid.JobID, bid.Amount)
	return created, updatedQuota, nil
}

// WithdrawBid withdraws a pending bid (refunds quota)
func (s *JobService) WithdrawBid(ctx context.Context, userID uuid.UUID, bidID uuid.UUID) (*models.BidQuota, error) {
	bid, err := s.bidRepo.GetByID(ctx, bidID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get bid: %v", err))
	}
	if bid == nil {
		return nil, errutil.ErrNotFound
	}
	if bid.BidderID != userID {
		return nil, errutil.ErrNotBidder
	}
	if bid.Status != models.BidStatusPending && bid.Status != models.BidStatusAccepted {
		return nil, errutil.ErrBidNotPending
	}
	job, err := s.jobRepo.GetByID(ctx, bid.JobID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get job: %v", err))
	}
	if job == nil {
		return nil, errutil.ErrNotFound
	}
	workflow, wfErr := s.workflowRepo.GetLatestActiveByBidID(ctx, bid.ID)
	if wfErr != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load workflow for withdrawn bid")
	}

	tx, err := s.bidRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin withdraw bid tx")
	}
	defer tx.Rollback()
	if err := s.bidRepo.UpdateStatusTx(ctx, tx, bidID, models.BidStatusWithdrawn); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("withdraw bid: %v", err))
	}
	if bid.Status == models.BidStatusAccepted {
		if err := s.jobRepo.DecrementAcceptedBidCountByTx(ctx, tx, bid.JobID, 1); err != nil {
			return nil, errutil.WrapError(errutil.ErrInternal, "decrement accepted bid count")
		}
	}
	if workflow != nil && !models.IsWorkflowTerminal(workflow.State) {
		next := *workflow
		next.State = models.WorkflowStateCancelledByWorker
		next.CancellationReason = makeNullString("Bid withdrawn")
		updated, updateErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, workflow.Version, &next)
		if updateErr != nil {
			return nil, errutil.WrapError(errutil.ErrInternal, "update workflow for withdrawn bid")
		}
		if updated == nil {
			return nil, errutil.ErrWorkflowVersionConflict
		}
		if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
			EventType: workflowEventTypeBidWithdrawn,
			ActorID:   userID,
			Workflow:  updated,
			Job:       job,
			Bid:       bid,
			Milestone: workflowMilestoneCard(updated, job, bid, "Bid withdrawn", "The bidder withdrew from this accepted bid path."),
			JobEvent: &natspkg.JobEventPayload{
				Event:    natspkg.EventBidWithdrawn,
				JobID:    bid.JobID.String(),
				BidID:    bid.ID.String(),
				ActorID:  userID.String(),
				BidderID: userID.String(),
				PosterID: job.PosterID.String(),
			},
		}); err != nil {
			return nil, errutil.WrapError(errutil.ErrInternal, "enqueue withdrawn workflow projection")
		}
	}
	if workflow == nil {
		if err := s.enqueueJobLifecycleOutboxTx(ctx, tx, job, bid, userID, natspkg.JobEventPayload{
			Event:    natspkg.EventBidWithdrawn,
			ActorID:  userID.String(),
			BidderID: userID.String(),
			PosterID: job.PosterID.String(),
		}); err != nil {
			return nil, errutil.WrapError(errutil.ErrInternal, "enqueue withdrawn bid outbox")
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit withdraw bid tx")
	}
	bid.Status = models.BidStatusWithdrawn

	// Resolve identity key for quota refund
	identityKey, err := s.resolveQuotaIdentity(ctx, userID)
	if err != nil {
		log.Printf("[Quota] WARNING: failed to resolve identity for quota refund (bid %s): %v", bidID, err)
	}

	if identityKey != "" {
		refundKey := fmt.Sprintf("bid_withdraw:%s", bid.ID)
		if err := s.refundQuotaWithRetry(ctx, refundKey, identityKey, bid.CreatedAt); err != nil {
			log.Printf("[Quota] WARNING: failed to refund quota for bid %s: %v", bidID, err)
		}
		s.invalidateQuotaCache(ctx, identityKey)
	}

	var quota *models.BidQuota
	if identityKey != "" {
		quota, _ = s.quotaRepo.GetOrCreate(ctx, identityKey, s.cfg.Job.DefaultBidQuota)
	}

	log.Printf("[Bid] User %s withdrew bid %s", userID, bidID)
	return quota, nil
}

// GetJobBids lists bids for a job (poster can see all; open bidding)
func (s *JobService) GetJobBids(ctx context.Context, jobID uuid.UUID, status string, page, pageSize int) ([]*models.Bid, int64, error) {
	bids, total, err := s.bidRepo.ListByJobID(ctx, jobID, status, page, pageSize)
	if err != nil {
		return nil, 0, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("list job bids: %v", err))
	}
	return bids, total, nil
}

// GetMyBids lists bids placed by the user
func (s *JobService) GetMyBids(ctx context.Context, userID uuid.UUID, status string, page, pageSize int) ([]*models.Bid, int64, error) {
	bids, total, err := s.bidRepo.ListByBidderID(ctx, userID, status, page, pageSize)
	if err != nil {
		return nil, 0, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("list my bids: %v", err))
	}
	return bids, total, nil
}

// ==================== ACCEPT / REJECT ====================

// AcceptBid accepts a bid (poster only, job must be OPEN).
// Creates or reuses the direct conversation, stores conversation_id on the bid,
// and seeds the workflow instance that drives cards, milestones, ribbon items, and notifications.
func (s *JobService) AcceptBid(ctx context.Context, userID uuid.UUID, bidID uuid.UUID) (*models.Bid, error) {
	bid, err := s.bidRepo.GetByID(ctx, bidID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get bid")
	}
	if bid == nil {
		return nil, errutil.ErrNotFound
	}
	job, err := s.jobRepo.GetByID(ctx, bid.JobID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get job")
	}
	if job == nil {
		return nil, errutil.ErrNotFound
	}
	if job.PosterID != userID {
		return nil, errutil.ErrNotJobPoster
	}
	if job.Status != models.JobStatusOpen {
		return nil, errutil.ErrJobClosed
	}
	if err := s.ensureLinkedContentAvailable(ctx, job); err != nil {
		return nil, err
	}
	// Idempotent: repeated accept on an already accepted bid should return success.
	if bid.Status == models.BidStatusAccepted {
		return bid, nil
	}
	if bid.Status != models.BidStatusPending {
		return nil, errutil.ErrBidNotPending
	}

	// 1. Create (or get) chat conversation between poster and bidder.
	conversationID, err := s.chatClient.GetOrCreateConversation(ctx, userID.String(), bid.BidderID.String(), job.ID.String())
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrUnavailable, fmt.Sprintf("create conversation for accepted bid: %v", err))
	}
	convUUID, err := uuid.Parse(strings.TrimSpace(conversationID))
	if err != nil || convUUID == uuid.Nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "accepted bid conversation id is invalid")
	}

	tx, err := s.bidRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin tx")
	}
	defer tx.Rollback()

	// 2. Update bid status to accepted and persist conversation_id atomically.
	if err := s.bidRepo.SetConversationIDTx(ctx, tx, bidID, convUUID); err != nil {
		if err == sql.ErrNoRows {
			return nil, errutil.ErrBidNotPending
		}
		return nil, errutil.WrapError(errutil.ErrInternal, "accept bid with conversation")
	}
	bid.ConversationID = uuid.NullUUID{UUID: convUUID, Valid: true}

	// 3. Increment accepted_bid_count in the same transaction.
	if err := s.jobRepo.IncrementAcceptedBidCountTx(ctx, tx, job.ID); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "increment accepted bid count")
	}
	workflow, err := s.ensureAcceptedWorkflowTx(ctx, tx, job, bid)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "create accepted workflow")
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeBidAccepted,
		ActorID:   userID,
		Workflow:  workflow,
		Job:       job,
		Bid:       bid,
		Milestone: workflowMilestoneCard(workflow, job, bid, "Bid accepted", "This bid was accepted and now has its own workflow in chat."),
		JobEvent: &natspkg.JobEventPayload{
			Event:          natspkg.EventBidAccepted,
			JobID:          job.ID.String(),
			BidID:          bid.ID.String(),
			ConversationID: convUUID.String(),
			ActorID:        userID.String(),
			PosterID:       job.PosterID.String(),
			BidderID:       bid.BidderID.String(),
			JobTitle:       job.Title,
		},
	}); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "enqueue accepted workflow projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit accept bid tx")
	}

	bid.Status = models.BidStatusAccepted
	log.Printf("[Bid] Poster %s accepted bid %s on job %s (conversation=%s)", userID, bidID, job.ID, conversationID)
	return bid, nil
}

// RejectBid rejects a bid (poster only, refunds quota to bidder)
func (s *JobService) RejectBid(ctx context.Context, userID uuid.UUID, bidID uuid.UUID) error {
	bid, err := s.bidRepo.GetByID(ctx, bidID)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "get bid")
	}
	if bid == nil {
		return errutil.ErrNotFound
	}

	job, err := s.jobRepo.GetByID(ctx, bid.JobID)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "get job")
	}
	if job == nil {
		return errutil.ErrNotFound
	}
	if job.PosterID != userID {
		return errutil.ErrNotJobPoster
	}
	if bid.Status != models.BidStatusPending && bid.Status != models.BidStatusAccepted {
		return errutil.ErrBidNotPending
	}
	workflow, wfErr := s.workflowRepo.GetLatestActiveByBidID(ctx, bid.ID)
	if wfErr != nil {
		return errutil.WrapError(errutil.ErrInternal, "load workflow for rejected bid")
	}

	tx, err := s.bidRepo.BeginTx(ctx)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "begin reject bid tx")
	}
	defer tx.Rollback()
	if err := s.bidRepo.UpdateStatusTx(ctx, tx, bidID, models.BidStatusRejected); err != nil {
		if err == sql.ErrNoRows {
			return errutil.ErrBidNotPending
		}
		return errutil.WrapError(errutil.ErrInternal, "reject bid")
	}
	if bid.Status == models.BidStatusAccepted {
		if err := s.jobRepo.DecrementAcceptedBidCountByTx(ctx, tx, job.ID, 1); err != nil {
			return errutil.WrapError(errutil.ErrInternal, "decrement accepted bid count")
		}
	}
	if workflow != nil && !models.IsWorkflowTerminal(workflow.State) {
		next := *workflow
		next.State = models.WorkflowStateCancelledByPoster
		next.CancellationReason = makeNullString("Bid rejected")
		updated, updateErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, workflow.Version, &next)
		if updateErr != nil {
			return errutil.WrapError(errutil.ErrInternal, "update workflow after bid rejection")
		}
		if updated == nil {
			return errutil.ErrWorkflowVersionConflict
		}
		if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
			EventType: workflowEventTypeBidRejected,
			ActorID:   userID,
			Workflow:  updated,
			Job:       job,
			Bid:       bid,
			Milestone: workflowMilestoneCard(updated, job, bid, "Bid rejected", "The poster rejected this accepted bid path."),
			JobEvent: &natspkg.JobEventPayload{
				Event:         natspkg.EventBidRejected,
				JobID:         job.ID.String(),
				BidID:         bid.ID.String(),
				ActorID:       userID.String(),
				PosterID:      job.PosterID.String(),
				BidderID:      bid.BidderID.String(),
				JobTitle:      job.Title,
				QuotaRefunded: true,
			},
		}); err != nil {
			return errutil.WrapError(errutil.ErrInternal, "enqueue rejected workflow projection")
		}
	}
	if workflow == nil {
		if err := s.enqueueJobLifecycleOutboxTx(ctx, tx, job, bid, userID, natspkg.JobEventPayload{
			Event:         natspkg.EventBidRejected,
			ActorID:       userID.String(),
			PosterID:      job.PosterID.String(),
			BidderID:      bid.BidderID.String(),
			JobTitle:      job.Title,
			QuotaRefunded: true,
		}); err != nil {
			return errutil.WrapError(errutil.ErrInternal, "enqueue rejected bid outbox")
		}
	}
	if err := tx.Commit(); err != nil {
		return errutil.WrapError(errutil.ErrInternal, "commit reject bid tx")
	}
	bid.Status = models.BidStatusRejected

	// Refund quota to the bidder — resolve canonical quota identity.
	identityKey, err := s.resolveQuotaIdentity(ctx, bid.BidderID)
	if err != nil {
		log.Printf("[Quota] WARNING: failed to resolve bidder identity for quota refund (bid %s): %v", bidID, err)
	}
	if identityKey != "" {
		refundKey := fmt.Sprintf("bid_reject:%s", bid.ID)
		if err := s.refundQuotaWithRetry(ctx, refundKey, identityKey, bid.CreatedAt); err != nil {
			log.Printf("[Quota] WARNING: failed to refund quota for rejected bid %s: %v", bidID, err)
		}
		s.invalidateQuotaCache(ctx, identityKey)
	}

	log.Printf("[Bid] Poster %s rejected bid %s", userID, bidID)
	return nil
}

// ==================== HIRING ====================

// HireBidder hires a specific bidder (poster only, auto-rejects all other bids)
func (s *JobService) HireBidder(ctx context.Context, userID uuid.UUID, bidID uuid.UUID) (*models.Job, *models.Bid, error) {
	bid, err := s.bidRepo.GetByID(ctx, bidID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "get bid")
	}
	if bid == nil {
		return nil, nil, errutil.ErrNotFound
	}
	job, err := s.jobRepo.GetByID(ctx, bid.JobID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "get job")
	}
	if job == nil {
		return nil, nil, errutil.ErrNotFound
	}
	if job.PosterID != userID {
		return nil, nil, errutil.ErrNotJobPoster
	}
	// Idempotent: if this exact bid is already hired for this job, return current state.
	if job.Status == models.JobStatusHired && job.HiredBidID.Valid && job.HiredBidID.UUID == bidID {
		bid.Status = models.BidStatusHired
		return job, bid, nil
	}
	if job.Status != models.JobStatusOpen {
		return nil, nil, errutil.ErrJobClosed
	}
	if err := s.ensureLinkedContentAvailable(ctx, job); err != nil {
		return nil, nil, err
	}
	if bid.Status != models.BidStatusAccepted {
		return nil, nil, errutil.ErrBidNotAccepted
	}

	otherBidsByID := map[uuid.UUID]*models.Bid{}
	if s.workflowRepo != nil {
		if workflows, listErr := s.workflowRepo.ListActiveByJobID(ctx, job.ID); listErr == nil {
			otherBidIDs := make([]uuid.UUID, 0, len(workflows))
			for _, workflow := range workflows {
				if workflow == nil || workflow.ID == uuid.Nil || workflow.BidID == bid.ID {
					continue
				}
				otherBidIDs = append(otherBidIDs, workflow.BidID)
			}
			if len(otherBidIDs) > 0 {
				if loaded, batchErr := s.bidRepo.BatchGetByIDs(ctx, otherBidIDs); batchErr == nil {
					otherBidsByID = loaded
				}
			}
		}
	}

	tx, err := s.bidRepo.BeginTx(ctx)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "begin tx")
	}
	defer tx.Rollback()

	// 1. Set bid as hired
	if err := s.bidRepo.SetHiredTx(ctx, tx, bidID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil, errutil.ErrBidNotAccepted
		}
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "set bid hired")
	}
	if !bid.ConversationID.Valid {
		return nil, nil, errutil.WrapError(errutil.ErrInvalidInput, "accepted bid is missing conversation_id")
	}

	// 2. Set job as hired and snapshot accepted price from hired bid amount.
	if err := s.jobRepo.SetHiredTx(ctx, tx, job.ID, bidID, bid.BidderID, bid.Amount); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil, errutil.ErrJobClosed
		}
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "set job hired")
	}

	// 3. Auto-reject all other pending/accepted bids.
	rejected, err := s.bidRepo.RejectAllPendingAndAcceptedTx(ctx, tx, job.ID, bidID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "auto-reject bids")
	}
	acceptedDemotions := acceptedDemotionsCount(rejected, true)
	if err := s.jobRepo.DecrementAcceptedBidCountByTx(ctx, tx, job.ID, acceptedDemotions); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "decrement accepted bid count")
	}
	estimated := int64(0)
	if job.EstimatedPrice.Valid {
		estimated = job.EstimatedPrice.Int64
	}
	order, err := s.orderRepo.UpsertActiveByJobTx(ctx, tx, &models.JobOrder{
		JobID:          job.ID,
		PosterID:       job.PosterID,
		WorkerID:       bid.BidderID,
		HiredBidID:     bid.ID,
		EstimatedPrice: estimated,
		AcceptedPrice:  bid.Amount,
		Currency:       bid.Currency,
		Status:         models.OrderStatusActive,
	})
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "upsert order")
	}

	workflow, wfErr := s.ensureAcceptedWorkflowTx(ctx, tx, job, bid)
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
	superseded, err := s.workflowRepo.SupersedeOtherAcceptedByJobTx(ctx, tx, job.ID, updatedWorkflow.ID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "supersede other accepted workflows")
	}
	rejectedIDs := make([]string, 0, len(rejected))
	for _, r := range rejected {
		rejectedIDs = append(rejectedIDs, r.BidderID.String())
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeWorkerHired,
		ActorID:   userID,
		Workflow:  updatedWorkflow,
		Job:       job,
		Bid:       bid,
		Milestone: workflowMilestoneCard(updatedWorkflow, job, bid, "Worker hired", "The poster hired this bidder for the job."),
		JobEvent: &natspkg.JobEventPayload{
			Event:             natspkg.EventHired,
			JobID:             job.ID.String(),
			BidID:             bid.ID.String(),
			ConversationID:    bid.ConversationID.UUID.String(),
			PosterID:          job.PosterID.String(),
			HiredUserID:       bid.BidderID.String(),
			JobTitle:          job.Title,
			RejectedBidderIDs: rejectedIDs,
		},
	}); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue hired workflow projection")
	}
	for _, other := range superseded {
		if other == nil {
			continue
		}
		otherBid := otherBidsByID[other.BidID]
		if otherBid == nil {
			continue
		}
		if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
			EventType: workflowEventTypeWorkflowSuperseded,
			ActorID:   userID,
			Workflow:  other,
			Job:       job,
			Bid:       otherBid,
			Milestone: workflowMilestoneCard(other, job, otherBid, "Position closed", "Another accepted bid path was hired for this job."),
		}); err != nil {
			return nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue superseded workflow projection")
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "commit hire bidder tx")
	}

	log.Printf("[Job] Auto-rejected %d bids for job %s", len(rejected), job.ID)
	// Refund rejected bidder quotas using one batched user lookup.
	go s.refundRejectedBidderQuotas(context.Background(), rejected)

	bid.Status = models.BidStatusHired
	job.Status = models.JobStatusHired
	job.HiredBidID = uuid.NullUUID{UUID: bidID, Valid: true}
	job.HiredUserID = uuid.NullUUID{UUID: bid.BidderID, Valid: true}
	job.AcceptedPrice = sql.NullInt64{Int64: bid.Amount, Valid: true}
	_ = order

	log.Printf("[Job] Poster %s hired bidder %s (bid %s) for job %s", userID, bid.BidderID, bidID, job.ID)
	return job, bid, nil
}

// refundRejectedBidderQuotas refunds quota for rejected bids using a single batch user lookup.
func (s *JobService) refundRejectedBidderQuotas(ctx context.Context, rejected []models.RejectedBidInfo) {
	if len(rejected) == 0 {
		return
	}
	userIDs := make([]uuid.UUID, 0, len(rejected))
	for _, r := range rejected {
		userIDs = append(userIDs, r.BidderID)
	}
	users, err := s.userClient.BatchGetUsers(ctx, userIDs)
	if err != nil {
		log.Printf("[Quota] WARNING: batch user lookup for rejected bids failed: %v", err)
		// Fallback to per-bid flow to avoid dropping refunds.
		for _, r := range rejected {
			s.refundBidderQuota(ctx, r)
		}
		return
	}
	for _, r := range rejected {
		u := users[r.BidderID]
		identityKey, identityErr := client.QuotaIdentityFromUser(u)
		if identityErr != nil {
			log.Printf("[Quota] WARNING: missing quota identity for bidder %s while refunding bid %s", r.BidderID, r.ID)
			continue
		}
		refundKey := fmt.Sprintf("auto_reject:%s", r.ID)
		if err := s.refundQuotaWithRetry(ctx, refundKey, identityKey, r.CreatedAt); err != nil {
			log.Printf("[Quota] WARNING: failed to refund quota for bid %s: %v", r.ID, err)
			continue
		}
		s.invalidateQuotaCache(ctx, identityKey)
	}
}

// refundBidderQuota looks up a rejected bidder's quota identity and refunds their quota.
// Runs in background goroutine — failures are logged but non-fatal.
func (s *JobService) refundBidderQuota(ctx context.Context, info models.RejectedBidInfo) {
	identityKey, err := s.resolveQuotaIdentity(ctx, info.BidderID)
	if err != nil {
		log.Printf("[Quota] WARNING: failed to resolve identity for bid %s (bidder %s): %v", info.ID, info.BidderID, err)
		return
	}
	refundKey := fmt.Sprintf("auto_reject:%s", info.ID)
	if err := s.refundQuotaWithRetry(ctx, refundKey, identityKey, info.CreatedAt); err != nil {
		log.Printf("[Quota] WARNING: failed to refund quota for bid %s: %v", info.ID, err)
		return
	}
	s.invalidateQuotaCache(ctx, identityKey)
	log.Printf("[Quota] Refunded quota for bid %s (bidder %s, identity %s)", info.ID, info.BidderID, identityKey)
}

// CompleteJob marks a job as completed (poster or hired worker)
func (s *JobService) CompleteJob(ctx context.Context, userID uuid.UUID, jobID uuid.UUID) (*models.Job, error) {
	job, err := s.jobRepo.GetByID(ctx, jobID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get job")
	}
	if job == nil {
		return nil, errutil.ErrNotFound
	}
	if job.Status != models.JobStatusHired {
		return nil, errutil.ErrJobNotHired
	}
	if err := s.ensureLinkedContentAvailable(ctx, job); err != nil {
		return nil, err
	}
	// Only poster or hired worker can complete
	if job.PosterID != userID && (!job.HiredUserID.Valid || job.HiredUserID.UUID != userID) {
		return nil, errutil.ErrNotParticipant
	}
	order, conversationID, _, err := s.loadOrderAndConversation(ctx, job)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load order")
	}
	if job.HiredUserID.Valid && job.HiredUserID.UUID == userID && order.HappyCode.Valid && strings.TrimSpace(order.HappyCode.String) != "" {
		return nil, errutil.ErrHappyCodeRequired
	}
	return s.completeJobAndEmit(ctx, userID, job, order, conversationID)
}

// CancelHiring cancels a hire (poster only, with optional reopen)
func (s *JobService) CancelHiring(ctx context.Context, userID uuid.UUID, jobID uuid.UUID, reason string, reopenJob bool) (*models.Job, bool, error) {
	workflow, err := s.workflowRepo.GetActiveHiredByJobID(ctx, jobID)
	if err != nil {
		return nil, false, errutil.WrapError(errutil.ErrInternal, "load active workflow")
	}
	if workflow == nil {
		return nil, false, errutil.ErrNotFound
	}
	return s.cancelHiringForWorkflowAction(ctx, userID, workflow.ID, jobID, workflow.Version, reason, reopenJob)
}

// WorkerCancelAfterHire lets the hired worker back out after being hired. Job reopens (OPEN), worker gets +1
// cancellation record, and their bid quota is refunded (bid set to WITHDRAWN).
func (s *JobService) WorkerCancelAfterHire(ctx context.Context, userID uuid.UUID, jobID uuid.UUID, reason string) (*models.Job, error) {
	workflow, err := s.workflowRepo.GetActiveHiredByJobID(ctx, jobID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load active workflow")
	}
	if workflow == nil {
		return nil, errutil.ErrNotFound
	}
	return s.workerCancelAfterHireForWorkflowAction(ctx, userID, workflow.ID, jobID, workflow.Version, reason)
}

func (s *JobService) cancelHiringForWorkflowAction(ctx context.Context, userID, workflowID, jobID uuid.UUID, expectedVersion int64, reason string, reopenJob bool) (*models.Job, bool, error) {
	workflow, job, bid, _, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, jobID, uuid.Nil, expectedVersion)
	if err != nil {
		return nil, false, err
	}
	if job.Status != models.JobStatusHired {
		return nil, false, errutil.ErrJobNotHired
	}
	if workflow.PosterID != userID || job.PosterID != userID {
		return nil, false, errutil.ErrNotJobPoster
	}
	if workflow.State != models.WorkflowStateAwaitingWorkerStart &&
		workflow.State != models.WorkflowStateAwaitingStartApproval {
		return nil, false, errutil.ErrInvalidWorkflowTransition
	}

	newStatus := models.JobStatusCancelled
	if reopenJob {
		newStatus = models.JobStatusOpen
	}

	tx, err := s.bidRepo.BeginTx(ctx)
	if err != nil {
		return nil, false, errutil.WrapError(errutil.ErrInternal, "begin cancel hiring tx")
	}
	defer tx.Rollback()
	if bid != nil {
		if err := s.bidRepo.UpdateStatusTx(ctx, tx, bid.ID, models.BidStatusRejected); err != nil {
			return nil, false, errutil.WrapError(errutil.ErrInternal, "reset hired bid status")
		}
	}
	if err := s.jobRepo.ClearHiredWithStatusTx(ctx, tx, jobID, newStatus); err != nil {
		return nil, false, errutil.WrapError(errutil.ErrInternal, "clear job hired")
	}
	if s.orderRepo != nil {
		if err := s.orderRepo.CloseByJobIDTx(ctx, tx, jobID, models.OrderStatusCancelledByPoster); err != nil {
			return nil, false, errutil.WrapError(errutil.ErrInternal, "close order for poster cancel")
		}
	}
	record := &models.CancellationRecord{
		JobID:  jobID,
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

	job.Status = newStatus
	job.HiredBidID = uuid.NullUUID{}
	job.HiredUserID = uuid.NullUUID{}
	job.AcceptedPrice = sql.NullInt64{}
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
		Job:       job,
		Bid:       bid,
		Milestone: workflowMilestoneCard(updatedWorkflow, job, bid, "Workflow cancelled", "The poster cancelled this hire attempt."),
		JobEvent: &natspkg.JobEventPayload{
			Event:          natspkg.EventCancelled,
			JobID:          job.ID.String(),
			BidID:          workflow.BidID.String(),
			ConversationID: workflow.ConversationID.String(),
			PosterID:       job.PosterID.String(),
			WorkerID:       workerID,
			JobTitle:       job.Title,
			CancelledBy:    "poster",
		},
	}); err != nil {
		return nil, false, errutil.WrapError(errutil.ErrInternal, "enqueue poster cancellation projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, false, errutil.WrapError(errutil.ErrInternal, "commit cancel hiring tx")
	}
	log.Printf("[Job] Poster %s cancelled hiring on job %s (reopen=%v workflow=%s)", userID, jobID, reopenJob, workflowID)
	return job, reopenJob, nil
}

func (s *JobService) workerCancelAfterHireForWorkflowAction(ctx context.Context, userID, workflowID, jobID uuid.UUID, expectedVersion int64, reason string) (*models.Job, error) {
	workflow, job, bid, _, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, jobID, uuid.Nil, expectedVersion)
	if err != nil {
		return nil, err
	}
	if job.Status != models.JobStatusHired {
		return nil, errutil.ErrJobNotHired
	}
	if workflow.WorkerID != userID || !job.HiredUserID.Valid || job.HiredUserID.UUID != userID {
		return nil, errutil.ErrNotHiredWorker
	}
	if workflow.State != models.WorkflowStateAwaitingWorkerStart &&
		workflow.State != models.WorkflowStateAwaitingStartApproval {
		return nil, errutil.ErrInvalidWorkflowTransition
	}

	record := &models.CancellationRecord{
		JobID:  jobID,
		UserID: userID,
		Role:   models.RaterRoleWorker,
	}
	if reason != "" {
		record.Reason = sql.NullString{String: reason, Valid: true}
	}
	tx, err := s.bidRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin worker cancel tx")
	}
	defer tx.Rollback()
	if _, err := s.cancellationRepo.CreateTx(ctx, tx, record); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "create worker cancellation record")
	}
	if err := s.bidRepo.UpdateStatusTx(ctx, tx, bid.ID, models.BidStatusWithdrawn); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "update bid status")
	}

	if err := s.jobRepo.ClearHiredTx(ctx, tx, jobID); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "clear job hired")
	}
	if s.orderRepo != nil {
		if err := s.orderRepo.CloseByJobIDTx(ctx, tx, jobID, models.OrderStatusCancelledByWorker); err != nil {
			return nil, errutil.WrapError(errutil.ErrInternal, "close order for worker cancel")
		}
	}

	job.Status = models.JobStatusOpen
	job.HiredBidID = uuid.NullUUID{}
	job.HiredUserID = uuid.NullUUID{}
	job.AcceptedPrice = sql.NullInt64{}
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
		Job:       job,
		Bid:       bid,
		Milestone: workflowMilestoneCard(updatedWorkflow, job, bid, "Workflow cancelled", "The worker backed out before the job started."),
		JobEvent: &natspkg.JobEventPayload{
			Event:          natspkg.EventCancelled,
			JobID:          jobID.String(),
			BidID:          bid.ID.String(),
			ConversationID: workflow.ConversationID.String(),
			PosterID:       job.PosterID.String(),
			WorkerID:       userID.String(),
			JobTitle:       job.Title,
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
		log.Printf("[Quota] WARNING: failed to resolve worker identity for quota refund (job %s): %v", jobID, err)
	} else if identityKey != "" {
		refundKey := fmt.Sprintf("worker_cancel:%s", bid.ID)
		if err := s.refundQuotaWithRetry(ctx, refundKey, identityKey, bid.CreatedAt); err != nil {
			log.Printf("[Quota] WARNING: failed to refund quota for worker cancel (job %s): %v", jobID, err)
		}
		s.invalidateQuotaCache(ctx, identityKey)
	}
	log.Printf("[Job] Worker %s cancelled after hire on job %s; workflow=%s job reopened", userID, jobID, workflowID)
	return job, nil
}

// HandleVideoDeleted applies lifecycle policy when a linked video is deleted.
func (s *JobService) HandleVideoDeleted(ctx context.Context, contentID, actorID uuid.UUID) error {
	job, err := s.jobRepo.GetByContentID(ctx, contentID)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "get job by content")
	}
	if job == nil {
		return nil
	}

	switch job.Status {
	case models.JobStatusCompleted, models.JobStatusCancelled, models.JobStatusExpired:
		log.Printf("[Lifecycle] video.deleted keeps historical job=%s status=%s content=%s", job.ID, job.Status, contentID)
		return nil
	case models.JobStatusOpen:
		tx, err := s.bidRepo.BeginTx(ctx)
		if err != nil {
			return errutil.WrapError(errutil.ErrInternal, "begin delete-open tx")
		}
		defer tx.Rollback()
		var rejected []models.RejectedBidInfo
		if err := tx.SelectContext(ctx, &rejected, `WITH to_reject AS (
			SELECT id, bidder_id, created_at, status
			FROM bids
			WHERE job_id = $1 AND status IN ('pending', 'accepted')
			FOR UPDATE
		)
		UPDATE bids b
		SET status = 'rejected'
		FROM to_reject t
		WHERE b.id = t.id
		RETURNING t.id, t.bidder_id, t.created_at, t.status`, job.ID); err != nil {
			return errutil.WrapError(errutil.ErrInternal, "reject bids on video delete")
		}
		acceptedDemotions := acceptedDemotionsCount(rejected, false)
		if _, err := tx.ExecContext(ctx, `UPDATE jobs SET status = 'cancelled', accepted_bid_count = GREATEST(0, accepted_bid_count - $2), cancelled_at = NOW() WHERE id = $1 AND status = 'open'`, job.ID, acceptedDemotions); err != nil {
			return errutil.WrapError(errutil.ErrInternal, "cancel open job on video delete")
		}
		if _, err := tx.ExecContext(ctx, `UPDATE job_orders SET status = $2, closed_at = NOW(), updated_at = NOW() WHERE job_id = $1 AND status = $3`, job.ID, models.OrderStatusCancelledByPoster, models.OrderStatusActive); err != nil {
			return errutil.WrapError(errutil.ErrInternal, "close order on video delete")
		}
		if err := tx.Commit(); err != nil {
			return errutil.WrapError(errutil.ErrInternal, "commit delete-open tx")
		}
		go s.refundRejectedBidderQuotas(context.Background(), rejected)
	case models.JobStatusHired:
		tx, err := s.bidRepo.BeginTx(ctx)
		if err != nil {
			return errutil.WrapError(errutil.ErrInternal, "begin delete-hired tx")
		}
		defer tx.Rollback()
		// Non-hired bids are refunded; hired bid is transitioned out of hired without refund.
		var rejected []models.RejectedBidInfo
		if err := tx.SelectContext(ctx, &rejected, `WITH to_reject AS (
			SELECT id, bidder_id, created_at, status
			FROM bids
			WHERE job_id = $1 AND status IN ('pending', 'accepted')
			FOR UPDATE
		)
		UPDATE bids b
		SET status = 'rejected'
		FROM to_reject t
		WHERE b.id = t.id
		RETURNING t.id, t.bidder_id, t.created_at, t.status`, job.ID); err != nil {
			return errutil.WrapError(errutil.ErrInternal, "reject non-hired bids on delete")
		}
		if job.HiredBidID.Valid {
			if _, err := tx.ExecContext(ctx, `UPDATE bids SET status = 'rejected' WHERE id = $1 AND status = 'hired'`, job.HiredBidID.UUID); err != nil {
				return errutil.WrapError(errutil.ErrInternal, "clear hired bid on delete")
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE jobs SET status = 'cancelled', hired_bid_id = NULL, hired_user_id = NULL, accepted_price = NULL, accepted_bid_count = 0, cancelled_at = NOW() WHERE id = $1 AND status = 'hired'`, job.ID); err != nil {
			return errutil.WrapError(errutil.ErrInternal, "cancel hired job on delete")
		}
		if _, err := tx.ExecContext(ctx, `UPDATE job_orders SET status = $2, closed_at = NOW(), updated_at = NOW() WHERE job_id = $1 AND status = $3`, job.ID, models.OrderStatusCancelledByPoster, models.OrderStatusActive); err != nil {
			return errutil.WrapError(errutil.ErrInternal, "close active order on delete")
		}
		if err := tx.Commit(); err != nil {
			return errutil.WrapError(errutil.ErrInternal, "commit delete-hired tx")
		}
		go s.refundRejectedBidderQuotas(context.Background(), rejected)
	default:
		return nil
	}

	log.Printf("[Lifecycle] handled video.deleted job=%s content=%s status_before=%s actor=%s", job.ID, contentID, job.Status, actorID)
	return nil
}

// ==================== QUOTA ====================

// GetMyBidQuota returns the current user's bid quota
func (s *JobService) GetMyBidQuota(ctx context.Context, userID uuid.UUID) (*models.BidQuota, error) {
	identityKey, err := s.resolveQuotaIdentity(ctx, userID)
	if err != nil {
		return nil, err
	}

	quota, err := s.quotaRepo.GetOrCreate(ctx, identityKey, s.cfg.Job.DefaultBidQuota)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get quota")
	}
	return quota, nil
}

// ==================== DISCOVERY ====================

// SearchJobs searches for open jobs.
func (s *JobService) SearchJobs(ctx context.Context, query string, tags []string, jobType, urgency string, estimatedPriceMin, estimatedPriceMax int64, page, pageSize int) ([]*models.Job, int64, error) {
	if estimatedPriceMin > 0 && estimatedPriceMax > 0 && estimatedPriceMin > estimatedPriceMax {
		return nil, 0, errutil.ErrInvalidInput
	}
	return s.jobRepo.SearchJobs(ctx, query, tags, jobType, urgency, estimatedPriceMin, estimatedPriceMax, page, pageSize)
}

// GetNearbyJobs finds nearby open jobs
func (s *JobService) GetNearbyJobs(ctx context.Context, lat, lng, radiusKm float64, page, pageSize int) ([]*models.Job, int64, error) {
	if !validLatitude(lat) || !validLongitude(lng) || radiusKm <= 0 || radiusKm > maxServiceRadiusKm {
		return nil, 0, errutil.ErrInvalidInput
	}
	return s.jobRepo.GetNearbyJobs(ctx, lat, lng, radiusKm, page, pageSize)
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

func (s *JobService) reviewUploadSessionKey(uploadID string) string {
	return fmt.Sprintf("%s:review_upload_session:%s", s.cfg.Redis.KeyPrefix, uploadID)
}

// InitiateReviewMediaUpload creates a presigned URL in review/* prefixes.
func (s *JobService) InitiateReviewMediaUpload(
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
func (s *JobService) ConfirmReviewMediaUpload(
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

// SubmitRating creates a new rating for a completed job.
func (s *JobService) SubmitRating(
	ctx context.Context, userID uuid.UUID, jobID uuid.UUID,
	score int, reviewText string, photoURLs, videoURLs []string,
) (*models.Rating, error) {
	start := time.Now()
	if score < 1 || score > 5 {
		return nil, errutil.ErrInvalidScore
	}
	reviewText = strings.TrimSpace(reviewText)
	if len(reviewText) > s.cfg.Job.ReviewMaxTextLength {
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

	job, err := s.jobRepo.GetByID(ctx, jobID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get job")
	}
	if job == nil {
		return nil, errutil.ErrNotFound
	}
	if job.Status != models.JobStatusCompleted {
		return nil, errutil.ErrJobNotCompleted
	}

	// Determine rater role and rated user
	var raterRole string
	var ratedUserID uuid.UUID
	if job.PosterID == userID {
		raterRole = models.RaterRolePoster
		if !job.HiredUserID.Valid {
			return nil, errutil.ErrNotParticipant
		}
		ratedUserID = job.HiredUserID.UUID
	} else if job.HiredUserID.Valid && job.HiredUserID.UUID == userID {
		raterRole = models.RaterRoleWorker
		ratedUserID = job.PosterID
	} else {
		return nil, errutil.ErrNotParticipant
	}

	// Prevent duplicate rating
	exists, err := s.ratingRepo.ExistsByJobAndRater(ctx, jobID, userID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "check existing rating")
	}
	if exists {
		return nil, errutil.ErrAlreadyRated
	}

	rating := &models.Rating{
		JobID:       jobID,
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

	workflow, err := s.workflowRepo.GetLatestByJobID(ctx, jobID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load latest workflow")
	}
	if workflow == nil {
		return nil, errutil.ErrNotFound
	}
	bid, err := s.bidRepo.GetByID(ctx, workflow.BidID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load workflow bid")
	}
	if bid == nil {
		return nil, errutil.ErrNotFound
	}

	tx, err := s.bidRepo.BeginTx(ctx)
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
		Job:       job,
		Bid:       bid,
		Milestone: workflowMilestoneCard(updatedWorkflow, job, bid, "Review submitted", "A review was submitted for this job."),
	}); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "enqueue rating projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit rating tx")
	}

	log.Printf(
		"[Rating] user=%s role=%s rated_user=%s job=%s score=%d photos=%d videos=%d elapsed_ms=%d",
		userID, raterRole, ratedUserID, jobID, score, len(photoURLs), len(videoURLs), time.Since(start).Milliseconds(),
	)
	return created, nil
}

// GetJobRatings returns all ratings for a specific job.
func (s *JobService) GetJobRatings(ctx context.Context, jobID uuid.UUID) ([]*models.Rating, error) {
	ratings, _, err := s.ratingRepo.GetByJobIDPaginated(ctx, jobID, 1, defaultReviewPageSize)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get job ratings")
	}
	return ratings, nil
}

// GetJobRatingsPaginated returns paginated ratings for a job.
func (s *JobService) GetJobRatingsPaginated(
	ctx context.Context,
	jobID uuid.UUID,
	page int,
	pageSize int,
) ([]*models.Rating, int64, error) {
	ratings, total, err := s.ratingRepo.GetByJobIDPaginated(ctx, jobID, page, pageSize)
	if err != nil {
		return nil, 0, errutil.WrapError(errutil.ErrInternal, "get job ratings")
	}
	return ratings, total, nil
}

// GetUserRatings returns paginated ratings received by a user.
func (s *JobService) GetUserRatings(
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
func (s *JobService) GetUserRatingSummary(ctx context.Context, targetUserID uuid.UUID) (*models.UserRatingSummary, error) {
	summary, err := s.ratingRepo.GetUserRatingSummary(ctx, targetUserID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get user rating summary")
	}
	return summary, nil
}

// ==================== INTERNAL ====================

// GetJobByContentID retrieves a job by content ID (internal).
func (s *JobService) GetJobByContentID(ctx context.Context, contentID uuid.UUID) (*models.Job, error) {
	job, err := s.jobRepo.GetByContentID(ctx, contentID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get job by content id")
	}
	if job == nil {
		return nil, errutil.ErrNotFound
	}
	return job, nil
}

// BatchGetJobsByContentIDs retrieves jobs by multiple content IDs (internal).
func (s *JobService) BatchGetJobsByContentIDs(ctx context.Context, contentIDs []uuid.UUID) (map[uuid.UUID]*models.Job, error) {
	return s.jobRepo.BatchGetByContentIDs(ctx, contentIDs)
}

func (s *JobService) CanArchiveContent(ctx context.Context, contentID, actorID uuid.UUID) (bool, string, string, error) {
	job, err := s.jobRepo.GetByContentID(ctx, contentID)
	if err != nil {
		return false, "", "", errutil.WrapError(errutil.ErrInternal, "get job by content id")
	}
	if job == nil {
		return true, "ok", "content can be archived", nil
	}
	if job.PosterID != actorID {
		return false, "not_owner", "only the poster can archive this job post", nil
	}
	active, err := s.workflowRepo.ListActiveByJobID(ctx, job.ID)
	if err != nil {
		return false, "", "", errutil.WrapError(errutil.ErrInternal, "list active workflows")
	}
	for _, workflow := range active {
		switch workflow.State {
		case models.WorkflowStateAwaitingHire:
			continue
		default:
			return false, "active_workflow", "cannot archive a job post after hire or while work is active", nil
		}
	}
	if job.Status == models.JobStatusHired || job.Status == models.JobStatusCompleted {
		return false, "job_terminal_locked", "cannot archive a hired or completed job post", nil
	}
	return true, "ok", "content can be archived", nil
}

func (s *JobService) CanBlockUsers(ctx context.Context, blockerID, blockedID uuid.UUID) (bool, string, string, error) {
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
		return false, "active_order", "cannot block while an active hired job exists between these users", nil
	}
	return true, "ok", "users can be blocked", nil
}

func (s *JobService) syncJobContentProjectionByJobID(ctx context.Context, jobID uuid.UUID) error {
	if s.contentClient == nil || jobID == uuid.Nil {
		return nil
	}
	job, err := s.jobRepo.GetByID(ctx, jobID)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "get job for content sync")
	}
	if job == nil {
		return nil
	}

	req := &contentv1.AttachJobExtensionRequest{
		ContentId: job.ContentID.String(),
		Job: &contentv1.JobExtensionSummary{
			JobId:          job.ID.String(),
			Title:          job.Title,
			Currency:       job.Currency,
			EstimatedPrice: nullableInt64(job.EstimatedPrice),
			AcceptedPrice:  nullableInt64(job.AcceptedPrice),
			JobStatus:      job.Status,
			BidCount:       int32(job.TotalBidCount),
			Urgency:        job.Urgency,
			LocationName:   nullableString(job.LocationName),
		},
	}
	if err := s.contentClient.AttachJobExtension(ctx, req); err != nil {
		return errutil.WrapError(errutil.ErrUnavailable, "attach job extension")
	}
	return nil
}

// BatchGetJobsByJobIDs retrieves jobs by multiple job IDs (internal, for GetJobDoneFeed)
func (s *JobService) BatchGetJobsByJobIDs(ctx context.Context, jobIDs []uuid.UUID) (map[uuid.UUID]*models.Job, error) {
	return s.jobRepo.BatchGetByJobIDs(ctx, jobIDs)
}

func (s *JobService) ensureLinkedContentAvailable(ctx context.Context, job *models.Job) error {
	if s.contentClient == nil || job == nil || job.ContentID == uuid.Nil {
		return nil
	}
	items, err := s.contentClient.BatchGetContentsByIDs(ctx, []string{job.ContentID.String()})
	if err != nil {
		return errutil.WrapError(errutil.ErrUnavailable, "verify linked content")
	}
	if items[job.ContentID.String()] == nil {
		return errutil.ErrNotFound
	}
	return nil
}

func acceptedDemotionsCount(rejected []models.RejectedBidInfo, includeSelected bool) int {
	out := 0
	if includeSelected {
		out = 1
	}
	for _, r := range rejected {
		if r.Status == models.BidStatusAccepted {
			out++
		}
	}
	return out
}

// BatchGetBidStatesByBidder retrieves bid IDs by job for a bidder (internal).
func (s *JobService) BatchGetBidStatesByBidder(ctx context.Context, jobIDs []uuid.UUID, bidderID uuid.UUID) (map[uuid.UUID]uuid.UUID, error) {
	return s.bidRepo.BatchGetBidIDByJobsAndBidder(ctx, jobIDs, bidderID)
}

// GetJobOrder fetches the order/contract row for a job.
func (s *JobService) GetJobOrder(ctx context.Context, jobID uuid.UUID) (*models.JobOrder, error) {
	if s.orderRepo == nil {
		return nil, errutil.ErrUnavailable
	}
	order, err := s.orderRepo.GetByJobID(ctx, jobID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get job order")
	}
	if order == nil {
		return nil, errutil.ErrNotFound
	}
	return order, nil
}

// GetJobOrderForUser fetches a job order and enforces participant access.
func (s *JobService) GetJobOrderForUser(ctx context.Context, userID, jobID uuid.UUID) (*models.JobOrder, error) {
	order, err := s.GetJobOrder(ctx, jobID)
	if err != nil {
		return nil, err
	}
	if order.PosterID != userID && order.WorkerID != userID {
		return nil, errutil.ErrNotParticipant
	}
	return order, nil
}

// ListMyOrders fetches orders where user is poster or worker.
func (s *JobService) ListMyOrders(ctx context.Context, userID uuid.UUID, status string, page, pageSize int) ([]*models.JobOrder, int64, error) {
	if s.orderRepo == nil {
		return nil, 0, errutil.ErrUnavailable
	}
	return s.orderRepo.ListByUser(ctx, userID, status, page, pageSize)
}

// ChatJobRibbonEntry holds data for one job ribbon item in chat (one per job).
type ChatJobRibbonEntry struct {
	JobID         string
	BidID         string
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
	statusLabelJobHiringPending = "Job Hiring Pending"
	statusLabelJobStartPending  = "Job start pending"
	statusLabelJobInProgress    = "Job in progress"
	statusLabelJobCompleted     = "Job Completed"
	maxTruncatedDescLen         = 45
)

// ListActiveJobsForConversation returns ribbon items for active workflow instances in a conversation.
// One entry per workflow instance. User must be poster or bidder for each returned workflow.
func (s *JobService) ListActiveJobsForConversation(ctx context.Context, userID uuid.UUID, conversationID uuid.UUID) ([]*ChatJobRibbonEntry, error) {
	items, err := s.ListWorkflowItemsForConversation(ctx, userID, conversationID)
	if err != nil {
		return nil, err
	}
	out := make([]*ChatJobRibbonEntry, 0, len(items))
	for _, item := range items {
		if item == nil {
			continue
		}
		entry := &ChatJobRibbonEntry{
			JobID:         item.GetJobId(),
			BidID:         item.GetBidId(),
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
			IsPoster:      item.GetViewerRole() == jobv1.JobWorkflowViewerRole_JOB_WORKFLOW_VIEWER_ROLE_POSTER,
		}
		if primary := item.GetPrimaryAction(); primary != nil {
			switch primary.GetActionType() {
			case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_HIRE:
				entry.CanHire = true
			case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_START_JOB:
				entry.CanStart = true
			case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_REQUEST_COMPLETION:
				entry.CanMarkDone = true
			case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_CANCEL_AND_REOPEN,
				jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_CANCEL_JOB:
				entry.CanCancel = true
			}
		}
		for _, action := range item.GetSecondaryActions() {
			switch action.GetActionType() {
			case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_REJECT:
				entry.CanReject = true
			case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_START_JOB:
				entry.CanStart = true
			case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_REQUEST_COMPLETION:
				entry.CanMarkDone = true
			case jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_CANCEL_AND_REOPEN,
				jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_CANCEL_JOB,
				jobv1.JobWorkflowActionType_JOB_WORKFLOW_ACTION_TYPE_BACK_OUT:
				entry.CanCancel = true
			}
		}
		out = append(out, entry)
	}
	return out, nil
}

// ==================== HELPERS ====================

func (s *JobService) invalidateQuotaCache(ctx context.Context, identityKey string) {
	if s.redisClient == nil {
		return
	}
	key := fmt.Sprintf("%s:quota:%s", s.cfg.Redis.KeyPrefix, identityKey)
	s.redisClient.Del(ctx, key)
}

func (s *JobService) refundQuotaWithRetry(ctx context.Context, refundKey, identityKey string, consumedAt time.Time) error {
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

func (s *JobService) resolveQuotaIdentity(ctx context.Context, userID uuid.UUID) (string, error) {
	identityKey, err := s.userClient.GetQuotaIdentity(ctx, userID)
	if err != nil {
		return "", errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("resolve quota identity: %v", err))
	}
	return identityKey, nil
}

func (s *JobService) normalizeAndValidateReviewMediaURLs(urls []string, isPhoto bool) ([]string, error) {
	maxAllowed := s.cfg.Job.ReviewMaxVideos
	typePrefix := "review/videos/"
	if isPhoto {
		maxAllowed = s.cfg.Job.ReviewMaxPhotos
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

func (s *JobService) enforceReviewRateLimit(ctx context.Context, userID uuid.UUID) error {
	limit := s.cfg.Job.ReviewRateLimitPerHour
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

func (s *JobService) validateJobForWrite(job *models.Job) error {
	job.Title = strings.TrimSpace(job.Title)
	if job.Title == "" || len(job.Title) > maxJobTitleLength {
		return errutil.ErrInvalidInput
	}
	if !isValidJobType(job.JobType) || !isValidJobUrgency(job.Urgency) {
		return errutil.ErrInvalidInput
	}
	job.Currency = strings.ToUpper(strings.TrimSpace(job.Currency))
	if job.Currency == "" {
		job.Currency = s.cfg.Job.DefaultCurrency
	}
	if job.Currency != "INR" {
		return errutil.ErrInvalidInput
	}
	if job.Description.Valid {
		job.Description.String = strings.TrimSpace(job.Description.String)
		if len(job.Description.String) > maxJobDescriptionLength {
			return errutil.ErrInvalidInput
		}
	}
	if job.EstimatedDuration.Valid {
		job.EstimatedDuration.String = strings.TrimSpace(job.EstimatedDuration.String)
		if len(job.EstimatedDuration.String) > maxEstimatedDurationLength {
			return errutil.ErrInvalidInput
		}
	}
	if len(job.Tags) > maxJobTags {
		return errutil.ErrInvalidInput
	}
	normalizedTags := make(models.StringArray, 0, len(job.Tags))
	for _, t := range job.Tags {
		tag := strings.TrimSpace(t)
		if tag == "" || len(tag) > maxTagLength {
			return errutil.ErrInvalidInput
		}
		normalizedTags = append(normalizedTags, tag)
	}
	job.Tags = normalizedTags
	if !job.EstimatedPrice.Valid || job.EstimatedPrice.Int64 <= 0 {
		return errutil.ErrInvalidInput
	}
	if job.AcceptedPrice.Valid && job.AcceptedPrice.Int64 <= 0 {
		return errutil.ErrInvalidInput
	}
	if job.LocationLat.Valid != job.LocationLng.Valid {
		return errutil.ErrInvalidInput
	}
	if job.LocationLat.Valid && !validLatitude(job.LocationLat.Float64) {
		return errutil.ErrInvalidInput
	}
	if job.LocationLng.Valid && !validLongitude(job.LocationLng.Float64) {
		return errutil.ErrInvalidInput
	}
	if job.ServiceRadiusKm.Valid && (job.ServiceRadiusKm.Float64 <= 0 || job.ServiceRadiusKm.Float64 > maxServiceRadiusKm) {
		return errutil.ErrInvalidInput
	}
	now := time.Now().UTC()
	if job.Deadline.Valid {
		job.Deadline.Time = job.Deadline.Time.UTC()
		if !job.Deadline.Time.After(now) {
			return errutil.ErrInvalidInput
		}
	}
	if job.JobStartBy.Valid {
		job.JobStartBy.Time = job.JobStartBy.Time.UTC()
	}
	if job.JobEndBy.Valid {
		job.JobEndBy.Time = job.JobEndBy.Time.UTC()
	}
	if job.JobStartBy.Valid && job.JobEndBy.Valid && job.JobStartBy.Time.After(job.JobEndBy.Time) {
		return errutil.ErrInvalidInput
	}
	if job.Deadline.Valid && job.JobStartBy.Valid && job.Deadline.Time.After(job.JobStartBy.Time) {
		return errutil.ErrInvalidInput
	}
	return nil
}

func (s *JobService) validateBidForWrite(bid *models.Bid) error {
	if bid.Amount <= 0 {
		return errutil.ErrInvalidInput
	}
	bid.Currency = strings.ToUpper(strings.TrimSpace(bid.Currency))
	if bid.Currency == "" {
		bid.Currency = s.cfg.Job.DefaultCurrency
	}
	if bid.Currency != "INR" {
		return errutil.ErrInvalidInput
	}
	if bid.Pitch.Valid {
		bid.Pitch.String = strings.TrimSpace(bid.Pitch.String)
		if len(bid.Pitch.String) > maxBidPitchLength {
			return errutil.ErrInvalidInput
		}
	}
	if bid.StartDate.Valid {
		bid.StartDate.Time = bid.StartDate.Time.UTC()
	}
	if bid.CompletionDate.Valid {
		bid.CompletionDate.Time = bid.CompletionDate.Time.UTC()
	}
	if bid.StartDate.Valid && bid.CompletionDate.Valid && bid.StartDate.Time.After(bid.CompletionDate.Time) {
		return errutil.ErrInvalidInput
	}
	return nil
}

func isValidJobType(t string) bool {
	switch t {
	case models.JobTypeOnSite, models.JobTypeRemote, models.JobTypeHybrid:
		return true
	default:
		return false
	}
}

func isValidJobUrgency(u string) bool {
	switch u {
	case models.JobUrgencyNormal, models.JobUrgencyUrgent, models.JobUrgencyFlexible:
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
