package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-job-service/internal/client"
	"git.xsenth.com/neosenth/vihi-job-service/internal/config"
	"git.xsenth.com/neosenth/vihi-job-service/internal/models"
	"git.xsenth.com/neosenth/vihi-job-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-job-service/pkg/errutil"
	"git.xsenth.com/neosenth/vihi-job-service/pkg/kafka"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// JobService coordinates business logic for all job operations
type JobService struct {
	jobRepo          *repository.JobRepository
	bidRepo          *repository.BidRepository
	quotaRepo        *repository.QuotaRepository
	ratingRepo       *repository.RatingRepository
	smartMsgRepo     *repository.SmartMessageRepository
	cancellationRepo *repository.CancellationRepository
	userClient       *client.UserClient
	chatClient       *client.ChatClient
	redisClient      *redis.Client
	jobProducer      *kafka.Producer
	cfg              *config.Config
}

// NewJobService creates a new job service
func NewJobService(
	jobRepo *repository.JobRepository,
	bidRepo *repository.BidRepository,
	quotaRepo *repository.QuotaRepository,
	ratingRepo *repository.RatingRepository,
	smartMsgRepo *repository.SmartMessageRepository,
	cancellationRepo *repository.CancellationRepository,
	userClient *client.UserClient,
	chatClient *client.ChatClient,
	redisClient *redis.Client,
	jobProducer *kafka.Producer,
	cfg *config.Config,
) *JobService {
	return &JobService{
		jobRepo:          jobRepo,
		bidRepo:          bidRepo,
		quotaRepo:        quotaRepo,
		ratingRepo:       ratingRepo,
		smartMsgRepo:     smartMsgRepo,
		cancellationRepo: cancellationRepo,
		userClient:       userClient,
		chatClient:       chatClient,
		redisClient:      redisClient,
		jobProducer:      jobProducer,
		cfg:              cfg,
	}
}

// publishJobEvent sends a job event to Kafka (best-effort, non-blocking)
func (s *JobService) publishJobEvent(ctx context.Context, payload kafka.JobEventPayload) {
	if s.jobProducer == nil {
		return
	}
	go func() {
		bg := context.Background()
		s.jobProducer.Publish(bg, payload)
	}()
}

// ==================== JOB CRUD ====================

// CreateJob creates a new job posting
func (s *JobService) CreateJob(ctx context.Context, userID uuid.UUID, job *models.Job) (*models.Job, error) {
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

	created, err := s.jobRepo.Create(ctx, job)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("create job: %v", err))
	}

	log.Printf("[Job] Created job %s for video %s by user %s", created.ID, created.VideoID, userID)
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

	updated, err := s.jobRepo.Update(ctx, job)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("update job: %v", err))
	}
	if updated == nil {
		return nil, errutil.ErrJobClosed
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

	if err := s.jobRepo.UpdateStatus(ctx, jobID, models.JobStatusCancelled); err != nil {
		return errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("cancel job: %v", err))
	}

	s.publishJobEvent(ctx, kafka.JobEventPayload{
		Event:       kafka.EventCancelled,
		JobID:       job.ID.String(),
		PosterID:    job.PosterID.String(),
		JobTitle:    job.Title,
		CancelledBy: "poster",
	})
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
		return nil, nil, errutil.ErrAlreadyBid
	}

	// 4. Fetch phone number from user service for quota tracking
	phoneNumber, err := s.userClient.GetUserPhone(ctx, userID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get user phone: %v", err))
	}
	if phoneNumber == "" {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "user has no phone number for bid quota")
	}

	// 5. Check quota
	quota, err := s.quotaRepo.GetOrCreate(ctx, phoneNumber, s.cfg.Job.DefaultBidQuota)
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

	if err := s.quotaRepo.IncrementUsedTx(ctx, tx, phoneNumber); err != nil {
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

	if err := tx.Commit(); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "commit tx")
	}

	// Re-fetch updated quota for response
	updatedQuota, _ := s.quotaRepo.GetOrCreate(ctx, phoneNumber, s.cfg.Job.DefaultBidQuota)
	if updatedQuota == nil {
		updatedQuota = quota
		updatedQuota.UsedCount++
	}

	log.Printf("[Bid] User %s placed bid %s on job %s (amount=%d)", userID, created.ID, bid.JobID, bid.Amount)
	s.publishJobEvent(ctx, kafka.JobEventPayload{
		Event:    kafka.EventBidPlaced,
		JobID:    job.ID.String(),
		PosterID: job.PosterID.String(),
		BidderID: userID.String(),
		JobTitle: job.Title,
		Amount:   created.Amount,
	})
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

	if err := s.bidRepo.UpdateStatus(ctx, bidID, models.BidStatusWithdrawn); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("withdraw bid: %v", err))
	}

	// Fetch phone for quota refund
	phoneNumber, err := s.userClient.GetUserPhone(ctx, userID)
	if err != nil {
		log.Printf("[Quota] WARNING: failed to get phone for quota refund (bid %s): %v", bidID, err)
	}

	if phoneNumber != "" {
		if err := s.quotaRepo.DecrementUsed(ctx, phoneNumber, bid.CreatedAt); err != nil {
			log.Printf("[Quota] WARNING: failed to refund quota for bid %s: %v", bidID, err)
		}
		s.invalidateQuotaCache(ctx, phoneNumber)
	}

	var quota *models.BidQuota
	if phoneNumber != "" {
		quota, _ = s.quotaRepo.GetOrCreate(ctx, phoneNumber, s.cfg.Job.DefaultBidQuota)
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
// Creates a chat conversation between poster and bidder, sets conversation_id on bid,
// and persists a JOB_CARD smart message.
func (s *JobService) AcceptBid(ctx context.Context, userID uuid.UUID, bidID uuid.UUID) (*models.Bid, error) {
	bid, err := s.bidRepo.GetByID(ctx, bidID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get bid")
	}
	if bid == nil {
		return nil, errutil.ErrNotFound
	}
	if bid.Status != models.BidStatusPending {
		return nil, errutil.ErrBidNotPending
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

	// 1. Create (or get) chat conversation between poster and bidder (tag with job_id when creating)
	conversationID, err := s.chatClient.GetOrCreateConversation(ctx, userID.String(), bid.BidderID.String(), job.ID.String())
	if err != nil {
		log.Printf("[Bid] WARNING: failed to create conversation for bid %s: %v", bidID, err)
		// Continue — conversation creation failure is non-fatal for the bid acceptance
	}

	// 2. Update bid status to accepted + set conversation_id
	if conversationID != "" {
		convUUID, parseErr := uuid.Parse(conversationID)
		if parseErr != nil {
			log.Printf("[Bid] WARNING: invalid conversation ID %q: %v", conversationID, parseErr)
		} else {
			if err := s.bidRepo.SetConversationID(ctx, bidID, convUUID); err != nil {
				log.Printf("[Bid] WARNING: failed to set conversation_id on bid %s: %v", bidID, err)
			}
			bid.ConversationID = uuid.NullUUID{UUID: convUUID, Valid: true}
		}
	} else {
		// fallback: just update status without conversation_id
		if err := s.bidRepo.UpdateStatus(ctx, bidID, models.BidStatusAccepted); err != nil {
			return nil, errutil.WrapError(errutil.ErrInternal, "accept bid")
		}
	}

	// 3. Increment accepted_bid_count
	if err := s.jobRepo.IncrementAcceptedBidCount(ctx, job.ID); err != nil {
		log.Printf("[Job] WARNING: failed to increment accepted_bid_count for job %s: %v", job.ID, err)
	}

	// 4. Persist JOB_CARD smart message
	if conversationID != "" {
		s.createJobCardSmartMessage(ctx, job, bid, conversationID, userID)
	}

	bid.Status = models.BidStatusAccepted
	log.Printf("[Bid] Poster %s accepted bid %s on job %s (conversation=%s)", userID, bidID, job.ID, conversationID)
	s.publishJobEvent(ctx, kafka.JobEventPayload{
		Event:    kafka.EventBidAccepted,
		JobID:    job.ID.String(),
		PosterID: job.PosterID.String(),
		BidderID: bid.BidderID.String(),
		JobTitle: job.Title,
	})
	return bid, nil
}

// createJobCardSmartMessage persists a JOB_CARD smart message and sends it into the chat.
func (s *JobService) createJobCardSmartMessage(ctx context.Context, job *models.Job, bid *models.Bid, conversationID string, senderID uuid.UUID) {
	// Build payload
	payload := map[string]interface{}{
		"job_id":     job.ID.String(),
		"job_title":  job.Title,
		"job_type":   job.JobType,
		"budget_min": job.BudgetMin,
		"budget_max": job.BudgetMax,
		"currency":   job.Currency,
		"bid_amount": bid.Amount,
	}
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		log.Printf("[SmartMsg] WARNING: failed to marshal JOB_CARD payload: %v", err)
		return
	}

	convUUID, _ := uuid.Parse(conversationID)

	// Send smart message into the chat (MESSAGE_TYPE_SMART so clients can render job card)
	chatContent := fmt.Sprintf("📋 Job Card: %s — Bid ₹%d", job.Title, bid.Amount)
	chatMsgID, err := s.chatClient.SendSmartMessage(ctx, conversationID, senderID.String(), models.SmartMessageTypeJobCard, string(payloadBytes), job.ID.String())
	if err != nil {
		log.Printf("[SmartMsg] WARNING: failed to send JOB_CARD smart message: %v", err)
	}
	// Fallback: send as text if smart message fails (e.g. chat service not yet updated)
	if chatMsgID == "" {
		chatMsgID, _ = s.chatClient.SendTextMessage(ctx, conversationID, senderID.String(), chatContent)
	}

	var chatMsgUUID uuid.NullUUID
	if chatMsgID != "" {
		if parsed, parseErr := uuid.Parse(chatMsgID); parseErr == nil {
			chatMsgUUID = uuid.NullUUID{UUID: parsed, Valid: true}
		}
	}

	smartMsg := &models.SmartMessage{
		JobID:          job.ID,
		ConversationID: convUUID,
		ChatMessageID:  chatMsgUUID,
		Type:           models.SmartMessageTypeJobCard,
		SenderID:       senderID,
		Payload:        models.JSONB(payloadBytes),
		Status:         sql.NullString{String: models.SmartMessageStatusPending, Valid: true},
	}

	if _, err := s.smartMsgRepo.Create(ctx, smartMsg); err != nil {
		log.Printf("[SmartMsg] WARNING: failed to persist JOB_CARD smart message: %v", err)
	}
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

	if err := s.bidRepo.UpdateStatus(ctx, bidID, models.BidStatusRejected); err != nil {
		return errutil.WrapError(errutil.ErrInternal, "reject bid")
	}

	// Refund quota to the bidder — look up bidder's phone from user service
	phoneNumber, err := s.userClient.GetUserPhone(ctx, bid.BidderID)
	if err != nil {
		log.Printf("[Quota] WARNING: failed to get bidder phone for quota refund (bid %s): %v", bidID, err)
	}
	if phoneNumber != "" {
		if err := s.quotaRepo.DecrementUsed(ctx, phoneNumber, bid.CreatedAt); err != nil {
			log.Printf("[Quota] WARNING: failed to refund quota for rejected bid %s: %v", bidID, err)
		}
		s.invalidateQuotaCache(ctx, phoneNumber)
	}

	log.Printf("[Bid] Poster %s rejected bid %s", userID, bidID)
	s.publishJobEvent(ctx, kafka.JobEventPayload{
		Event:         kafka.EventBidRejected,
		JobID:         job.ID.String(),
		PosterID:      job.PosterID.String(),
		BidderID:      bid.BidderID.String(),
		JobTitle:      job.Title,
		QuotaRefunded: true,
	})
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
	if bid.Status != models.BidStatusAccepted {
		return nil, nil, errutil.ErrBidNotAccepted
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
	if job.Status != models.JobStatusOpen {
		return nil, nil, errutil.ErrJobClosed
	}

	// 1. Set bid as hired
	if err := s.bidRepo.SetHired(ctx, bidID); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "set bid hired")
	}

	// 2. Set job as hired
	if err := s.jobRepo.SetHired(ctx, job.ID, bidID, bid.BidderID); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "set job hired")
	}

	// 3. Auto-reject all other pending/accepted bids + refund their quotas
	rejected, err := s.bidRepo.RejectAllPendingAndAccepted(ctx, job.ID, bidID)
	if err != nil {
		log.Printf("[Job] WARNING: failed to auto-reject bids for job %s: %v", job.ID, err)
	} else {
		log.Printf("[Job] Auto-rejected %d bids for job %s", len(rejected), job.ID)
		// Refund quota for each rejected bidder
		for _, r := range rejected {
			go s.refundBidderQuota(context.Background(), r)
		}
	}

	bid.Status = models.BidStatusHired
	job.Status = models.JobStatusHired
	job.HiredBidID = uuid.NullUUID{UUID: bidID, Valid: true}
	job.HiredUserID = uuid.NullUUID{UUID: bid.BidderID, Valid: true}

	// 4. Send HIRE_CONFIRMATION smart message to the hired conversation
	if bid.ConversationID.Valid {
		s.sendHireConfirmationSmartMessage(ctx, job, bid, userID)
	}

	rejectedIDs := make([]string, 0, len(rejected))
	for _, r := range rejected {
		rejectedIDs = append(rejectedIDs, r.BidderID.String())
	}
	s.publishJobEvent(ctx, kafka.JobEventPayload{
		Event:             kafka.EventHired,
		JobID:             job.ID.String(),
		PosterID:          job.PosterID.String(),
		HiredUserID:       bid.BidderID.String(),
		JobTitle:          job.Title,
		RejectedBidderIDs: rejectedIDs,
	})

	log.Printf("[Job] Poster %s hired bidder %s (bid %s) for job %s", userID, bid.BidderID, bidID, job.ID)
	return job, bid, nil
}

// sendHireConfirmationSmartMessage sends HIRE_CONFIRMATION to the hired bid's conversation and persists the smart message.
func (s *JobService) sendHireConfirmationSmartMessage(ctx context.Context, job *models.Job, bid *models.Bid, senderID uuid.UUID) {
	conversationID := bid.ConversationID.UUID.String()
	payload := map[string]interface{}{
		"job_id":        job.ID.String(),
		"job_title":     job.Title,
		"bid_id":        bid.ID.String(),
		"hired_user_id": bid.BidderID.String(),
		"amount":        bid.Amount,
		"currency":      bid.Currency,
	}
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		log.Printf("[SmartMsg] WARNING: failed to marshal HIRE_CONFIRMATION payload: %v", err)
		return
	}

	chatMsgID, err := s.chatClient.SendSmartMessage(ctx, conversationID, senderID.String(), models.SmartMessageTypeHireConfirmation, string(payloadBytes), job.ID.String())
	if err != nil {
		log.Printf("[SmartMsg] WARNING: failed to send HIRE_CONFIRMATION: %v", err)
		return
	}

	var chatMsgUUID uuid.NullUUID
	if chatMsgID != "" {
		if parsed, parseErr := uuid.Parse(chatMsgID); parseErr == nil {
			chatMsgUUID = uuid.NullUUID{UUID: parsed, Valid: true}
		}
	}
	smartMsg := &models.SmartMessage{
		JobID:          job.ID,
		ConversationID: bid.ConversationID.UUID,
		ChatMessageID:  chatMsgUUID,
		Type:           models.SmartMessageTypeHireConfirmation,
		SenderID:       senderID,
		Payload:        models.JSONB(payloadBytes),
		Status:         sql.NullString{String: models.SmartMessageStatusPending, Valid: true},
	}
	if _, err := s.smartMsgRepo.Create(ctx, smartMsg); err != nil {
		log.Printf("[SmartMsg] WARNING: failed to persist HIRE_CONFIRMATION: %v", err)
	}
}

// refundBidderQuota looks up a rejected bidder's phone and refunds their quota.
// Runs in background goroutine — failures are logged but non-fatal.
func (s *JobService) refundBidderQuota(ctx context.Context, info models.RejectedBidInfo) {
	phoneNumber, err := s.userClient.GetUserPhone(ctx, info.BidderID)
	if err != nil {
		log.Printf("[Quota] WARNING: failed to get phone for bid %s (bidder %s): %v", info.ID, info.BidderID, err)
		return
	}
	if phoneNumber == "" {
		log.Printf("[Quota] WARNING: empty phone for bidder %s, skipping refund", info.BidderID)
		return
	}

	if err := s.quotaRepo.DecrementUsed(ctx, phoneNumber, info.CreatedAt); err != nil {
		log.Printf("[Quota] WARNING: failed to refund quota for bid %s: %v", info.ID, err)
		return
	}
	s.invalidateQuotaCache(ctx, phoneNumber)
	log.Printf("[Quota] Refunded quota for bid %s (bidder %s, phone %s)", info.ID, info.BidderID, phoneNumber)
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
	// Only poster or hired worker can complete
	if job.PosterID != userID && (!job.HiredUserID.Valid || job.HiredUserID.UUID != userID) {
		return nil, errutil.ErrNotParticipant
	}

	if err := s.jobRepo.UpdateStatus(ctx, jobID, models.JobStatusCompleted); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "complete job")
	}

	job.Status = models.JobStatusCompleted
	job.CompletedAt = sql.NullTime{Time: time.Now(), Valid: true}

	workerID := ""
	if job.HiredUserID.Valid {
		workerID = job.HiredUserID.UUID.String()
	}
	s.publishJobEvent(ctx, kafka.JobEventPayload{
		Event:    kafka.EventCompleted,
		JobID:    job.ID.String(),
		PosterID: job.PosterID.String(),
		WorkerID: workerID,
		JobTitle: job.Title,
	})

	log.Printf("[Job] Job %s completed by user %s", jobID, userID)
	return job, nil
}

// CancelHiring cancels a hire (poster only, with optional reopen)
func (s *JobService) CancelHiring(ctx context.Context, userID uuid.UUID, jobID uuid.UUID, reason string, reopenJob bool) (*models.Job, bool, error) {
	job, err := s.jobRepo.GetByID(ctx, jobID)
	if err != nil {
		return nil, false, errutil.WrapError(errutil.ErrInternal, "get job")
	}
	if job == nil {
		return nil, false, errutil.ErrNotFound
	}
	if job.Status != models.JobStatusHired {
		return nil, false, errutil.ErrJobNotHired
	}
	// Only poster can cancel hiring
	if job.PosterID != userID {
		return nil, false, errutil.ErrNotJobPoster
	}

	newStatus := models.JobStatusCancelled
	if reopenJob {
		newStatus = models.JobStatusOpen
	}

	if err := s.jobRepo.UpdateStatus(ctx, jobID, newStatus); err != nil {
		return nil, false, errutil.WrapError(errutil.ErrInternal, "cancel hiring")
	}

	// Record cancellation penalty for the poster (Phase 6: penalty system)
	record := &models.CancellationRecord{
		JobID:  jobID,
		UserID: userID,
		Role:   models.RaterRolePoster,
	}
	if reason != "" {
		record.Reason = sql.NullString{String: reason, Valid: true}
	}
	if _, err := s.cancellationRepo.Create(ctx, record); err != nil {
		log.Printf("[Job] WARNING: failed to record cancellation for job %s: %v", jobID, err)
	}

	workerID := ""
	if job.HiredUserID.Valid {
		workerID = job.HiredUserID.UUID.String()
	}
	s.publishJobEvent(ctx, kafka.JobEventPayload{
		Event:       kafka.EventCancelled,
		JobID:       job.ID.String(),
		PosterID:    job.PosterID.String(),
		WorkerID:    workerID,
		JobTitle:    job.Title,
		CancelledBy: "poster",
	})

	job.Status = newStatus
	log.Printf("[Job] Poster %s cancelled hiring on job %s (reopen=%v)", userID, jobID, reopenJob)
	return job, reopenJob, nil
}

// WorkerCancelAfterHire lets the hired worker back out after being hired. Job reopens (OPEN), worker gets +1
// cancellation record, and their bid quota is refunded (bid set to WITHDRAWN).
func (s *JobService) WorkerCancelAfterHire(ctx context.Context, userID uuid.UUID, jobID uuid.UUID, reason string) (*models.Job, error) {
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
	if !job.HiredUserID.Valid || job.HiredUserID.UUID != userID {
		return nil, errutil.ErrNotHiredWorker
	}

	bidID := job.HiredBidID.UUID
	bid, err := s.bidRepo.GetByID(ctx, bidID)
	if err != nil || bid == nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get hired bid")
	}

	// 1. Record cancellation penalty for the worker
	record := &models.CancellationRecord{
		JobID:  jobID,
		UserID: userID,
		Role:   models.RaterRoleWorker,
	}
	if reason != "" {
		record.Reason = sql.NullString{String: reason, Valid: true}
	}
	if _, err := s.cancellationRepo.Create(ctx, record); err != nil {
		log.Printf("[Job] WARNING: failed to record worker cancellation for job %s: %v", jobID, err)
	}

	// 2. Set bid to WITHDRAWN and refund quota
	if err := s.bidRepo.UpdateStatus(ctx, bidID, models.BidStatusWithdrawn); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "update bid status")
	}
	phoneNumber, err := s.userClient.GetUserPhone(ctx, userID)
	if err != nil {
		log.Printf("[Quota] WARNING: failed to get worker phone for quota refund (job %s): %v", jobID, err)
	} else if phoneNumber != "" {
		if err := s.quotaRepo.DecrementUsed(ctx, phoneNumber, bid.CreatedAt); err != nil {
			log.Printf("[Quota] WARNING: failed to refund quota for worker cancel (job %s): %v", jobID, err)
		}
		s.invalidateQuotaCache(ctx, phoneNumber)
	}

	// 3. Clear job hired state (job back to OPEN)
	if err := s.jobRepo.ClearHired(ctx, jobID); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "clear job hired")
	}

	// Return updated job
	job, err = s.jobRepo.GetByID(ctx, jobID)
	if err != nil || job == nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get job after clear hired")
	}
	s.publishJobEvent(ctx, kafka.JobEventPayload{
		Event:       kafka.EventCancelled,
		JobID:       jobID.String(),
		PosterID:    job.PosterID.String(),
		WorkerID:    userID.String(),
		JobTitle:    job.Title,
		CancelledBy: "worker",
	})
	log.Printf("[Job] Worker %s cancelled after hire on job %s; job reopened", userID, jobID)
	return job, nil
}

// ==================== QUOTA ====================

// GetMyBidQuota returns the current user's bid quota
func (s *JobService) GetMyBidQuota(ctx context.Context, userID uuid.UUID) (*models.BidQuota, error) {
	phoneNumber, err := s.userClient.GetUserPhone(ctx, userID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("get user phone: %v", err))
	}
	if phoneNumber == "" {
		return nil, errutil.WrapError(errutil.ErrInternal, "user has no phone number")
	}

	quota, err := s.quotaRepo.GetOrCreate(ctx, phoneNumber, s.cfg.Job.DefaultBidQuota)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get quota")
	}
	return quota, nil
}

// ==================== DISCOVERY ====================

// SearchJobs searches for open jobs
func (s *JobService) SearchJobs(ctx context.Context, query string, tags []string, jobType, urgency string, budgetMin, budgetMax int64, page, pageSize int) ([]*models.Job, int64, error) {
	return s.jobRepo.SearchJobs(ctx, query, tags, jobType, urgency, budgetMin, budgetMax, page, pageSize)
}

// GetNearbyJobs finds nearby open jobs
func (s *JobService) GetNearbyJobs(ctx context.Context, lat, lng, radiusKm float64, page, pageSize int) ([]*models.Job, int64, error) {
	return s.jobRepo.GetNearbyJobs(ctx, lat, lng, radiusKm, page, pageSize)
}

// ==================== SMART MESSAGES ====================

// SendSmartMessage creates and persists a smart message in a job conversation.
func (s *JobService) SendSmartMessage(
	ctx context.Context, userID uuid.UUID, jobID uuid.UUID,
	conversationID uuid.UUID, msgType string, payloadJSON string,
) (*models.SmartMessage, error) {
	// Validate job exists and user is a participant
	job, err := s.jobRepo.GetByID(ctx, jobID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get job")
	}
	if job == nil {
		return nil, errutil.ErrNotFound
	}
	if job.PosterID != userID && (!job.HiredUserID.Valid || job.HiredUserID.UUID != userID) {
		return nil, errutil.ErrNotParticipant
	}

	// Optional: for actionable types, require non-empty payload
	if models.IsActionableSmartMessageType(msgType) && (payloadJSON == "" || len(strings.TrimSpace(payloadJSON)) == 0) {
		return nil, errutil.WrapError(errutil.ErrInvalidInput, "actionable smart message requires non-empty payload")
	}

	// Send a text summary into the chat
	chatContent := fmt.Sprintf("📋 %s", msgType)
	chatMsgID, err := s.chatClient.SendTextMessage(ctx, conversationID.String(), userID.String(), chatContent)
	if err != nil {
		log.Printf("[SmartMsg] WARNING: failed to send chat message: %v", err)
	}

	var chatMsgUUID uuid.NullUUID
	if chatMsgID != "" {
		if parsed, parseErr := uuid.Parse(chatMsgID); parseErr == nil {
			chatMsgUUID = uuid.NullUUID{UUID: parsed, Valid: true}
		}
	}

	smartMsg := &models.SmartMessage{
		JobID:          jobID,
		ConversationID: conversationID,
		ChatMessageID:  chatMsgUUID,
		Type:           msgType,
		SenderID:       userID,
		Payload:        models.JSONB(payloadJSON),
		Status:         sql.NullString{String: models.SmartMessageStatusPending, Valid: true},
	}

	created, err := s.smartMsgRepo.Create(ctx, smartMsg)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "create smart message")
	}

	log.Printf("[SmartMsg] User %s sent %s for job %s", userID, msgType, jobID)
	return created, nil
}

// RespondToSmartMessage updates a smart message's status (accept/decline). Only the recipient of an actionable
// message type can respond; status must be pending; response must be accepted, declined, or expired.
func (s *JobService) RespondToSmartMessage(
	ctx context.Context, userID uuid.UUID, smartMsgID uuid.UUID, response string,
) (*models.SmartMessage, error) {
	msg, err := s.smartMsgRepo.GetByID(ctx, smartMsgID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get smart message")
	}
	if msg == nil {
		return nil, errutil.ErrNotFound
	}

	// 1. Only actionable types accept a response
	if !models.IsActionableSmartMessageType(msg.Type) {
		return nil, errutil.ErrSmartMessageNotActionable
	}

	// 2. Only the recipient can respond (the other participant: if sender is poster, recipient is worker, and vice versa)
	if msg.SenderID == userID {
		return nil, errutil.ErrNotRecipient
	}

	// 3. Status must be pending
	currentStatus := ""
	if msg.Status.Valid {
		currentStatus = msg.Status.String
	}
	if currentStatus != models.SmartMessageStatusPending {
		return nil, errutil.ErrSmartMessageAlreadyResponded
	}

	// 4. Response must be accepted, declined, or expired
	if !models.IsValidSmartMessageResponse(response) {
		return nil, errutil.ErrInvalidResponse
	}

	// Validate user is a participant of the job (recipient is always poster or hired worker)
	job, err := s.jobRepo.GetByID(ctx, msg.JobID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get job")
	}
	if job == nil {
		return nil, errutil.ErrNotFound
	}
	if job.PosterID != userID && (!job.HiredUserID.Valid || job.HiredUserID.UUID != userID) {
		return nil, errutil.ErrNotParticipant
	}

	if err := s.smartMsgRepo.UpdateStatus(ctx, smartMsgID, response); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "update smart message status")
	}

	msg.Status = sql.NullString{String: response, Valid: true}
	log.Printf("[SmartMsg] User %s responded %s to smart message %s", userID, response, smartMsgID)
	return msg, nil
}

// GetJobTimeline returns the smart message timeline for a job.
func (s *JobService) GetJobTimeline(ctx context.Context, userID uuid.UUID, jobID uuid.UUID) ([]*models.SmartMessage, error) {
	// Validate job exists and user is a participant
	job, err := s.jobRepo.GetByID(ctx, jobID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get job")
	}
	if job == nil {
		return nil, errutil.ErrNotFound
	}
	if job.PosterID != userID && (!job.HiredUserID.Valid || job.HiredUserID.UUID != userID) {
		return nil, errutil.ErrNotParticipant
	}

	msgs, err := s.smartMsgRepo.ListByJobID(ctx, jobID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "list smart messages")
	}
	return msgs, nil
}

// ==================== RATINGS ====================

// SubmitRating creates a new rating for a completed job.
func (s *JobService) SubmitRating(
	ctx context.Context, userID uuid.UUID, jobID uuid.UUID,
	score int, reviewText string, photoURLs, videoURLs []string,
) (*models.Rating, error) {
	if score < 1 || score > 5 {
		return nil, errutil.ErrInvalidScore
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

	created, err := s.ratingRepo.Create(ctx, rating)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "create rating")
	}

	log.Printf("[Rating] User %s (%s) rated user %s on job %s: %d/5", userID, raterRole, ratedUserID, jobID, score)
	return created, nil
}

// GetJobRatings returns all ratings for a specific job.
func (s *JobService) GetJobRatings(ctx context.Context, jobID uuid.UUID) ([]*models.Rating, error) {
	ratings, err := s.ratingRepo.GetByJobID(ctx, jobID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get job ratings")
	}
	return ratings, nil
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

// GetJobByVideoID retrieves a job by video ID (internal)
func (s *JobService) GetJobByVideoID(ctx context.Context, videoID uuid.UUID) (*models.Job, error) {
	job, err := s.jobRepo.GetByVideoID(ctx, videoID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get job by video id")
	}
	if job == nil {
		return nil, errutil.ErrNotFound
	}
	return job, nil
}

// BatchGetJobsByVideoIDs retrieves jobs by multiple video IDs (internal)
func (s *JobService) BatchGetJobsByVideoIDs(ctx context.Context, videoIDs []uuid.UUID) (map[uuid.UUID]*models.Job, error) {
	return s.jobRepo.BatchGetByVideoIDs(ctx, videoIDs)
}

// ==================== HELPERS ====================

func (s *JobService) invalidateQuotaCache(ctx context.Context, phoneNumber string) {
	key := fmt.Sprintf("%s:quota:%s", s.cfg.Redis.KeyPrefix, phoneNumber)
	s.redisClient.Del(ctx, key)
}
