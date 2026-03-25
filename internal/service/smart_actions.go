package service

import (
	"context"
	"database/sql"
	"log"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-job-service/internal/models"
	"git.xsenth.com/neosenth/vihi-job-service/internal/smartpayload"
	"git.xsenth.com/neosenth/vihi-job-service/pkg/errutil"
	natspkg "git.xsenth.com/neosenth/vihi-job-service/pkg/nats"
	"github.com/google/uuid"
)

func (s *JobService) AcknowledgeHire(ctx context.Context, userID uuid.UUID, jobID uuid.UUID) (*models.Job, *models.JobOrder, error) {
	job, err := s.jobRepo.GetByID(ctx, jobID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "get job")
	}
	if job == nil {
		return nil, nil, errutil.ErrNotFound
	}
	if job.Status != models.JobStatusHired {
		return nil, nil, errutil.ErrJobNotHired
	}
	if !job.HiredUserID.Valid || job.HiredUserID.UUID != userID {
		return nil, nil, errutil.ErrNotHiredWorker
	}

	order, conversationID, _, err := s.loadOrderAndConversation(ctx, job)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "load order")
	}
	if !order.WorkerAcknowledgedAt.Valid {
		if _, err := s.bidRepo.DB().ExecContext(
			ctx,
			`UPDATE job_orders
			 SET worker_acknowledged_at = NOW(), updated_at = NOW()
			 WHERE job_id = $1 AND worker_id = $2`,
			job.ID,
			userID,
		); err != nil {
			return nil, nil, errutil.WrapError(errutil.ErrInternal, "acknowledge hire")
		}
		order, err = s.orderRepo.GetByJobID(ctx, job.ID)
		if err != nil || order == nil {
			return nil, nil, errutil.WrapError(errutil.ErrInternal, "reload order")
		}
	}

	s.patchSmartMessages(
		ctx,
		job.ID,
		[]string{lifecycleKeyHireConfirmation},
		smartpayload.StateCompleted,
		[]smartpayload.Action{
			{Key: smartpayload.ActionOpenJob, Label: "Open Job", Style: smartpayload.ActionStyleSecondary},
		},
	)
	s.emitHappyCodePosterSessionSmartMessage(ctx, job, conversationID, order)
	return job, order, nil
}

func (s *JobService) IssueHappyCode(ctx context.Context, userID uuid.UUID, jobID uuid.UUID) (string, *models.Job, *models.JobOrder, error) {
	return s.setHappyCode(ctx, userID, jobID, true)
}

func (s *JobService) RegenerateHappyCode(ctx context.Context, userID uuid.UUID, jobID uuid.UUID) (string, *models.Job, *models.JobOrder, error) {
	return s.setHappyCode(ctx, userID, jobID, false)
}

func (s *JobService) setHappyCode(ctx context.Context, userID uuid.UUID, jobID uuid.UUID, onlyIfMissing bool) (string, *models.Job, *models.JobOrder, error) {
	job, err := s.jobRepo.GetByID(ctx, jobID)
	if err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "get job")
	}
	if job == nil {
		return "", nil, nil, errutil.ErrNotFound
	}
	if job.Status != models.JobStatusHired {
		return "", nil, nil, errutil.ErrJobNotHired
	}
	if job.PosterID != userID {
		return "", nil, nil, errutil.ErrNotJobPoster
	}

	order, conversationID, _, err := s.loadOrderAndConversation(ctx, job)
	if err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "load order")
	}
	if !order.WorkerAcknowledgedAt.Valid {
		return "", nil, nil, errutil.ErrHireNotAcknowledged
	}

	code := strings.TrimSpace(order.HappyCode.String)
	if !onlyIfMissing || code == "" {
		code = generateHappyCode(time.Now())
	}
	now := time.Now()
	if _, err := s.bidRepo.DB().ExecContext(
		ctx,
		`UPDATE job_orders
		 SET happy_code = $2,
		     happy_code_issued_at = COALESCE(happy_code_issued_at, $3),
		     happy_code_last_sent_at = $3,
		     updated_at = NOW()
		 WHERE job_id = $1`,
		job.ID,
		code,
		now,
	); err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "store happy code")
	}
	order, err = s.orderRepo.GetByJobID(ctx, job.ID)
	if err != nil || order == nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "reload order")
	}

	s.emitHappyCodePosterSessionSmartMessage(ctx, job, conversationID, order)
	s.emitHappyCodeWorkerPromptSmartMessage(ctx, job, conversationID, order)
	return code, job, order, nil
}

func (s *JobService) GetHappyCodeForPoster(ctx context.Context, userID uuid.UUID, jobID uuid.UUID) (string, *models.Job, *models.JobOrder, error) {
	job, err := s.jobRepo.GetByID(ctx, jobID)
	if err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "get job")
	}
	if job == nil {
		return "", nil, nil, errutil.ErrNotFound
	}
	if job.Status != models.JobStatusHired {
		return "", nil, nil, errutil.ErrJobNotHired
	}
	if job.PosterID != userID {
		return "", nil, nil, errutil.ErrNotJobPoster
	}
	order, _, _, err := s.loadOrderAndConversation(ctx, job)
	if err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "load order")
	}
	if !order.HappyCode.Valid || strings.TrimSpace(order.HappyCode.String) == "" {
		return "", nil, nil, errutil.ErrHappyCodeNotIssued
	}
	return strings.TrimSpace(order.HappyCode.String), job, order, nil
}

func (s *JobService) ResendHappyCode(ctx context.Context, userID uuid.UUID, jobID uuid.UUID) (*models.Job, *models.JobOrder, error) {
	job, err := s.jobRepo.GetByID(ctx, jobID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "get job")
	}
	if job == nil {
		return nil, nil, errutil.ErrNotFound
	}
	if job.Status != models.JobStatusHired {
		return nil, nil, errutil.ErrJobNotHired
	}
	if job.PosterID != userID {
		return nil, nil, errutil.ErrNotJobPoster
	}
	order, conversationID, _, err := s.loadOrderAndConversation(ctx, job)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "load order")
	}
	if !order.HappyCode.Valid || strings.TrimSpace(order.HappyCode.String) == "" {
		return nil, nil, errutil.ErrHappyCodeNotIssued
	}
	if _, err := s.bidRepo.DB().ExecContext(
		ctx,
		`UPDATE job_orders SET happy_code_last_sent_at = NOW(), updated_at = NOW() WHERE job_id = $1`,
		job.ID,
	); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "resend happy code")
	}
	order, err = s.orderRepo.GetByJobID(ctx, job.ID)
	if err != nil || order == nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "reload order")
	}
	s.emitHappyCodePosterSessionSmartMessage(ctx, job, conversationID, order)
	s.emitHappyCodeWorkerPromptSmartMessage(ctx, job, conversationID, order)
	return job, order, nil
}

func (s *JobService) CompleteJobWithHappyCode(ctx context.Context, userID uuid.UUID, jobID uuid.UUID, happyCode string) (*models.Job, error) {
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

	order, conversationID, _, err := s.loadOrderAndConversation(ctx, job)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load order")
	}
	if !order.HappyCode.Valid || strings.TrimSpace(order.HappyCode.String) == "" {
		return nil, errutil.ErrHappyCodeNotIssued
	}
	if strings.TrimSpace(order.HappyCode.String) != strings.TrimSpace(happyCode) {
		return nil, errutil.ErrInvalidHappyCode
	}
	return s.completeJobAndEmit(ctx, userID, job, order, conversationID)
}

func (s *JobService) completeJobAndEmit(ctx context.Context, userID uuid.UUID, job *models.Job, order *models.JobOrder, conversationID uuid.UUID) (*models.Job, error) {
	tx, err := s.bidRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin complete tx")
	}
	defer tx.Rollback()

	res, err := tx.ExecContext(ctx, `UPDATE jobs SET status = 'completed', completed_at = NOW() WHERE id = $1 AND status = 'hired'`, job.ID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "complete job")
	}
	if rows, _ := res.RowsAffected(); rows == 0 {
		return nil, errutil.ErrJobNotHired
	}
	if _, err := tx.ExecContext(
		ctx,
		`UPDATE job_orders SET status = $2, closed_at = NOW(), updated_at = NOW() WHERE job_id = $1 AND status = $3`,
		job.ID,
		models.OrderStatusCompleted,
		models.OrderStatusActive,
	); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "complete order")
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit complete tx")
	}

	job.Status = models.JobStatusCompleted
	job.CompletedAt = sql.NullTime{Time: time.Now(), Valid: true}

	workerID := ""
	if job.HiredUserID.Valid {
		workerID = job.HiredUserID.UUID.String()
	}
	s.publishJobEvent(ctx, natspkg.JobEventPayload{
		Event:          natspkg.EventCompleted,
		JobID:          job.ID.String(),
		BidID:          job.HiredBidID.UUID.String(),
		ConversationID: conversationID.String(),
		PosterID:       job.PosterID.String(),
		WorkerID:       workerID,
		JobTitle:       job.Title,
		ThumbnailURL:   s.jobVideoThumbnailURL(ctx, job.VideoID),
	})

	s.patchSmartMessages(
		ctx,
		job.ID,
		[]string{lifecycleKeyHireConfirmation, lifecycleKeyHappyCodePoster, lifecycleKeyHappyCodeWorker},
		smartpayload.StateCompleted,
		[]smartpayload.Action{},
	)
	s.emitJobCompletedSmartMessage(ctx, job, conversationID, order, userID)
	s.emitRatingRequestSmartMessage(ctx, job, conversationID, job.PosterID)
	if job.HiredUserID.Valid {
		s.emitRatingRequestSmartMessage(ctx, job, conversationID, job.HiredUserID.UUID)
	}

	log.Printf("[Job] Job %s completed by user %s", job.ID, userID)
	return job, nil
}

func (s *JobService) GetRatingByID(ctx context.Context, userID uuid.UUID, ratingID uuid.UUID) (*models.Rating, error) {
	rating, err := s.ratingRepo.GetByID(ctx, ratingID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get rating")
	}
	if rating == nil {
		return nil, errutil.ErrNotFound
	}
	job, err := s.jobRepo.GetByID(ctx, rating.JobID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get job")
	}
	if job == nil {
		return nil, errutil.ErrNotFound
	}
	if userID != rating.RaterID && userID != rating.RatedUserID && userID != job.PosterID && (!job.HiredUserID.Valid || userID != job.HiredUserID.UUID) {
		return nil, errutil.ErrForbidden
	}
	return rating, nil
}
