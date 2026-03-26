package service

import (
	"context"
	"database/sql"
	"log"
	"strings"
	"time"

	jobv1 "git.xsenth.com/neosenth/vihi-gen-go/job/v1"
	"git.xsenth.com/neosenth/vihi-job-service/internal/models"
	"git.xsenth.com/neosenth/vihi-job-service/pkg/errutil"
	natspkg "git.xsenth.com/neosenth/vihi-job-service/pkg/nats"
	"github.com/google/uuid"
)

func (s *JobService) AcknowledgeHire(ctx context.Context, userID uuid.UUID, jobID uuid.UUID) (*models.Job, *models.JobOrder, error) {
	workflow, err := s.workflowRepo.GetActiveHiredByJobID(ctx, jobID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "get active hired workflow")
	}
	if workflow == nil {
		return nil, nil, errutil.ErrNotFound
	}
	if workflow.WorkerID != userID {
		return nil, nil, errutil.ErrNotHiredWorker
	}
	if workflow.State != models.WorkflowStateAwaitingWorkerStart &&
		workflow.State != models.WorkflowStateAwaitingStartApproval {
		return nil, nil, errutil.ErrInvalidWorkflowTransition
	}
	job, err := s.jobRepo.GetByID(ctx, jobID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "get job")
	}
	if job == nil {
		return nil, nil, errutil.ErrNotFound
	}
	order, err := s.orderRepo.GetByJobID(ctx, jobID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "get order")
	}
	if order == nil {
		return nil, nil, errutil.ErrNotFound
	}
	if !order.WorkerAcknowledgedAt.Valid {
		if _, execErr := s.bidRepo.DB().ExecContext(ctx, `
			UPDATE job_orders
			SET worker_acknowledged_at = NOW(), updated_at = NOW()
			WHERE job_id = $1
		`, jobID); execErr != nil {
			return nil, nil, errutil.WrapError(errutil.ErrInternal, "acknowledge hire")
		}
		order, err = s.orderRepo.GetByJobID(ctx, jobID)
		if err != nil {
			return nil, nil, errutil.WrapError(errutil.ErrInternal, "reload order")
		}
	}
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

	order, _, _, err := s.loadOrderAndConversation(ctx, job)
	if err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "load order")
	}
	if !order.WorkerAcknowledgedAt.Valid {
		return "", nil, nil, errutil.ErrHireNotAcknowledged
	}
	workflow, err := s.workflowRepo.GetActiveHiredByJobID(ctx, job.ID)
	if err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "load workflow")
	}
	if workflow == nil {
		return "", nil, nil, errutil.ErrNotFound
	}
	if onlyIfMissing {
		if workflow.State != models.WorkflowStateCompletionRequested && workflow.State != models.WorkflowStateHappyCodeIssued {
			return "", nil, nil, errutil.ErrInvalidWorkflowTransition
		}
	} else if workflow.State != models.WorkflowStateCompletionRequested && workflow.State != models.WorkflowStateHappyCodeIssued {
		return "", nil, nil, errutil.ErrInvalidWorkflowTransition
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
	previousState := workflow.State
	next := *workflow
	next.State = models.WorkflowStateHappyCodeIssued
	next.HappyCodeIssuedAt = makeNullTime(now.UTC())
	updatedWorkflow, updateErr := s.workflowRepo.UpdateState(ctx, workflow.ID, workflow.Version, &next)
	if updateErr != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "update workflow happy code state")
	}
	if updatedWorkflow == nil {
		return "", nil, nil, errutil.ErrWorkflowVersionConflict
	}
	var milestone *jobv1.WorkflowCard
	if previousState != models.WorkflowStateHappyCodeIssued {
		milestone = workflowMilestoneCard(updatedWorkflow, job, &models.Bid{
			ID:             workflow.BidID,
			JobID:          workflow.JobID,
			BidderID:       workflow.WorkerID,
			ConversationID: uuid.NullUUID{UUID: workflow.ConversationID, Valid: true},
			Amount:         order.AcceptedPrice,
			Currency:       order.Currency,
		}, "Happy code issued", "The poster issued a happy code for this workflow.")
	}
	bid, _ := s.bidRepo.GetByID(ctx, workflow.BidID)
	if bid != nil {
		s.syncWorkflowProjection(ctx, userID, updatedWorkflow, job, bid, milestone)
	}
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
	order, _, _, err := s.loadOrderAndConversation(ctx, job)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "load order")
	}
	if !order.HappyCode.Valid || strings.TrimSpace(order.HappyCode.String) == "" {
		return nil, nil, errutil.ErrHappyCodeNotIssued
	}
	workflow, err := s.workflowRepo.GetActiveHiredByJobID(ctx, job.ID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "load workflow")
	}
	if workflow == nil || workflow.State != models.WorkflowStateHappyCodeIssued {
		return nil, nil, errutil.ErrInvalidWorkflowTransition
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
	bid, _ := s.bidRepo.GetByID(ctx, workflow.BidID)
	if bid != nil {
		s.syncWorkflowProjection(ctx, userID, workflow, job, bid, nil)
	}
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
	workflow, err := s.workflowRepo.GetActiveHiredByJobID(ctx, job.ID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load workflow")
	}
	if workflow == nil || workflow.State != models.WorkflowStateHappyCodeIssued {
		return nil, errutil.ErrInvalidWorkflowTransition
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

	workflow, wfErr := s.workflowRepo.GetActiveHiredByJobID(ctx, job.ID)
	if wfErr == nil && workflow != nil {
		next := *workflow
		now := time.Now().UTC()
		next.State = models.WorkflowStateCompleted
		next.CompletedAt = makeNullTime(now)
		updatedWorkflow, updateErr := s.workflowRepo.UpdateState(ctx, workflow.ID, workflow.Version, &next)
		if updateErr == nil && updatedWorkflow != nil {
			bid, bidErr := s.bidRepo.GetByID(ctx, workflow.BidID)
			if bidErr == nil && bid != nil {
				s.syncWorkflowProjection(ctx, userID, updatedWorkflow, job, bid, workflowMilestoneCard(updatedWorkflow, job, bid, "Job completed", "This job was completed successfully."))
			}
		}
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
