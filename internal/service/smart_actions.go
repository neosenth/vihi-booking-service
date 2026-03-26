package service

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"fmt"
	"log"
	"strings"
	"time"

	jobv1 "git.xsenth.com/neosenth/vihi-gen-go/job/v1"
	"git.xsenth.com/neosenth/vihi-job-service/internal/models"
	"git.xsenth.com/neosenth/vihi-job-service/pkg/errutil"
	natspkg "git.xsenth.com/neosenth/vihi-job-service/pkg/nats"
	"github.com/google/uuid"
)

const (
	happyCodeAttemptLimit  = 5
	happyCodeAttemptWindow = 15 * time.Minute
)

func (s *JobService) happyCodeAttemptKey(workflowID, userID uuid.UUID) string {
	return fmt.Sprintf("workflow:happy_code_attempts:%s:%s", workflowID.String(), userID.String())
}

func (s *JobService) happyCodeAttemptsExceeded(ctx context.Context, workflowID, userID uuid.UUID) (bool, error) {
	if s.redisClient == nil || workflowID == uuid.Nil || userID == uuid.Nil {
		return false, nil
	}
	count, err := s.redisClient.Get(ctx, s.happyCodeAttemptKey(workflowID, userID)).Int()
	if err != nil {
		return false, nil
	}
	return count >= happyCodeAttemptLimit, nil
}

func (s *JobService) recordHappyCodeFailure(ctx context.Context, workflowID, userID uuid.UUID) error {
	if s.redisClient == nil || workflowID == uuid.Nil || userID == uuid.Nil {
		return nil
	}
	key := s.happyCodeAttemptKey(workflowID, userID)
	count, err := s.redisClient.Incr(ctx, key).Result()
	if err != nil {
		return nil
	}
	if count == 1 {
		_ = s.redisClient.Expire(ctx, key, happyCodeAttemptWindow).Err()
	}
	if count >= happyCodeAttemptLimit {
		return errutil.ErrHappyCodeAttemptsExceeded
	}
	return nil
}

func (s *JobService) clearHappyCodeFailures(ctx context.Context, workflowID, userID uuid.UUID) {
	if s.redisClient == nil || workflowID == uuid.Nil || userID == uuid.Nil {
		return
	}
	_ = s.redisClient.Del(ctx, s.happyCodeAttemptKey(workflowID, userID)).Err()
}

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
	workflow, err := s.workflowRepo.GetActiveHiredByJobID(ctx, jobID)
	if err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "load workflow")
	}
	if workflow == nil {
		return "", nil, nil, errutil.ErrNotFound
	}
	return s.setHappyCodeForWorkflowAction(ctx, userID, workflow.ID, jobID, workflow.Version, true)
}

func (s *JobService) RegenerateHappyCode(ctx context.Context, userID uuid.UUID, jobID uuid.UUID) (string, *models.Job, *models.JobOrder, error) {
	workflow, err := s.workflowRepo.GetActiveHiredByJobID(ctx, jobID)
	if err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "load workflow")
	}
	if workflow == nil {
		return "", nil, nil, errutil.ErrNotFound
	}
	return s.setHappyCodeForWorkflowAction(ctx, userID, workflow.ID, jobID, workflow.Version, false)
}

func (s *JobService) issueHappyCodeForWorkflowAction(ctx context.Context, userID, workflowID, jobID uuid.UUID, expectedVersion int64) (string, *models.Job, *models.JobOrder, error) {
	return s.setHappyCodeForWorkflowAction(ctx, userID, workflowID, jobID, expectedVersion, true)
}

func (s *JobService) regenerateHappyCodeForWorkflowAction(ctx context.Context, userID, workflowID, jobID uuid.UUID, expectedVersion int64) (string, *models.Job, *models.JobOrder, error) {
	return s.setHappyCodeForWorkflowAction(ctx, userID, workflowID, jobID, expectedVersion, false)
}

func (s *JobService) setHappyCode(ctx context.Context, userID uuid.UUID, jobID uuid.UUID, onlyIfMissing bool) (string, *models.Job, *models.JobOrder, error) {
	workflow, err := s.workflowRepo.GetActiveHiredByJobID(ctx, jobID)
	if err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "load workflow")
	}
	if workflow == nil {
		return "", nil, nil, errutil.ErrNotFound
	}
	return s.setHappyCodeForWorkflowAction(ctx, userID, workflow.ID, jobID, workflow.Version, onlyIfMissing)
}

func (s *JobService) setHappyCodeForWorkflowAction(ctx context.Context, userID, workflowID, jobID uuid.UUID, expectedVersion int64, onlyIfMissing bool) (string, *models.Job, *models.JobOrder, error) {
	workflow, job, bid, order, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, jobID, uuid.Nil, expectedVersion)
	if err != nil {
		return "", nil, nil, err
	}
	if job.Status != models.JobStatusHired {
		return "", nil, nil, errutil.ErrJobNotHired
	}
	if workflow.PosterID != userID || job.PosterID != userID {
		return "", nil, nil, errutil.ErrNotJobPoster
	}
	if order == nil {
		return "", nil, nil, errutil.ErrNotFound
	}
	if !order.WorkerAcknowledgedAt.Valid {
		return "", nil, nil, errutil.ErrHireNotAcknowledged
	}
	if workflow.State != models.WorkflowStateCompletionRequested && workflow.State != models.WorkflowStateHappyCodeIssued {
		return "", nil, nil, errutil.ErrInvalidWorkflowTransition
	}

	code := strings.TrimSpace(order.HappyCode.String)
	if !onlyIfMissing || code == "" {
		code = generateHappyCode()
	}
	now := time.Now().UTC()
	tx, err := s.bidRepo.BeginTx(ctx)
	if err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "begin happy code tx")
	}
	defer tx.Rollback()
	if err := s.orderRepo.StoreHappyCodeTx(ctx, tx, job.ID, code, now); err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "store happy code")
	}

	previousState := workflow.State
	next := *workflow
	next.State = models.WorkflowStateHappyCodeIssued
	next.HappyCodeIssuedAt = makeNullTime(now)
	updatedWorkflow, updateErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &next)
	if updateErr != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "update workflow happy code state")
	}
	if updatedWorkflow == nil {
		return "", nil, nil, errutil.ErrWorkflowVersionConflict
	}

	var milestone *jobv1.WorkflowCard
	if previousState != models.WorkflowStateHappyCodeIssued {
		milestone = workflowMilestoneCard(updatedWorkflow, job, bid, "Happy code issued", "The poster issued a happy code for this workflow.")
	}
	eventType := workflowEventTypeHappyCodeIssued
	if previousState == models.WorkflowStateHappyCodeIssued {
		eventType = workflowEventTypeHappyCodeRegenerated
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: eventType,
		ActorID:   userID,
		Workflow:  updatedWorkflow,
		Job:       job,
		Bid:       bid,
		Milestone: milestone,
	}); err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue happy code projection")
	}
	if err := tx.Commit(); err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "commit happy code tx")
	}
	order, err = s.orderRepo.GetByJobID(ctx, job.ID)
	if err != nil || order == nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "reload order")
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

func (s *JobService) getHappyCodeForWorkflowAction(ctx context.Context, userID, workflowID, jobID uuid.UUID, expectedVersion int64) (string, *models.Job, *models.JobOrder, error) {
	workflow, job, _, order, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, jobID, uuid.Nil, expectedVersion)
	if err != nil {
		return "", nil, nil, err
	}
	if job.Status != models.JobStatusHired {
		return "", nil, nil, errutil.ErrJobNotHired
	}
	if workflow.PosterID != userID || job.PosterID != userID {
		return "", nil, nil, errutil.ErrNotJobPoster
	}
	if workflow.State != models.WorkflowStateHappyCodeIssued {
		return "", nil, nil, errutil.ErrInvalidWorkflowTransition
	}
	if order == nil || !order.HappyCode.Valid || strings.TrimSpace(order.HappyCode.String) == "" {
		return "", nil, nil, errutil.ErrHappyCodeNotIssued
	}
	return strings.TrimSpace(order.HappyCode.String), job, order, nil
}

func (s *JobService) ResendHappyCode(ctx context.Context, userID uuid.UUID, jobID uuid.UUID) (*models.Job, *models.JobOrder, error) {
	workflow, err := s.workflowRepo.GetActiveHiredByJobID(ctx, jobID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "load workflow")
	}
	if workflow == nil {
		return nil, nil, errutil.ErrNotFound
	}
	return s.resendHappyCodeForWorkflowAction(ctx, userID, workflow.ID, jobID, workflow.Version)
}

func (s *JobService) resendHappyCodeForWorkflowAction(ctx context.Context, userID, workflowID, jobID uuid.UUID, expectedVersion int64) (*models.Job, *models.JobOrder, error) {
	workflow, job, bid, order, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, jobID, uuid.Nil, expectedVersion)
	if err != nil {
		return nil, nil, err
	}
	if job.Status != models.JobStatusHired {
		return nil, nil, errutil.ErrJobNotHired
	}
	if workflow.PosterID != userID || job.PosterID != userID {
		return nil, nil, errutil.ErrNotJobPoster
	}
	if workflow.State != models.WorkflowStateHappyCodeIssued {
		return nil, nil, errutil.ErrInvalidWorkflowTransition
	}
	if order == nil || !order.HappyCode.Valid || strings.TrimSpace(order.HappyCode.String) == "" {
		return nil, nil, errutil.ErrHappyCodeNotIssued
	}
	tx, err := s.bidRepo.BeginTx(ctx)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "begin resend happy code tx")
	}
	defer tx.Rollback()
	if err := s.orderRepo.TouchHappyCodeSentTx(ctx, tx, job.ID, time.Now().UTC()); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "resend happy code")
	}
	next := *workflow
	updatedWorkflow, updateErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, expectedVersion, &next)
	if updateErr != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "version workflow happy code resend")
	}
	if updatedWorkflow == nil {
		return nil, nil, errutil.ErrWorkflowVersionConflict
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeHappyCodeResent,
		ActorID:   userID,
		Workflow:  updatedWorkflow,
		Job:       job,
		Bid:       bid,
	}); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue resend happy code projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "commit resend happy code tx")
	}
	order, err = s.orderRepo.GetByJobID(ctx, job.ID)
	if err != nil || order == nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "reload order")
	}
	return job, order, nil
}

func (s *JobService) CompleteJobWithHappyCode(ctx context.Context, userID uuid.UUID, jobID uuid.UUID, happyCode string) (*models.Job, error) {
	workflow, err := s.workflowRepo.GetActiveHiredByJobID(ctx, jobID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load workflow")
	}
	if workflow == nil {
		return nil, errutil.ErrNotFound
	}
	return s.completeJobWithHappyCodeForWorkflowAction(ctx, userID, workflow.ID, jobID, workflow.Version, happyCode)
}

func (s *JobService) completeJobWithHappyCodeForWorkflowAction(ctx context.Context, userID, workflowID, jobID uuid.UUID, expectedVersion int64, happyCode string) (*models.Job, error) {
	workflow, job, bid, order, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, jobID, uuid.Nil, expectedVersion)
	if err != nil {
		return nil, err
	}
	if job.Status != models.JobStatusHired {
		return nil, errutil.ErrJobNotHired
	}
	if workflow.WorkerID != userID || !job.HiredUserID.Valid || job.HiredUserID.UUID != userID {
		return nil, errutil.ErrNotHiredWorker
	}
	if workflow.State != models.WorkflowStateHappyCodeIssued {
		return nil, errutil.ErrInvalidWorkflowTransition
	}
	if blocked, _ := s.happyCodeAttemptsExceeded(ctx, workflow.ID, userID); blocked {
		return nil, errutil.ErrHappyCodeAttemptsExceeded
	}
	if order == nil || !order.HappyCode.Valid || strings.TrimSpace(order.HappyCode.String) == "" {
		return nil, errutil.ErrHappyCodeNotIssued
	}
	expectedCode := strings.TrimSpace(order.HappyCode.String)
	providedCode := strings.TrimSpace(happyCode)
	if expectedCode == "" || subtle.ConstantTimeCompare([]byte(expectedCode), []byte(providedCode)) != 1 {
		if err := s.recordHappyCodeFailure(ctx, workflow.ID, userID); err != nil {
			return nil, err
		}
		return nil, errutil.ErrInvalidHappyCode
	}
	s.clearHappyCodeFailures(ctx, workflow.ID, userID)
	return s.completeJobAndEmitForWorkflowAction(ctx, userID, workflow, job, bid)
}

func (s *JobService) completeJobAndEmit(ctx context.Context, userID uuid.UUID, job *models.Job, order *models.JobOrder, conversationID uuid.UUID) (*models.Job, error) {
	tx, err := s.bidRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin complete tx")
	}
	defer tx.Rollback()

	if err := s.jobRepo.MarkCompletedTx(ctx, tx, job.ID); err != nil {
		if err == sql.ErrNoRows {
			return nil, errutil.ErrJobNotHired
		}
		return nil, errutil.WrapError(errutil.ErrInternal, "complete job")
	}
	if err := s.orderRepo.CompleteByJobIDTx(ctx, tx, job.ID); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "complete order")
	}

	workerID := ""
	if job.HiredUserID.Valid {
		workerID = job.HiredUserID.UUID.String()
	}
	workflow, wfErr := s.workflowRepo.GetActiveHiredByJobID(ctx, job.ID)
	if wfErr != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load workflow for completion")
	}
	if workflow != nil {
		bid, bidErr := s.bidRepo.GetByID(ctx, workflow.BidID)
		if bidErr != nil || bid == nil {
			return nil, errutil.WrapError(errutil.ErrInternal, "load workflow bid for completion")
		}
		next := *workflow
		now := time.Now().UTC()
		next.State = models.WorkflowStateCompleted
		next.CompletedAt = makeNullTime(now)
		updatedWorkflow, updateErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, workflow.Version, &next)
		if updateErr != nil {
			return nil, errutil.WrapError(errutil.ErrInternal, "update workflow completion state")
		}
		if updatedWorkflow == nil {
			return nil, errutil.ErrWorkflowVersionConflict
		}
		if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
			EventType: workflowEventTypeWorkflowCompleted,
			ActorID:   userID,
			Workflow:  updatedWorkflow,
			Job:       job,
			Bid:       bid,
			Milestone: workflowMilestoneCard(updatedWorkflow, job, bid, "Job completed", "This job was completed successfully."),
			JobEvent: &natspkg.JobEventPayload{
				Event:          natspkg.EventCompleted,
				JobID:          job.ID.String(),
				BidID:          workflow.BidID.String(),
				ConversationID: conversationID.String(),
				PosterID:       job.PosterID.String(),
				WorkerID:       workerID,
				JobTitle:       job.Title,
			},
		}); err != nil {
			return nil, errutil.WrapError(errutil.ErrInternal, "enqueue workflow completion projection")
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit complete tx")
	}
	if workflow == nil {
		// Legacy fallback for pre-workflow jobs.
		s.publishJobEvent(ctx, natspkg.JobEventPayload{
			Event:          natspkg.EventCompleted,
			JobID:          job.ID.String(),
			BidID:          job.HiredBidID.UUID.String(),
			ConversationID: conversationID.String(),
			PosterID:       job.PosterID.String(),
			WorkerID:       workerID,
			JobTitle:       job.Title,
		})
	}

	job.Status = models.JobStatusCompleted
	job.CompletedAt = sql.NullTime{Time: time.Now(), Valid: true}
	log.Printf("[Job] Job %s completed by user %s", job.ID, userID)
	return job, nil
}

func (s *JobService) completeJobAndEmitForWorkflowAction(ctx context.Context, userID uuid.UUID, workflow *models.JobWorkflowInstance, job *models.Job, bid *models.Bid) (*models.Job, error) {
	tx, err := s.bidRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin complete tx")
	}
	defer tx.Rollback()

	if err := s.jobRepo.MarkCompletedTx(ctx, tx, job.ID); err != nil {
		if err == sql.ErrNoRows {
			return nil, errutil.ErrJobNotHired
		}
		return nil, errutil.WrapError(errutil.ErrInternal, "complete job")
	}
	if err := s.orderRepo.CompleteByJobIDTx(ctx, tx, job.ID); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "complete order")
	}

	workerID := ""
	if job.HiredUserID.Valid {
		workerID = job.HiredUserID.UUID.String()
	}

	next := *workflow
	now := time.Now().UTC()
	next.State = models.WorkflowStateCompleted
	next.CompletedAt = makeNullTime(now)
	updatedWorkflow, updateErr := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, workflow.Version, &next)
	if updateErr != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "update workflow completion state")
	}
	if updatedWorkflow == nil {
		return nil, errutil.ErrWorkflowVersionConflict
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeWorkflowCompleted,
		ActorID:   userID,
		Workflow:  updatedWorkflow,
		Job:       job,
		Bid:       bid,
		Milestone: workflowMilestoneCard(updatedWorkflow, job, bid, "Job completed", "This job was completed successfully."),
		JobEvent: &natspkg.JobEventPayload{
			Event:          natspkg.EventCompleted,
			JobID:          job.ID.String(),
			BidID:          job.HiredBidID.UUID.String(),
			ConversationID: workflow.ConversationID.String(),
			PosterID:       job.PosterID.String(),
			WorkerID:       workerID,
			JobTitle:       job.Title,
		},
	}); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "enqueue workflow completion projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit complete tx")
	}

	job.Status = models.JobStatusCompleted
	job.CompletedAt = sql.NullTime{Time: time.Now(), Valid: true}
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
