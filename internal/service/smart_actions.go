package service

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"fmt"
	"log"
	"strings"
	"time"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"git.xsenth.com/neosenth/vihi-gig-service/pkg/errutil"
	natspkg "git.xsenth.com/neosenth/vihi-gig-service/pkg/nats"
	"github.com/google/uuid"
)

const (
	happyCodeAttemptLimit  = 5
	happyCodeAttemptWindow = 15 * time.Minute
)

func (s *GigService) happyCodeAttemptKey(workflowID, userID uuid.UUID) string {
	return fmt.Sprintf("workflow:happy_code_attempts:%s:%s", workflowID.String(), userID.String())
}

func (s *GigService) happyCodeAttemptsExceeded(ctx context.Context, workflowID, userID uuid.UUID) (bool, error) {
	if s.redisClient == nil || workflowID == uuid.Nil || userID == uuid.Nil {
		return false, nil
	}
	count, err := s.redisClient.Get(ctx, s.happyCodeAttemptKey(workflowID, userID)).Int()
	if err != nil {
		return false, nil
	}
	return count >= happyCodeAttemptLimit, nil
}

func (s *GigService) recordHappyCodeFailure(ctx context.Context, workflowID, userID uuid.UUID) error {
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

func (s *GigService) clearHappyCodeFailures(ctx context.Context, workflowID, userID uuid.UUID) {
	if s.redisClient == nil || workflowID == uuid.Nil || userID == uuid.Nil {
		return
	}
	_ = s.redisClient.Del(ctx, s.happyCodeAttemptKey(workflowID, userID)).Err()
}

func (s *GigService) AcknowledgeHire(ctx context.Context, userID uuid.UUID, gigID uuid.UUID) (*models.Gig, *models.GigOrder, error) {
	workflow, err := s.workflowRepo.GetActiveHiredByGigID(ctx, gigID)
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
	gig, err := s.gigRepo.GetByID(ctx, gigID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "get gig")
	}
	if gig == nil {
		return nil, nil, errutil.ErrNotFound
	}
	order, err := s.orderRepo.GetByGigID(ctx, gigID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "get order")
	}
	if order == nil {
		return nil, nil, errutil.ErrNotFound
	}
	if !order.WorkerAcknowledgedAt.Valid {
		if _, execErr := s.quoteRepo.DB().ExecContext(ctx, `
			UPDATE gig_orders
			SET worker_acknowledged_at = NOW(), updated_at = NOW()
			WHERE gig_id = $1
		`, gigID); execErr != nil {
			return nil, nil, errutil.WrapError(errutil.ErrInternal, "acknowledge hire")
		}
		order, err = s.orderRepo.GetByGigID(ctx, gigID)
		if err != nil {
			return nil, nil, errutil.WrapError(errutil.ErrInternal, "reload order")
		}
	}
	return gig, order, nil
}

func (s *GigService) IssueHappyCode(ctx context.Context, userID uuid.UUID, gigID uuid.UUID) (string, *models.Gig, *models.GigOrder, error) {
	workflow, err := s.workflowRepo.GetActiveHiredByGigID(ctx, gigID)
	if err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "load workflow")
	}
	if workflow == nil {
		return "", nil, nil, errutil.ErrNotFound
	}
	return s.setHappyCodeForWorkflowAction(ctx, userID, workflow.ID, gigID, workflow.Version, true)
}

func (s *GigService) RegenerateHappyCode(ctx context.Context, userID uuid.UUID, gigID uuid.UUID) (string, *models.Gig, *models.GigOrder, error) {
	workflow, err := s.workflowRepo.GetActiveHiredByGigID(ctx, gigID)
	if err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "load workflow")
	}
	if workflow == nil {
		return "", nil, nil, errutil.ErrNotFound
	}
	return s.setHappyCodeForWorkflowAction(ctx, userID, workflow.ID, gigID, workflow.Version, false)
}

func (s *GigService) issueHappyCodeForWorkflowAction(ctx context.Context, userID, workflowID, gigID uuid.UUID, expectedVersion int64) (string, *models.Gig, *models.GigOrder, error) {
	return s.setHappyCodeForWorkflowAction(ctx, userID, workflowID, gigID, expectedVersion, true)
}

func (s *GigService) regenerateHappyCodeForWorkflowAction(ctx context.Context, userID, workflowID, gigID uuid.UUID, expectedVersion int64) (string, *models.Gig, *models.GigOrder, error) {
	return s.setHappyCodeForWorkflowAction(ctx, userID, workflowID, gigID, expectedVersion, false)
}

func (s *GigService) setHappyCode(ctx context.Context, userID uuid.UUID, gigID uuid.UUID, onlyIfMissing bool) (string, *models.Gig, *models.GigOrder, error) {
	workflow, err := s.workflowRepo.GetActiveHiredByGigID(ctx, gigID)
	if err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "load workflow")
	}
	if workflow == nil {
		return "", nil, nil, errutil.ErrNotFound
	}
	return s.setHappyCodeForWorkflowAction(ctx, userID, workflow.ID, gigID, workflow.Version, onlyIfMissing)
}

func (s *GigService) setHappyCodeForWorkflowAction(ctx context.Context, userID, workflowID, gigID uuid.UUID, expectedVersion int64, onlyIfMissing bool) (string, *models.Gig, *models.GigOrder, error) {
	workflow, gig, quote, order, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, gigID, uuid.Nil, expectedVersion)
	if err != nil {
		return "", nil, nil, err
	}
	if gig.Status != models.GigStatusHired {
		return "", nil, nil, errutil.ErrGigNotHired
	}
	if workflow.PosterID != userID || gig.PosterID != userID {
		return "", nil, nil, errutil.ErrNotGigPoster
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
		code, err = generateHappyCode()
		if err != nil {
			return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "generate happy code")
		}
	}
	now := time.Now().UTC()
	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "begin happy code tx")
	}
	defer tx.Rollback()
	if err := s.orderRepo.StoreHappyCodeTx(ctx, tx, gig.ID, code, now); err != nil {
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

	var milestone *gigv1.WorkflowCard
	if previousState != models.WorkflowStateHappyCodeIssued {
		milestone = workflowMilestoneCard(updatedWorkflow, gig, quote, "Happy code issued", "The poster issued a happy code for this workflow.")
	}
	eventType := workflowEventTypeHappyCodeIssued
	if previousState == models.WorkflowStateHappyCodeIssued {
		eventType = workflowEventTypeHappyCodeRegenerated
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: eventType,
		ActorID:   userID,
		Workflow:  updatedWorkflow,
		Gig:       gig,
		Quote:       quote,
		Milestone: milestone,
	}); err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue happy code projection")
	}
	if err := tx.Commit(); err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "commit happy code tx")
	}
	order, err = s.orderRepo.GetByGigID(ctx, gig.ID)
	if err != nil || order == nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "reload order")
	}
	return code, gig, order, nil
}

func (s *GigService) GetHappyCodeForPoster(ctx context.Context, userID uuid.UUID, gigID uuid.UUID) (string, *models.Gig, *models.GigOrder, error) {
	gig, err := s.gigRepo.GetByID(ctx, gigID)
	if err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "get gig")
	}
	if gig == nil {
		return "", nil, nil, errutil.ErrNotFound
	}
	if gig.Status != models.GigStatusHired {
		return "", nil, nil, errutil.ErrGigNotHired
	}
	if gig.PosterID != userID {
		return "", nil, nil, errutil.ErrNotGigPoster
	}
	order, _, _, err := s.loadOrderAndConversation(ctx, gig)
	if err != nil {
		return "", nil, nil, errutil.WrapError(errutil.ErrInternal, "load order")
	}
	if !order.HappyCode.Valid || strings.TrimSpace(order.HappyCode.String) == "" {
		return "", nil, nil, errutil.ErrHappyCodeNotIssued
	}
	return strings.TrimSpace(order.HappyCode.String), gig, order, nil
}

func (s *GigService) getHappyCodeForWorkflowAction(ctx context.Context, userID, workflowID, gigID uuid.UUID, expectedVersion int64) (string, *models.Gig, *models.GigOrder, error) {
	workflow, gig, _, order, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, gigID, uuid.Nil, expectedVersion)
	if err != nil {
		return "", nil, nil, err
	}
	if gig.Status != models.GigStatusHired {
		return "", nil, nil, errutil.ErrGigNotHired
	}
	if workflow.PosterID != userID || gig.PosterID != userID {
		return "", nil, nil, errutil.ErrNotGigPoster
	}
	if workflow.State != models.WorkflowStateHappyCodeIssued {
		return "", nil, nil, errutil.ErrInvalidWorkflowTransition
	}
	if order == nil || !order.HappyCode.Valid || strings.TrimSpace(order.HappyCode.String) == "" {
		return "", nil, nil, errutil.ErrHappyCodeNotIssued
	}
	return strings.TrimSpace(order.HappyCode.String), gig, order, nil
}

func (s *GigService) ResendHappyCode(ctx context.Context, userID uuid.UUID, gigID uuid.UUID) (*models.Gig, *models.GigOrder, error) {
	workflow, err := s.workflowRepo.GetActiveHiredByGigID(ctx, gigID)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "load workflow")
	}
	if workflow == nil {
		return nil, nil, errutil.ErrNotFound
	}
	return s.resendHappyCodeForWorkflowAction(ctx, userID, workflow.ID, gigID, workflow.Version)
}

func (s *GigService) resendHappyCodeForWorkflowAction(ctx context.Context, userID, workflowID, gigID uuid.UUID, expectedVersion int64) (*models.Gig, *models.GigOrder, error) {
	workflow, gig, quote, order, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, gigID, uuid.Nil, expectedVersion)
	if err != nil {
		return nil, nil, err
	}
	if gig.Status != models.GigStatusHired {
		return nil, nil, errutil.ErrGigNotHired
	}
	if workflow.PosterID != userID || gig.PosterID != userID {
		return nil, nil, errutil.ErrNotGigPoster
	}
	if workflow.State != models.WorkflowStateHappyCodeIssued {
		return nil, nil, errutil.ErrInvalidWorkflowTransition
	}
	if order == nil || !order.HappyCode.Valid || strings.TrimSpace(order.HappyCode.String) == "" {
		return nil, nil, errutil.ErrHappyCodeNotIssued
	}
	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "begin resend happy code tx")
	}
	defer tx.Rollback()
	if err := s.orderRepo.TouchHappyCodeSentTx(ctx, tx, gig.ID, time.Now().UTC()); err != nil {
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
		Gig:       gig,
		Quote:       quote,
	}); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "enqueue resend happy code projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "commit resend happy code tx")
	}
	order, err = s.orderRepo.GetByGigID(ctx, gig.ID)
	if err != nil || order == nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "reload order")
	}
	return gig, order, nil
}

func (s *GigService) CompleteGigWithHappyCode(ctx context.Context, userID uuid.UUID, gigID uuid.UUID, happyCode string) (*models.Gig, error) {
	workflow, err := s.workflowRepo.GetActiveHiredByGigID(ctx, gigID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load workflow")
	}
	if workflow == nil {
		return nil, errutil.ErrNotFound
	}
	return s.completeGigWithHappyCodeForWorkflowAction(ctx, userID, workflow.ID, gigID, workflow.Version, happyCode)
}

func (s *GigService) completeGigWithHappyCodeForWorkflowAction(ctx context.Context, userID, workflowID, gigID uuid.UUID, expectedVersion int64, happyCode string) (*models.Gig, error) {
	workflow, gig, quote, order, err := s.requireActiveHiredWorkflowAction(ctx, workflowID, gigID, uuid.Nil, expectedVersion)
	if err != nil {
		return nil, err
	}
	if gig.Status != models.GigStatusHired {
		return nil, errutil.ErrGigNotHired
	}
	if workflow.WorkerID != userID || !gig.HiredUserID.Valid || gig.HiredUserID.UUID != userID {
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
	return s.completeGigAndEmitForWorkflowAction(ctx, userID, workflow, gig, quote)
}

func (s *GigService) completeGigAndEmit(ctx context.Context, userID uuid.UUID, gig *models.Gig, order *models.GigOrder, conversationID uuid.UUID) (*models.Gig, error) {
	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin complete tx")
	}
	defer tx.Rollback()

	if err := s.gigRepo.MarkCompletedTx(ctx, tx, gig.ID); err != nil {
		if err == sql.ErrNoRows {
			return nil, errutil.ErrGigNotHired
		}
		return nil, errutil.WrapError(errutil.ErrInternal, "complete gig")
	}
	if err := s.orderRepo.CompleteByGigIDTx(ctx, tx, gig.ID); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "complete order")
	}

	workerID := ""
	if gig.HiredUserID.Valid {
		workerID = gig.HiredUserID.UUID.String()
	}
	workflow, wfErr := s.workflowRepo.GetActiveHiredByGigID(ctx, gig.ID)
	if wfErr != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load workflow for completion")
	}
	if workflow == nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "active workflow required for completion")
	}
	quote, quoteErr := s.quoteRepo.GetByID(ctx, workflow.QuoteID)
	if quoteErr != nil || quote == nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load workflow quote for completion")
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
		Gig:       gig,
		Quote:       quote,
		Milestone: workflowMilestoneCard(updatedWorkflow, gig, quote, "Gig completed", "This gig was completed successfully."),
		GigEvent: &natspkg.GigEventPayload{
			Event:          natspkg.EventCompleted,
			GigID:          gig.ID.String(),
			QuoteID:          workflow.QuoteID.String(),
			ConversationID: conversationID.String(),
			PosterID:       gig.PosterID.String(),
			WorkerID:       workerID,
			GigTitle:       gig.Title,
		},
	}); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "enqueue workflow completion projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit complete tx")
	}

	gig.Status = models.GigStatusCompleted
	gig.CompletedAt = sql.NullTime{Time: time.Now(), Valid: true}
	log.Printf("[Gig] Gig %s completed by user %s", gig.ID, userID)
	return gig, nil
}

func (s *GigService) completeGigAndEmitForWorkflowAction(ctx context.Context, userID uuid.UUID, workflow *models.GigWorkflowInstance, gig *models.Gig, quote *models.Quote) (*models.Gig, error) {
	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin complete tx")
	}
	defer tx.Rollback()

	if err := s.gigRepo.MarkCompletedTx(ctx, tx, gig.ID); err != nil {
		if err == sql.ErrNoRows {
			return nil, errutil.ErrGigNotHired
		}
		return nil, errutil.WrapError(errutil.ErrInternal, "complete gig")
	}
	if err := s.orderRepo.CompleteByGigIDTx(ctx, tx, gig.ID); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "complete order")
	}

	workerID := ""
	if gig.HiredUserID.Valid {
		workerID = gig.HiredUserID.UUID.String()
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
		Gig:       gig,
		Quote:       quote,
		Milestone: workflowMilestoneCard(updatedWorkflow, gig, quote, "Gig completed", "This gig was completed successfully."),
		GigEvent: &natspkg.GigEventPayload{
			Event:          natspkg.EventCompleted,
			GigID:          gig.ID.String(),
			QuoteID:          gig.HiredQuoteID.UUID.String(),
			ConversationID: workflow.ConversationID.String(),
			PosterID:       gig.PosterID.String(),
			WorkerID:       workerID,
			GigTitle:       gig.Title,
		},
	}); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "enqueue workflow completion projection")
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit complete tx")
	}

	gig.Status = models.GigStatusCompleted
	gig.CompletedAt = sql.NullTime{Time: time.Now(), Valid: true}
	log.Printf("[Gig] Gig %s completed by user %s", gig.ID, userID)
	return gig, nil
}

func (s *GigService) GetRatingByID(ctx context.Context, userID uuid.UUID, ratingID uuid.UUID) (*models.Rating, error) {
	rating, err := s.ratingRepo.GetByID(ctx, ratingID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get rating")
	}
	if rating == nil {
		return nil, errutil.ErrNotFound
	}
	gig, err := s.gigRepo.GetByID(ctx, rating.GigID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get gig")
	}
	if gig == nil {
		return nil, errutil.ErrNotFound
	}
	if userID != rating.RaterID && userID != rating.RatedUserID && userID != gig.PosterID && (!gig.HiredUserID.Valid || userID != gig.HiredUserID.UUID) {
		return nil, errutil.ErrForbidden
	}
	return rating, nil
}
