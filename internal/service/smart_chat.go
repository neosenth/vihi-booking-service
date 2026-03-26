package service

import (
	"context"
	cryptorand "crypto/rand"
	"database/sql"
	"fmt"
	"log"
	"math/big"
	"strconv"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-job-service/internal/models"
	"git.xsenth.com/neosenth/vihi-job-service/internal/smartpayload"
	"github.com/google/uuid"
)

const (
	lifecycleKeyBidAccepted          = "bid_accepted"
	lifecycleKeyJobCard              = "job_card"
	lifecycleKeyHireConfirmation     = "hire_confirmation"
	lifecycleKeyHappyCodePoster      = "happy_code_poster_session"
	lifecycleKeyHappyCodeWorker      = "happy_code_worker_prompt"
	lifecycleKeyJobCompleted         = "job_completed"
	lifecycleKeyJobCancelled         = "job_cancelled"
	lifecycleKeyRatingRequestPrefix  = "rating_request:"
	lifecycleKeyRatingReceivedPrefix = "rating_received:"
)

type smartMessageEmission struct {
	JobID           uuid.UUID
	ConversationID  uuid.UUID
	SenderID        uuid.UUID
	RecipientID     uuid.UUID
	VisibleToUserID uuid.UUID
	SmartType       string
	LifecycleKey    string
	Payload         smartpayload.Payload
}

func nullString(value string) sql.NullString {
	value = strings.TrimSpace(value)
	return sql.NullString{String: value, Valid: value != ""}
}

func nullUUID(value uuid.UUID) uuid.NullUUID {
	if value == uuid.Nil {
		return uuid.NullUUID{}
	}
	return uuid.NullUUID{UUID: value, Valid: true}
}

func readableAmount(currency string, amount int64) string {
	currency = strings.TrimSpace(currency)
	if currency == "" {
		return strconv.FormatInt(amount, 10)
	}
	return fmt.Sprintf("%s %d", currency, amount)
}

func (s *JobService) counterpartUserID(job *models.Job, viewerID uuid.UUID) uuid.UUID {
	if job == nil {
		return uuid.Nil
	}
	switch {
	case viewerID == job.PosterID && job.HiredUserID.Valid:
		return job.HiredUserID.UUID
	case job.HiredUserID.Valid && viewerID == job.HiredUserID.UUID:
		return job.PosterID
	default:
		return job.PosterID
	}
}

func (s *JobService) sendAndPersistSmartMessage(ctx context.Context, emission smartMessageEmission) (*models.SmartMessage, error) {
	payloadBytes, err := emission.Payload.Marshal()
	if err != nil {
		return nil, fmt.Errorf("marshal smart payload: %w", err)
	}

	visibleTo := ""
	if emission.VisibleToUserID != uuid.Nil {
		visibleTo = emission.VisibleToUserID.String()
	}

	chatMsgID, err := s.chatClient.SendSmartMessage(
		ctx,
		emission.ConversationID.String(),
		emission.SenderID.String(),
		emission.RecipientID.String(),
		emission.SmartType,
		string(payloadBytes),
		emission.JobID.String(),
		visibleTo,
	)
	if err != nil {
		log.Printf("[SmartMsg] WARNING: failed to send %s: %v", emission.SmartType, err)
	}

	var chatMsgUUID uuid.NullUUID
	if chatMsgID != "" {
		if parsed, parseErr := uuid.Parse(chatMsgID); parseErr == nil {
			chatMsgUUID = uuid.NullUUID{UUID: parsed, Valid: true}
		}
	}

	msg := &models.SmartMessage{
		JobID:            emission.JobID,
		ConversationID:   emission.ConversationID,
		ChatMessageID:    chatMsgUUID,
		Type:             emission.SmartType,
		SenderID:         emission.SenderID,
		Payload:          models.JSONB(payloadBytes),
		Status:           nullString(models.SmartMessageStatusPending),
		LifecycleKey:     nullString(emission.LifecycleKey),
		VisibleToUserID:  nullUUID(emission.VisibleToUserID),
		InteractionState: nullString(emission.Payload.InteractionState),
	}
	created, createErr := s.smartMsgRepo.Create(ctx, msg)
	if createErr != nil {
		return nil, createErr
	}
	return created, nil
}

func (s *JobService) upsertSmartMessage(ctx context.Context, emission smartMessageEmission) (*models.SmartMessage, error) {
	if emission.LifecycleKey == "" {
		return s.sendAndPersistSmartMessage(ctx, emission)
	}

	existing, err := s.smartMsgRepo.ListByJobAndLifecycleKeys(ctx, emission.JobID, []string{emission.LifecycleKey})
	if err != nil {
		return nil, err
	}
	if len(existing) == 0 {
		return s.sendAndPersistSmartMessage(ctx, emission)
	}

	payloadBytes, err := emission.Payload.Marshal()
	if err != nil {
		return nil, fmt.Errorf("marshal smart payload: %w", err)
	}
	current := existing[len(existing)-1]
	if err := s.smartMsgRepo.ReplacePayload(ctx, current.ID, models.JSONB(payloadBytes), emission.Payload.InteractionState); err != nil {
		return nil, err
	}
	if current.ChatMessageID.Valid {
		if _, err := s.chatClient.UpdateSmartMessagePayload(
			ctx,
			current.ConversationID.String(),
			current.ChatMessageID.UUID.String(),
			string(payloadBytes),
		); err != nil {
			log.Printf("[SmartMsg] WARNING: failed to patch existing %s chat row: %v", emission.SmartType, err)
		}
	}
	current.Payload = models.JSONB(payloadBytes)
	current.InteractionState = nullString(emission.Payload.InteractionState)
	return current, nil
}

func (s *JobService) patchSmartMessages(ctx context.Context, jobID uuid.UUID, lifecycleKeys []string, state string, actions []smartpayload.Action) {
	msgs, err := s.smartMsgRepo.ListByJobAndLifecycleKeys(ctx, jobID, lifecycleKeys)
	if err != nil {
		log.Printf("[SmartMsg] WARNING: list patch candidates job=%s lifecycle=%v err=%v", jobID, lifecycleKeys, err)
		return
	}
	if len(msgs) == 0 {
		return
	}
	merge := string(smartpayload.MergePatchForState(state, actions))
	for _, msg := range msgs {
		if err := s.smartMsgRepo.UpdateInteractionState(ctx, msg.ID, state); err != nil {
			log.Printf("[SmartMsg] WARNING: update interaction_state id=%s err=%v", msg.ID, err)
		}
		if msg.ChatMessageID.Valid {
			if _, err := s.chatClient.UpdateSmartMessagePayload(
				ctx,
				msg.ConversationID.String(),
				msg.ChatMessageID.UUID.String(),
				merge,
			); err != nil {
				log.Printf("[SmartMsg] WARNING: patch chat row lifecycle=%s err=%v", msg.LifecycleKey.String, err)
			}
		}
	}
}

func (s *JobService) emitBidAcceptedSmartMessage(ctx context.Context, job *models.Job, bid *models.Bid, conversationID string, senderID uuid.UUID) {
	convUUID, err := uuid.Parse(conversationID)
	if err != nil {
		return
	}
	payload := smartpayload.Payload{
		UiTemplateID:     models.SmartMessageTypeBidAcceptedV1,
		Title:            "Bid accepted",
		Body:             fmt.Sprintf("Your bid for %s has been accepted.", job.Title),
		InteractionState: smartpayload.StateInfo,
		ClientActions: []smartpayload.Action{
			{Key: smartpayload.ActionOpenJob, Label: "Open Job", Style: smartpayload.ActionStyleSecondary},
		},
		DataHooks: map[string]string{
			"job_id":          job.ID.String(),
			"bid_id":          bid.ID.String(),
			"conversation_id": conversationID,
			"job_title":       job.Title,
		},
		Attributes: []smartpayload.Attribute{
			{Label: "Bid", Value: readableAmount(bid.Currency, bid.Amount)},
		},
	}
	if _, err := s.sendAndPersistSmartMessage(ctx, smartMessageEmission{
		JobID:          job.ID,
		ConversationID: convUUID,
		SenderID:       senderID,
		RecipientID:    bid.BidderID,
		SmartType:      models.SmartMessageTypeBidAcceptedV1,
		LifecycleKey:   lifecycleKeyBidAccepted,
		Payload:        payload,
	}); err != nil {
		log.Printf("[SmartMsg] WARNING: persist bid_accepted_v1 failed: %v", err)
	}
}

func (s *JobService) createJobCardSmartMessage(ctx context.Context, job *models.Job, bid *models.Bid, conversationID string, senderID uuid.UUID) {
	convUUID, err := uuid.Parse(conversationID)
	if err != nil {
		return
	}
	payload := smartpayload.Payload{
		UiTemplateID:     models.SmartMessageTypeJobCardV1,
		Title:            job.Title,
		Body:             "Job summary",
		InteractionState: smartpayload.StateInfo,
		ClientActions: []smartpayload.Action{
			{Key: smartpayload.ActionOpenJob, Label: "Open Job", Style: smartpayload.ActionStyleSecondary},
		},
		DataHooks: map[string]string{
			"job_id":          job.ID.String(),
			"bid_id":          bid.ID.String(),
			"conversation_id": conversationID,
			"job_title":       job.Title,
			"currency":        job.Currency,
			"amount":          strconv.FormatInt(bid.Amount, 10),
		},
		Attributes: []smartpayload.Attribute{
			{Label: "Bid", Value: readableAmount(bid.Currency, bid.Amount)},
			{Label: "Estimated", Value: readableAmount(job.Currency, job.EstimatedPrice.Int64)},
		},
	}
	if _, err := s.sendAndPersistSmartMessage(ctx, smartMessageEmission{
		JobID:          job.ID,
		ConversationID: convUUID,
		SenderID:       senderID,
		RecipientID:    bid.BidderID,
		SmartType:      models.SmartMessageTypeJobCardV1,
		LifecycleKey:   lifecycleKeyJobCard,
		Payload:        payload,
	}); err != nil {
		log.Printf("[SmartMsg] WARNING: persist job_card_v1 failed: %v", err)
	}
}

func (s *JobService) sendHireConfirmationSmartMessage(ctx context.Context, job *models.Job, bid *models.Bid, senderID uuid.UUID) {
	if !bid.ConversationID.Valid {
		return
	}
	payload := smartpayload.Payload{
		UiTemplateID:     models.SmartMessageTypeHireConfirmationV1,
		Title:            "You are hired",
		Body:             "Review the order details and acknowledge to continue.",
		InteractionState: smartpayload.StatePending,
		ClientActions: []smartpayload.Action{
			{Key: smartpayload.ActionAcknowledgeHire, Label: "Acknowledge", Style: smartpayload.ActionStylePrimary},
			{Key: smartpayload.ActionOpenJob, Label: "Open Job", Style: smartpayload.ActionStyleSecondary},
		},
		DataHooks: map[string]string{
			"job_id":               job.ID.String(),
			"bid_id":               bid.ID.String(),
			"conversation_id":      bid.ConversationID.UUID.String(),
			"counterparty_user_id": job.PosterID.String(),
			"currency":             bid.Currency,
			"amount":               strconv.FormatInt(bid.Amount, 10),
			"job_title":            job.Title,
		},
		Attributes: []smartpayload.Attribute{
			{Label: "Agreed Amount", Value: readableAmount(bid.Currency, bid.Amount)},
		},
	}
	if _, err := s.sendAndPersistSmartMessage(ctx, smartMessageEmission{
		JobID:          job.ID,
		ConversationID: bid.ConversationID.UUID,
		SenderID:       senderID,
		RecipientID:    bid.BidderID,
		SmartType:      models.SmartMessageTypeHireConfirmationV1,
		LifecycleKey:   lifecycleKeyHireConfirmation,
		Payload:        payload,
	}); err != nil {
		log.Printf("[SmartMsg] WARNING: persist hire_confirmation_v1 failed: %v", err)
	}
}

func (s *JobService) emitHappyCodePosterSessionSmartMessage(ctx context.Context, job *models.Job, conversationID uuid.UUID, order *models.JobOrder) {
	actions := []smartpayload.Action{
		{Key: smartpayload.ActionIssueHappyCode, Label: "Issue Happy Code", Style: smartpayload.ActionStylePrimary},
	}
	body := "Issue the happy code when the worker is ready to complete the job."
	dataHooks := map[string]string{
		"job_id":               job.ID.String(),
		"conversation_id":      conversationID.String(),
		"counterparty_user_id": order.WorkerID.String(),
		"job_title":            job.Title,
	}
	if order.HappyCode.Valid && strings.TrimSpace(order.HappyCode.String) != "" {
		actions = []smartpayload.Action{
			{Key: smartpayload.ActionFetchHappyCodeForPoster, Label: "View Code", Style: smartpayload.ActionStylePrimary},
			{Key: smartpayload.ActionRegenerateHappyCode, Label: "Regenerate", Style: smartpayload.ActionStyleSecondary},
			{Key: smartpayload.ActionResendHappyCodePush, Label: "Resend Prompt", Style: smartpayload.ActionStyleSecondary},
		}
		body = "Use the actions below to view, regenerate, or resend the happy code."
	}
	payload := smartpayload.Payload{
		UiTemplateID:     models.SmartMessageTypeHappyCodePosterSessionV1,
		Title:            "Happy code",
		Body:             body,
		InteractionState: smartpayload.StatePending,
		ClientActions:    actions,
		DataHooks:        dataHooks,
	}
	if _, err := s.upsertSmartMessage(ctx, smartMessageEmission{
		JobID:           job.ID,
		ConversationID:  conversationID,
		SenderID:        order.WorkerID,
		RecipientID:     job.PosterID,
		VisibleToUserID: job.PosterID,
		SmartType:       models.SmartMessageTypeHappyCodePosterSessionV1,
		LifecycleKey:    lifecycleKeyHappyCodePoster,
		Payload:         payload,
	}); err != nil {
		log.Printf("[SmartMsg] WARNING: persist happy_code_poster_session_v1 failed: %v", err)
	}
}

func (s *JobService) emitHappyCodeWorkerPromptSmartMessage(ctx context.Context, job *models.Job, conversationID uuid.UUID, order *models.JobOrder) {
	payload := smartpayload.Payload{
		UiTemplateID:     models.SmartMessageTypeHappyCodeWorkerPromptV1,
		Title:            "Complete with happy code",
		Body:             "Ask the client for the happy code to complete the job.",
		InteractionState: smartpayload.StatePending,
		ClientActions: []smartpayload.Action{
			{Key: smartpayload.ActionOpenCompleteJobWithCodeSheet, Label: "Enter Code", Style: smartpayload.ActionStylePrimary},
			{Key: smartpayload.ActionOpenJob, Label: "Open Job", Style: smartpayload.ActionStyleSecondary},
		},
		DataHooks: map[string]string{
			"job_id":               job.ID.String(),
			"conversation_id":      conversationID.String(),
			"counterparty_user_id": job.PosterID.String(),
			"job_title":            job.Title,
		},
	}
	if _, err := s.upsertSmartMessage(ctx, smartMessageEmission{
		JobID:           job.ID,
		ConversationID:  conversationID,
		SenderID:        job.PosterID,
		RecipientID:     order.WorkerID,
		VisibleToUserID: order.WorkerID,
		SmartType:       models.SmartMessageTypeHappyCodeWorkerPromptV1,
		LifecycleKey:    lifecycleKeyHappyCodeWorker,
		Payload:         payload,
	}); err != nil {
		log.Printf("[SmartMsg] WARNING: persist happy_code_worker_prompt_v1 failed: %v", err)
	}
}

func (s *JobService) emitJobCompletedSmartMessage(ctx context.Context, job *models.Job, conversationID uuid.UUID, order *models.JobOrder, completedBy uuid.UUID) {
	_ = order
	payload := smartpayload.Payload{
		UiTemplateID:     models.SmartMessageTypeJobCompletedV1,
		Title:            "Job completed",
		Body:             "This job is now complete.",
		InteractionState: smartpayload.StateInfo,
		ClientActions: []smartpayload.Action{
			{Key: smartpayload.ActionOpenJob, Label: "Open Job", Style: smartpayload.ActionStyleSecondary},
		},
		DataHooks: map[string]string{
			"job_id":               job.ID.String(),
			"conversation_id":      conversationID.String(),
			"counterparty_user_id": s.counterpartUserID(job, completedBy).String(),
			"job_title":            job.Title,
		},
	}
	if _, err := s.sendAndPersistSmartMessage(ctx, smartMessageEmission{
		JobID:          job.ID,
		ConversationID: conversationID,
		SenderID:       completedBy,
		RecipientID:    s.counterpartUserID(job, completedBy),
		SmartType:      models.SmartMessageTypeJobCompletedV1,
		LifecycleKey:   lifecycleKeyJobCompleted,
		Payload:        payload,
	}); err != nil {
		log.Printf("[SmartMsg] WARNING: persist job_completed_v1 failed: %v", err)
	}
}

func (s *JobService) emitJobCancelledSmartMessage(ctx context.Context, job *models.Job, conversationID uuid.UUID, order *models.JobOrder, cancelledBy uuid.UUID, cancelledLabel string) {
	_ = order
	body := "The job was cancelled."
	if strings.TrimSpace(cancelledLabel) != "" {
		body = fmt.Sprintf("The job was cancelled by %s.", cancelledLabel)
	}
	payload := smartpayload.Payload{
		UiTemplateID:     models.SmartMessageTypeJobCancelledV1,
		Title:            "Job cancelled",
		Body:             body,
		InteractionState: smartpayload.StateInfo,
		ClientActions: []smartpayload.Action{
			{Key: smartpayload.ActionOpenJob, Label: "Open Job", Style: smartpayload.ActionStyleSecondary},
		},
		DataHooks: map[string]string{
			"job_id":               job.ID.String(),
			"conversation_id":      conversationID.String(),
			"counterparty_user_id": s.counterpartUserID(job, cancelledBy).String(),
			"job_title":            job.Title,
		},
	}
	if _, err := s.sendAndPersistSmartMessage(ctx, smartMessageEmission{
		JobID:          job.ID,
		ConversationID: conversationID,
		SenderID:       cancelledBy,
		RecipientID:    s.counterpartUserID(job, cancelledBy),
		SmartType:      models.SmartMessageTypeJobCancelledV1,
		LifecycleKey:   lifecycleKeyJobCancelled,
		Payload:        payload,
	}); err != nil {
		log.Printf("[SmartMsg] WARNING: persist job_cancelled_v1 failed: %v", err)
	}
}

func ratingRequestLifecycleKey(userID uuid.UUID) string {
	return lifecycleKeyRatingRequestPrefix + userID.String()
}

func ratingReceivedLifecycleKey(ratingID uuid.UUID) string {
	return lifecycleKeyRatingReceivedPrefix + ratingID.String()
}

func (s *JobService) emitRatingRequestSmartMessage(ctx context.Context, job *models.Job, conversationID uuid.UUID, viewerID uuid.UUID) {
	counterpartyID := s.counterpartUserID(job, viewerID)
	payload := smartpayload.Payload{
		UiTemplateID:     models.SmartMessageTypeJobRatingRequestV1,
		Title:            "Rate this job",
		Body:             "Your review helps the other participant build trust.",
		InteractionState: smartpayload.StatePending,
		ClientActions: []smartpayload.Action{
			{Key: smartpayload.ActionOpenRatingSheet, Label: "Rate Now", Style: smartpayload.ActionStylePrimary},
		},
		DataHooks: map[string]string{
			"job_id":               job.ID.String(),
			"conversation_id":      conversationID.String(),
			"counterparty_user_id": counterpartyID.String(),
			"job_title":            job.Title,
		},
	}
	if _, err := s.upsertSmartMessage(ctx, smartMessageEmission{
		JobID:           job.ID,
		ConversationID:  conversationID,
		SenderID:        counterpartyID,
		RecipientID:     viewerID,
		VisibleToUserID: viewerID,
		SmartType:       models.SmartMessageTypeJobRatingRequestV1,
		LifecycleKey:    ratingRequestLifecycleKey(viewerID),
		Payload:         payload,
	}); err != nil {
		log.Printf("[SmartMsg] WARNING: persist job_rating_request_v1 failed: %v", err)
	}
}

func (s *JobService) emitRatingReceivedNotice(ctx context.Context, job *models.Job, conversationID uuid.UUID, rating *models.Rating) {
	payload := smartpayload.Payload{
		UiTemplateID:     models.SmartMessageTypeJobRatingReceivedNoticeV1,
		Title:            "New rating received",
		Body:             "A new review is available for this job.",
		InteractionState: smartpayload.StateInfo,
		ClientActions: []smartpayload.Action{
			{Key: smartpayload.ActionOpenRatingDetail, Label: "View Rating", Style: smartpayload.ActionStyleSecondary},
		},
		DataHooks: map[string]string{
			"job_id":               job.ID.String(),
			"conversation_id":      conversationID.String(),
			"rating_id":            rating.ID.String(),
			"counterparty_user_id": rating.RaterID.String(),
			"job_title":            job.Title,
		},
		Attributes: []smartpayload.Attribute{
			{Label: "Score", Value: strconv.Itoa(rating.Score)},
		},
	}
	if _, err := s.sendAndPersistSmartMessage(ctx, smartMessageEmission{
		JobID:           job.ID,
		ConversationID:  conversationID,
		SenderID:        rating.RaterID,
		RecipientID:     rating.RatedUserID,
		VisibleToUserID: rating.RatedUserID,
		SmartType:       models.SmartMessageTypeJobRatingReceivedNoticeV1,
		LifecycleKey:    ratingReceivedLifecycleKey(rating.ID),
		Payload:         payload,
	}); err != nil {
		log.Printf("[SmartMsg] WARNING: persist job_rating_received_notice_v1 failed: %v", err)
	}
}

func (s *JobService) loadOrderAndConversation(ctx context.Context, job *models.Job) (*models.JobOrder, uuid.UUID, *models.Bid, error) {
	if job == nil || !job.HiredBidID.Valid {
		return nil, uuid.Nil, nil, fmt.Errorf("job missing hired bid")
	}
	order, err := s.orderRepo.GetByJobID(ctx, job.ID)
	if err != nil {
		return nil, uuid.Nil, nil, err
	}
	if order == nil {
		return nil, uuid.Nil, nil, fmt.Errorf("job order not found")
	}
	bid, err := s.bidRepo.GetByID(ctx, job.HiredBidID.UUID)
	if err != nil {
		return nil, uuid.Nil, nil, err
	}
	if bid == nil || !bid.ConversationID.Valid {
		return nil, uuid.Nil, nil, fmt.Errorf("hired bid conversation not found")
	}
	return order, bid.ConversationID.UUID, bid, nil
}

func generateHappyCode() string {
	max := big.NewInt(10000)
	n, err := cryptorand.Int(cryptorand.Reader, max)
	if err != nil {
		fallback := time.Now().UTC().UnixNano() % 10000
		if fallback < 0 {
			fallback = -fallback
		}
		return fmt.Sprintf("%04d", fallback)
	}
	return fmt.Sprintf("%04d", n.Int64())
}
