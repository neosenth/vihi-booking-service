package handler

import (
	"database/sql"
	"time"

	jobv1 "git.xsenth.com/neosenth/vihi-gen-go/job/v1"
	"git.xsenth.com/neosenth/vihi-job-service/internal/models"
	"git.xsenth.com/neosenth/vihi-job-service/internal/service"
	"github.com/google/uuid"
)

// ================== MODEL → PROTO ==================

func jobToProto(j *models.Job) *jobv1.Job {
	if j == nil {
		return nil
	}
	pb := &jobv1.Job{
		Id:               j.ID.String(),
		VideoId:          j.VideoID.String(),
		PosterId:         j.PosterID.String(),
		Title:            j.Title,
		Tags:             []string(j.Tags),
		JobType:          jobTypeToProto(j.JobType),
		Urgency:          jobUrgencyToProto(j.Urgency),
		Currency:         j.Currency,
		Status:           jobStatusToProto(j.Status),
		TotalBidCount:    int32(j.TotalBidCount),
		AcceptedBidCount: int32(j.AcceptedBidCount),
		CreatedAt:        j.CreatedAt.Unix(),
		UpdatedAt:        j.UpdatedAt.Unix(),
	}
	if j.Description.Valid {
		pb.Description = j.Description.String
	}
	if j.EstimatedPrice.Valid {
		pb.EstimatedPrice = j.EstimatedPrice.Int64
	}
	if j.AcceptedPrice.Valid {
		pb.AcceptedPrice = j.AcceptedPrice.Int64
	}
	if j.LocationLat.Valid {
		pb.LocationLat = j.LocationLat.Float64
	}
	if j.LocationLng.Valid {
		pb.LocationLng = j.LocationLng.Float64
	}
	if j.LocationName.Valid {
		pb.LocationName = j.LocationName.String
	}
	if j.ServiceRadiusKm.Valid {
		pb.ServiceRadiusKm = j.ServiceRadiusKm.Float64
	}
	if j.Deadline.Valid {
		pb.Deadline = j.Deadline.Time.Unix()
	}
	if j.JobStartBy.Valid {
		pb.JobStartBy = j.JobStartBy.Time.Unix()
	}
	if j.JobEndBy.Valid {
		pb.JobEndBy = j.JobEndBy.Time.Unix()
	}
	if j.EstimatedDuration.Valid {
		pb.EstimatedDuration = j.EstimatedDuration.String
	}
	if j.HiredBidID.Valid {
		pb.HiredBidId = j.HiredBidID.UUID.String()
	}
	if j.HiredUserID.Valid {
		pb.HiredUserId = j.HiredUserID.UUID.String()
	}
	return pb
}

func bidToProto(b *models.Bid) *jobv1.Bid {
	if b == nil {
		return nil
	}
	pb := &jobv1.Bid{
		Id:        b.ID.String(),
		JobId:     b.JobID.String(),
		BidderId:  b.BidderID.String(),
		Amount:    b.Amount,
		Currency:  b.Currency,
		Status:    bidStatusToProto(b.Status),
		CreatedAt: b.CreatedAt.Unix(),
		UpdatedAt: b.UpdatedAt.Unix(),
	}
	if b.Pitch.Valid {
		pb.Pitch = b.Pitch.String
	}
	if b.StartDate.Valid {
		pb.StartDate = b.StartDate.Time.Unix()
	}
	if b.CompletionDate.Valid {
		pb.CompletionDate = b.CompletionDate.Time.Unix()
	}
	if b.ConversationID.Valid {
		pb.ConversationId = b.ConversationID.UUID.String()
	}
	return pb
}

func quotaToProto(q *models.BidQuota) *jobv1.BidQuota {
	if q == nil {
		return nil
	}
	// Reset time = start of next day UTC
	tomorrow := q.QuotaDate.AddDate(0, 0, 1)
	return &jobv1.BidQuota{
		DailyLimit: int32(q.DailyLimit),
		UsedToday:  int32(q.UsedCount),
		Remaining:  int32(q.Remaining()),
		ResetsAt:   tomorrow.Unix(),
	}
}

func jobPostingQuotaToProto(q *models.JobPostingQuota) *jobv1.JobPostingQuota {
	if q == nil {
		return nil
	}
	return &jobv1.JobPostingQuota{
		DailyLimit:         int32(q.DailyLimit),
		UsedToday:          int32(q.UsedToday),
		ActiveReservations: int32(q.ActiveReservations),
		Remaining:          int32(q.Remaining),
		ResetsAt:           q.ResetsAt.Unix(),
	}
}

func jobsToProto(jobs []*models.Job) []*jobv1.Job {
	result := make([]*jobv1.Job, 0, len(jobs))
	for _, j := range jobs {
		result = append(result, jobToProto(j))
	}
	return result
}

func bidsToProto(bids []*models.Bid) []*jobv1.Bid {
	result := make([]*jobv1.Bid, 0, len(bids))
	for _, b := range bids {
		result = append(result, bidToProto(b))
	}
	return result
}

// ================== PROTO → MODEL ==================

func createJobRequestToModel(req *jobv1.CreateJobRequest) *models.Job {
	j := &models.Job{
		VideoID: uuid.MustParse(req.VideoId),
		Title:   req.Title,
		Tags:    models.StringArray(req.Tags),
		JobType: jobTypeFromProto(req.JobType),
		Urgency: jobUrgencyFromProto(req.Urgency),
	}
	if req.Description != "" {
		j.Description = sql.NullString{String: req.Description, Valid: true}
	}
	if req.Currency != "" {
		j.Currency = req.Currency
	}
	j.EstimatedPrice = sql.NullInt64{Int64: req.EstimatedPrice, Valid: req.EstimatedPrice > 0}
	if req.LocationLat != 0 {
		j.LocationLat = sql.NullFloat64{Float64: req.LocationLat, Valid: true}
	}
	if req.LocationLng != 0 {
		j.LocationLng = sql.NullFloat64{Float64: req.LocationLng, Valid: true}
	}
	if req.LocationName != "" {
		j.LocationName = sql.NullString{String: req.LocationName, Valid: true}
	}
	if req.ServiceRadiusKm > 0 {
		j.ServiceRadiusKm = sql.NullFloat64{Float64: req.ServiceRadiusKm, Valid: true}
	}
	if req.Deadline > 0 {
		j.Deadline = sql.NullTime{Time: time.Unix(req.Deadline, 0), Valid: true}
	}
	if req.JobStartBy > 0 {
		j.JobStartBy = sql.NullTime{Time: time.Unix(req.JobStartBy, 0), Valid: true}
	}
	if req.JobEndBy > 0 {
		j.JobEndBy = sql.NullTime{Time: time.Unix(req.JobEndBy, 0), Valid: true}
	}
	if req.EstimatedDuration != "" {
		j.EstimatedDuration = sql.NullString{String: req.EstimatedDuration, Valid: true}
	}
	return j
}

func updateJobRequestToModel(req *jobv1.UpdateJobRequest, existing *models.Job) *models.Job {
	j := *existing // copy

	if req.Title != nil {
		j.Title = *req.Title
	}
	if req.Description != nil {
		j.Description = sql.NullString{String: *req.Description, Valid: true}
	}
	if len(req.Tags) > 0 {
		j.Tags = models.StringArray(req.Tags)
	}
	if req.JobType != nil {
		j.JobType = jobTypeFromProto(*req.JobType)
	}
	if req.Urgency != nil {
		j.Urgency = jobUrgencyFromProto(*req.Urgency)
	}
	if req.EstimatedPrice != nil {
		j.EstimatedPrice = sql.NullInt64{Int64: *req.EstimatedPrice, Valid: true}
	}
	if req.Currency != nil {
		j.Currency = *req.Currency
	}
	if req.LocationLat != nil {
		j.LocationLat = sql.NullFloat64{Float64: *req.LocationLat, Valid: true}
	}
	if req.LocationLng != nil {
		j.LocationLng = sql.NullFloat64{Float64: *req.LocationLng, Valid: true}
	}
	if req.LocationName != nil {
		j.LocationName = sql.NullString{String: *req.LocationName, Valid: true}
	}
	if req.ServiceRadiusKm != nil {
		j.ServiceRadiusKm = sql.NullFloat64{Float64: *req.ServiceRadiusKm, Valid: true}
	}
	if req.Deadline != nil {
		j.Deadline = sql.NullTime{Time: time.Unix(*req.Deadline, 0), Valid: true}
	}
	if req.JobStartBy != nil {
		j.JobStartBy = sql.NullTime{Time: time.Unix(*req.JobStartBy, 0), Valid: true}
	}
	if req.JobEndBy != nil {
		j.JobEndBy = sql.NullTime{Time: time.Unix(*req.JobEndBy, 0), Valid: true}
	}
	if req.EstimatedDuration != nil {
		j.EstimatedDuration = sql.NullString{String: *req.EstimatedDuration, Valid: true}
	}
	return &j
}

func placeBidRequestToModel(req *jobv1.PlaceBidRequest) *models.Bid {
	b := &models.Bid{
		JobID:  uuid.MustParse(req.JobId),
		Amount: req.Amount,
		Status: models.BidStatusPending,
	}
	if req.Pitch != "" {
		b.Pitch = sql.NullString{String: req.Pitch, Valid: true}
	}
	if req.StartDate > 0 {
		b.StartDate = sql.NullTime{Time: time.Unix(req.StartDate, 0), Valid: true}
	}
	if req.CompletionDate > 0 {
		b.CompletionDate = sql.NullTime{Time: time.Unix(req.CompletionDate, 0), Valid: true}
	}
	return b
}

// ================== ENUM CONVERSIONS ==================

func jobStatusToProto(s string) jobv1.JobStatus {
	switch s {
	case models.JobStatusOpen:
		return jobv1.JobStatus_JOB_STATUS_OPEN
	case models.JobStatusHired:
		return jobv1.JobStatus_JOB_STATUS_HIRED
	case models.JobStatusCompleted:
		return jobv1.JobStatus_JOB_STATUS_COMPLETED
	case models.JobStatusCancelled:
		return jobv1.JobStatus_JOB_STATUS_CANCELLED
	case models.JobStatusExpired:
		return jobv1.JobStatus_JOB_STATUS_EXPIRED
	default:
		return jobv1.JobStatus_JOB_STATUS_UNSPECIFIED
	}
}

func jobStatusFromProto(s jobv1.JobStatus) string {
	switch s {
	case jobv1.JobStatus_JOB_STATUS_OPEN:
		return models.JobStatusOpen
	case jobv1.JobStatus_JOB_STATUS_HIRED:
		return models.JobStatusHired
	case jobv1.JobStatus_JOB_STATUS_COMPLETED:
		return models.JobStatusCompleted
	case jobv1.JobStatus_JOB_STATUS_CANCELLED:
		return models.JobStatusCancelled
	case jobv1.JobStatus_JOB_STATUS_EXPIRED:
		return models.JobStatusExpired
	default:
		return ""
	}
}

func jobTypeToProto(s string) jobv1.JobType {
	switch s {
	case models.JobTypeOnSite:
		return jobv1.JobType_JOB_TYPE_ON_SITE
	case models.JobTypeRemote:
		return jobv1.JobType_JOB_TYPE_REMOTE
	case models.JobTypeHybrid:
		return jobv1.JobType_JOB_TYPE_HYBRID
	default:
		return jobv1.JobType_JOB_TYPE_UNSPECIFIED
	}
}

func jobTypeFromProto(t jobv1.JobType) string {
	switch t {
	case jobv1.JobType_JOB_TYPE_ON_SITE:
		return models.JobTypeOnSite
	case jobv1.JobType_JOB_TYPE_REMOTE:
		return models.JobTypeRemote
	case jobv1.JobType_JOB_TYPE_HYBRID:
		return models.JobTypeHybrid
	default:
		return models.JobTypeOnSite
	}
}

func jobUrgencyToProto(s string) jobv1.JobUrgency {
	switch s {
	case models.JobUrgencyNormal:
		return jobv1.JobUrgency_JOB_URGENCY_NORMAL
	case models.JobUrgencyUrgent:
		return jobv1.JobUrgency_JOB_URGENCY_URGENT
	case models.JobUrgencyFlexible:
		return jobv1.JobUrgency_JOB_URGENCY_FLEXIBLE
	default:
		return jobv1.JobUrgency_JOB_URGENCY_UNSPECIFIED
	}
}

func jobUrgencyFromProto(u jobv1.JobUrgency) string {
	switch u {
	case jobv1.JobUrgency_JOB_URGENCY_NORMAL:
		return models.JobUrgencyNormal
	case jobv1.JobUrgency_JOB_URGENCY_URGENT:
		return models.JobUrgencyUrgent
	case jobv1.JobUrgency_JOB_URGENCY_FLEXIBLE:
		return models.JobUrgencyFlexible
	default:
		return models.JobUrgencyNormal
	}
}

func bidStatusToProto(s string) jobv1.BidStatus {
	switch s {
	case models.BidStatusPending:
		return jobv1.BidStatus_BID_STATUS_PENDING
	case models.BidStatusAccepted:
		return jobv1.BidStatus_BID_STATUS_ACCEPTED
	case models.BidStatusRejected:
		return jobv1.BidStatus_BID_STATUS_REJECTED
	case models.BidStatusWithdrawn:
		return jobv1.BidStatus_BID_STATUS_WITHDRAWN
	case models.BidStatusHired:
		return jobv1.BidStatus_BID_STATUS_HIRED
	default:
		return jobv1.BidStatus_BID_STATUS_UNSPECIFIED
	}
}

func orderStatusToProto(s string) jobv1.OrderStatus {
	switch s {
	case models.OrderStatusActive:
		return jobv1.OrderStatus_ORDER_STATUS_ACTIVE
	case models.OrderStatusCompleted:
		return jobv1.OrderStatus_ORDER_STATUS_COMPLETED
	case models.OrderStatusCancelledByPoster:
		return jobv1.OrderStatus_ORDER_STATUS_CANCELLED_BY_POSTER
	case models.OrderStatusCancelledByWorker:
		return jobv1.OrderStatus_ORDER_STATUS_CANCELLED_BY_WORKER
	default:
		return jobv1.OrderStatus_ORDER_STATUS_UNSPECIFIED
	}
}

func orderStatusFromProto(s jobv1.OrderStatus) string {
	switch s {
	case jobv1.OrderStatus_ORDER_STATUS_ACTIVE:
		return models.OrderStatusActive
	case jobv1.OrderStatus_ORDER_STATUS_COMPLETED:
		return models.OrderStatusCompleted
	case jobv1.OrderStatus_ORDER_STATUS_CANCELLED_BY_POSTER:
		return models.OrderStatusCancelledByPoster
	case jobv1.OrderStatus_ORDER_STATUS_CANCELLED_BY_WORKER:
		return models.OrderStatusCancelledByWorker
	default:
		return ""
	}
}

func orderToProto(o *models.JobOrder) *jobv1.JobOrder {
	if o == nil {
		return nil
	}
	pb := &jobv1.JobOrder{
		Id:             o.ID.String(),
		JobId:          o.JobID.String(),
		PosterId:       o.PosterID.String(),
		WorkerId:       o.WorkerID.String(),
		HiredBidId:     o.HiredBidID.String(),
		EstimatedPrice: o.EstimatedPrice,
		AcceptedPrice:  o.AcceptedPrice,
		Currency:       o.Currency,
		Status:         orderStatusToProto(o.Status),
		CreatedAt:      o.CreatedAt.Unix(),
		UpdatedAt:      o.UpdatedAt.Unix(),
	}
	if o.ClosedAt.Valid {
		pb.ClosedAt = o.ClosedAt.Time.Unix()
	}
	if o.WorkerAcknowledgedAt.Valid {
		pb.WorkerAcknowledgedAt = o.WorkerAcknowledgedAt.Time.Unix()
	}
	if o.HappyCode.Valid {
		pb.HappyCode = o.HappyCode.String
	}
	if o.HappyCodeIssuedAt.Valid {
		pb.HappyCodeIssuedAt = o.HappyCodeIssuedAt.Time.Unix()
	}
	if o.HappyCodeLastSentAt.Valid {
		pb.HappyCodeLastSentAt = o.HappyCodeLastSentAt.Time.Unix()
	}
	return pb
}

func ordersToProto(orders []*models.JobOrder) []*jobv1.JobOrder {
	out := make([]*jobv1.JobOrder, 0, len(orders))
	for _, o := range orders {
		out = append(out, orderToProto(o))
	}
	return out
}

// chatJobRibbonEntryToProto converts service ChatJobRibbonEntry to proto ChatJobRibbonItem.
func chatJobRibbonEntryToProto(e *service.ChatJobRibbonEntry) *jobv1.ChatJobRibbonItem {
	if e == nil {
		return nil
	}
	return &jobv1.ChatJobRibbonItem{
		JobId:                e.JobID,
		BidId:                e.BidID,
		Title:                e.Title,
		Description:          e.Description,
		TruncatedDescription: e.TruncatedDesc,
		StatusLabel:          e.StatusLabel,
		MediaUrl:             e.MediaURL,
		VideoId:              e.VideoID,
		IsUrgent:             e.IsUrgent,
		LocationName:         e.LocationName,
		ScheduledTime:        e.ScheduledTime,
		Price:                e.Price,
		Currency:             e.Currency,
		CanCancel:            e.CanCancel,
		CanStart:             e.CanStart,
		CanMarkDone:          e.CanMarkDone,
		CanHire:              e.CanHire,
		CanReject:            e.CanReject,
		IsPoster:             e.IsPoster,
	}
}

// ================== SMART MESSAGE CONVERTERS ==================

func smartMessageToProto(m *models.SmartMessage) *jobv1.SmartMessage {
	if m == nil {
		return nil
	}
	pb := &jobv1.SmartMessage{
		Id:             m.ID.String(),
		JobId:          m.JobID.String(),
		ConversationId: m.ConversationID.String(),
		Type:           smartMessageTypeToProto(m.Type),
		SenderId:       m.SenderID.String(),
		PayloadJson:    string(m.Payload),
		CreatedAt:      m.CreatedAt.Unix(),
	}
	if m.ChatMessageID.Valid {
		pb.ChatMessageId = m.ChatMessageID.UUID.String()
	}
	if m.Status.Valid {
		pb.Status = smartMessageStatusToProto(m.Status.String)
	}
	if m.LifecycleKey.Valid {
		pb.LifecycleKey = m.LifecycleKey.String
	}
	if m.VisibleToUserID.Valid {
		pb.VisibleToUserId = m.VisibleToUserID.UUID.String()
	}
	if m.InteractionState.Valid {
		pb.InteractionState = m.InteractionState.String
	}
	return pb
}

func smartMessagesToProto(msgs []*models.SmartMessage) []*jobv1.SmartMessage {
	result := make([]*jobv1.SmartMessage, 0, len(msgs))
	for _, m := range msgs {
		result = append(result, smartMessageToProto(m))
	}
	return result
}

func smartMessageTypeToProto(s string) jobv1.SmartMessageType {
	switch s {
	case models.SmartMessageTypeJobCard:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_JOB_CARD
	case models.SmartMessageTypeBidAccepted:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_BID_ACCEPTED
	case models.SmartMessageTypeHireConfirmation:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_HIRE_CONFIRMATION
	case models.SmartMessageTypeScheduleVisit:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_SCHEDULE_VISIT
	case models.SmartMessageTypeRemoteWork:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_REMOTE_WORK
	case models.SmartMessageTypeDeadline:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_DEADLINE
	case models.SmartMessageTypeMilestone:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_MILESTONE
	case models.SmartMessageTypeRateReview:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_RATE_REVIEW
	case models.SmartMessageTypeJobCompleted:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_JOB_COMPLETED
	case models.SmartMessageTypeJobCancelled:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_JOB_CANCELLED
	case models.SmartMessageTypeCustom:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_CUSTOM
	case models.SmartMessageTypeJobCardV1:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_JOB_CARD_V1
	case models.SmartMessageTypeBidAcceptedV1:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_BID_ACCEPTED_V1
	case models.SmartMessageTypeHireConfirmationV1:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_HIRE_CONFIRMATION_V1
	case models.SmartMessageTypeJobRatingRequestV1:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_JOB_RATING_REQUEST_V1
	case models.SmartMessageTypeJobRatingReceivedNoticeV1:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_JOB_RATING_RECEIVED_NOTICE_V1
	case models.SmartMessageTypeHappyCodePosterSessionV1:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_HAPPY_CODE_POSTER_SESSION_V1
	case models.SmartMessageTypeHappyCodeWorkerPromptV1:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_HAPPY_CODE_WORKER_PROMPT_V1
	case models.SmartMessageTypeJobCompletedV1:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_JOB_COMPLETED_V1
	case models.SmartMessageTypeJobCancelledV1:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_JOB_CANCELLED_V1
	default:
		return jobv1.SmartMessageType_SMART_MESSAGE_TYPE_UNSPECIFIED
	}
}

func smartMessageTypeFromProto(t jobv1.SmartMessageType) string {
	switch t {
	case jobv1.SmartMessageType_SMART_MESSAGE_TYPE_JOB_CARD:
		return models.SmartMessageTypeJobCard
	case jobv1.SmartMessageType_SMART_MESSAGE_TYPE_BID_ACCEPTED:
		return models.SmartMessageTypeBidAccepted
	case jobv1.SmartMessageType_SMART_MESSAGE_TYPE_HIRE_CONFIRMATION:
		return models.SmartMessageTypeHireConfirmation
	case jobv1.SmartMessageType_SMART_MESSAGE_TYPE_SCHEDULE_VISIT:
		return models.SmartMessageTypeScheduleVisit
	case jobv1.SmartMessageType_SMART_MESSAGE_TYPE_REMOTE_WORK:
		return models.SmartMessageTypeRemoteWork
	case jobv1.SmartMessageType_SMART_MESSAGE_TYPE_DEADLINE:
		return models.SmartMessageTypeDeadline
	case jobv1.SmartMessageType_SMART_MESSAGE_TYPE_MILESTONE:
		return models.SmartMessageTypeMilestone
	case jobv1.SmartMessageType_SMART_MESSAGE_TYPE_RATE_REVIEW:
		return models.SmartMessageTypeRateReview
	case jobv1.SmartMessageType_SMART_MESSAGE_TYPE_JOB_COMPLETED:
		return models.SmartMessageTypeJobCompleted
	case jobv1.SmartMessageType_SMART_MESSAGE_TYPE_JOB_CANCELLED:
		return models.SmartMessageTypeJobCancelled
	case jobv1.SmartMessageType_SMART_MESSAGE_TYPE_CUSTOM:
		return models.SmartMessageTypeCustom
	case jobv1.SmartMessageType_SMART_MESSAGE_TYPE_JOB_CARD_V1:
		return models.SmartMessageTypeJobCardV1
	case jobv1.SmartMessageType_SMART_MESSAGE_TYPE_BID_ACCEPTED_V1:
		return models.SmartMessageTypeBidAcceptedV1
	case jobv1.SmartMessageType_SMART_MESSAGE_TYPE_HIRE_CONFIRMATION_V1:
		return models.SmartMessageTypeHireConfirmationV1
	case jobv1.SmartMessageType_SMART_MESSAGE_TYPE_JOB_RATING_REQUEST_V1:
		return models.SmartMessageTypeJobRatingRequestV1
	case jobv1.SmartMessageType_SMART_MESSAGE_TYPE_JOB_RATING_RECEIVED_NOTICE_V1:
		return models.SmartMessageTypeJobRatingReceivedNoticeV1
	case jobv1.SmartMessageType_SMART_MESSAGE_TYPE_HAPPY_CODE_POSTER_SESSION_V1:
		return models.SmartMessageTypeHappyCodePosterSessionV1
	case jobv1.SmartMessageType_SMART_MESSAGE_TYPE_HAPPY_CODE_WORKER_PROMPT_V1:
		return models.SmartMessageTypeHappyCodeWorkerPromptV1
	case jobv1.SmartMessageType_SMART_MESSAGE_TYPE_JOB_COMPLETED_V1:
		return models.SmartMessageTypeJobCompletedV1
	case jobv1.SmartMessageType_SMART_MESSAGE_TYPE_JOB_CANCELLED_V1:
		return models.SmartMessageTypeJobCancelledV1
	default:
		return models.SmartMessageTypeCustom
	}
}

func smartMessageStatusToProto(s string) jobv1.SmartMessageStatus {
	switch s {
	case models.SmartMessageStatusPending:
		return jobv1.SmartMessageStatus_SMART_MESSAGE_STATUS_PENDING
	case models.SmartMessageStatusAccepted:
		return jobv1.SmartMessageStatus_SMART_MESSAGE_STATUS_ACCEPTED
	case models.SmartMessageStatusDeclined:
		return jobv1.SmartMessageStatus_SMART_MESSAGE_STATUS_DECLINED
	case models.SmartMessageStatusExpired:
		return jobv1.SmartMessageStatus_SMART_MESSAGE_STATUS_EXPIRED
	default:
		return jobv1.SmartMessageStatus_SMART_MESSAGE_STATUS_UNSPECIFIED
	}
}

func smartMessageStatusFromProto(s jobv1.SmartMessageStatus) string {
	switch s {
	case jobv1.SmartMessageStatus_SMART_MESSAGE_STATUS_PENDING:
		return models.SmartMessageStatusPending
	case jobv1.SmartMessageStatus_SMART_MESSAGE_STATUS_ACCEPTED:
		return models.SmartMessageStatusAccepted
	case jobv1.SmartMessageStatus_SMART_MESSAGE_STATUS_DECLINED:
		return models.SmartMessageStatusDeclined
	case jobv1.SmartMessageStatus_SMART_MESSAGE_STATUS_EXPIRED:
		return models.SmartMessageStatusExpired
	default:
		return ""
	}
}

// ================== RATING CONVERTERS ==================

func ratingToProto(r *models.Rating) *jobv1.Rating {
	if r == nil {
		return nil
	}
	pb := &jobv1.Rating{
		Id:          r.ID.String(),
		JobId:       r.JobID.String(),
		RaterId:     r.RaterID.String(),
		RatedUserId: r.RatedUserID.String(),
		RaterRole:   r.RaterRole,
		Score:       int32(r.Score),
		PhotoUrls:   []string(r.PhotoURLs),
		VideoUrls:   []string(r.VideoURLs),
		CreatedAt:   r.CreatedAt.Unix(),
	}
	if r.ReviewText.Valid {
		pb.ReviewText = r.ReviewText.String
	}
	return pb
}

func ratingsToProto(ratings []*models.Rating) []*jobv1.Rating {
	result := make([]*jobv1.Rating, 0, len(ratings))
	for _, r := range ratings {
		result = append(result, ratingToProto(r))
	}
	return result
}

func userRatingSummaryToProto(s *models.UserRatingSummary) *jobv1.UserRatingSummary {
	if s == nil {
		return nil
	}
	return &jobv1.UserRatingSummary{
		UserId:                s.UserID.String(),
		AvgRating:             float32(s.AvgRating),
		TotalRatings:          int32(s.TotalRatings),
		CompletedJobsAsWorker: int32(s.CompletedJobsAsWorker),
		CompletedJobsAsPoster: int32(s.CompletedJobsAsPoster),
		CancellationCount:     int32(s.CancellationCount),
	}
}
