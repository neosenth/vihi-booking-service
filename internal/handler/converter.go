package handler

import (
	"database/sql"
	"time"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/google/uuid"
)

// ================== MODEL → PROTO ==================

func gigToProto(j *models.Gig) *gigv1.Gig {
	if j == nil {
		return nil
	}
	pb := &gigv1.Gig{
		Id:                 j.ID.String(),
		ContentId:          j.ContentID.String(),
		ClientId:           j.ClientID.String(),
		Title:              j.Title,
		Tags:               []string(j.Tags),
		GigType:            gigTypeToProto(j.GigType),
		Urgency:            gigUrgencyToProto(j.Urgency),
		Currency:           j.Currency,
		Status:             gigStatusToProto(j.Status),
		TotalQuoteCount:    int32(j.TotalQuoteCount),
		AcceptedQuoteCount: int32(j.AcceptedQuoteCount),
		CreatedAt:          j.CreatedAt.Unix(),
		UpdatedAt:          j.UpdatedAt.Unix(),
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
	if j.GigStartBy.Valid {
		pb.GigStartBy = j.GigStartBy.Time.Unix()
	}
	if j.GigEndBy.Valid {
		pb.GigEndBy = j.GigEndBy.Time.Unix()
	}
	if j.EstimatedDuration.Valid {
		pb.EstimatedDuration = j.EstimatedDuration.String
	}
	if j.HiredQuoteID.Valid {
		pb.HiredQuoteId = j.HiredQuoteID.UUID.String()
	}
	if j.HiredUserID.Valid {
		pb.HiredUserId = j.HiredUserID.UUID.String()
	}
	return pb
}

func quoteToProto(b *models.Quote) *gigv1.Quote {
	if b == nil {
		return nil
	}
	pb := &gigv1.Quote{
		Id:        b.ID.String(),
		GigId:     b.GigID.String(),
		QuoterId:  b.QuoterID.String(),
		Amount:    b.Amount,
		Currency:  b.Currency,
		Status:    quoteStatusToProto(b.Status),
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

func quotaToProto(q *models.QuoteQuota) *gigv1.QuoteQuota {
	if q == nil {
		return nil
	}
	// Reset time = start of next day UTC
	tomorrow := q.QuotaDate.AddDate(0, 0, 1)
	return &gigv1.QuoteQuota{
		DailyLimit: int32(q.DailyLimit),
		UsedToday:  int32(q.UsedCount),
		Remaining:  int32(q.Remaining()),
		ResetsAt:   tomorrow.Unix(),
	}
}

func gigPostingQuotaToProto(q *models.GigPostingQuota) *gigv1.GigPostingQuota {
	if q == nil {
		return nil
	}
	return &gigv1.GigPostingQuota{
		DailyLimit:         int32(q.DailyLimit),
		UsedToday:          int32(q.UsedToday),
		ActiveReservations: int32(q.ActiveReservations),
		Remaining:          int32(q.Remaining),
		ResetsAt:           q.ResetsAt.Unix(),
	}
}

func gigsToProto(gigs []*models.Gig) []*gigv1.Gig {
	result := make([]*gigv1.Gig, 0, len(gigs))
	for _, j := range gigs {
		result = append(result, gigToProto(j))
	}
	return result
}

func quotesToProto(quotes []*models.Quote) []*gigv1.Quote {
	result := make([]*gigv1.Quote, 0, len(quotes))
	for _, b := range quotes {
		result = append(result, quoteToProto(b))
	}
	return result
}

// ================== PROTO → MODEL ==================

func createGigRequestToModel(req *gigv1.CreateGigRequest) *models.Gig {
	j := &models.Gig{
		ContentID: uuid.MustParse(req.ContentId),
		Title:     req.Title,
		Tags:      models.StringArray(req.Tags),
		GigType:   gigTypeFromProto(req.GigType),
		Urgency:   gigUrgencyFromProto(req.Urgency),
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
	if req.GigStartBy > 0 {
		j.GigStartBy = sql.NullTime{Time: time.Unix(req.GigStartBy, 0), Valid: true}
	}
	if req.GigEndBy > 0 {
		j.GigEndBy = sql.NullTime{Time: time.Unix(req.GigEndBy, 0), Valid: true}
	}
	if req.EstimatedDuration != "" {
		j.EstimatedDuration = sql.NullString{String: req.EstimatedDuration, Valid: true}
	}
	return j
}

func updateGigRequestToModel(req *gigv1.UpdateGigRequest, existing *models.Gig) *models.Gig {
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
	if req.GigType != nil {
		j.GigType = gigTypeFromProto(*req.GigType)
	}
	if req.Urgency != nil {
		j.Urgency = gigUrgencyFromProto(*req.Urgency)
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
	if req.GigStartBy != nil {
		j.GigStartBy = sql.NullTime{Time: time.Unix(*req.GigStartBy, 0), Valid: true}
	}
	if req.GigEndBy != nil {
		j.GigEndBy = sql.NullTime{Time: time.Unix(*req.GigEndBy, 0), Valid: true}
	}
	if req.EstimatedDuration != nil {
		j.EstimatedDuration = sql.NullString{String: *req.EstimatedDuration, Valid: true}
	}
	return &j
}

func placeQuoteRequestToModel(req *gigv1.PlaceQuoteRequest) *models.Quote {
	b := &models.Quote{
		GigID:  uuid.MustParse(req.GigId),
		Amount: req.Amount,
		Status: models.QuoteStatusPending,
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

func gigStatusToProto(s string) gigv1.GigStatus {
	switch s {
	case models.GigStatusOpen:
		return gigv1.GigStatus_GIG_STATUS_OPEN
	case models.GigStatusHired:
		return gigv1.GigStatus_GIG_STATUS_HIRED
	case models.GigStatusCompleted:
		return gigv1.GigStatus_GIG_STATUS_COMPLETED
	case models.GigStatusCancelled:
		return gigv1.GigStatus_GIG_STATUS_CANCELLED
	case models.GigStatusExpired:
		return gigv1.GigStatus_GIG_STATUS_EXPIRED
	default:
		return gigv1.GigStatus_GIG_STATUS_UNSPECIFIED
	}
}

func gigStatusFromProto(s gigv1.GigStatus) string {
	switch s {
	case gigv1.GigStatus_GIG_STATUS_OPEN:
		return models.GigStatusOpen
	case gigv1.GigStatus_GIG_STATUS_HIRED:
		return models.GigStatusHired
	case gigv1.GigStatus_GIG_STATUS_COMPLETED:
		return models.GigStatusCompleted
	case gigv1.GigStatus_GIG_STATUS_CANCELLED:
		return models.GigStatusCancelled
	case gigv1.GigStatus_GIG_STATUS_EXPIRED:
		return models.GigStatusExpired
	default:
		return ""
	}
}

func gigTypeToProto(s string) gigv1.GigType {
	switch s {
	case models.GigTypeOnSite:
		return gigv1.GigType_GIG_TYPE_ON_SITE
	case models.GigTypeRemote:
		return gigv1.GigType_GIG_TYPE_REMOTE
	case models.GigTypeHybrid:
		return gigv1.GigType_GIG_TYPE_HYBRID
	default:
		return gigv1.GigType_GIG_TYPE_UNSPECIFIED
	}
}

func gigTypeFromProto(t gigv1.GigType) string {
	switch t {
	case gigv1.GigType_GIG_TYPE_ON_SITE:
		return models.GigTypeOnSite
	case gigv1.GigType_GIG_TYPE_REMOTE:
		return models.GigTypeRemote
	case gigv1.GigType_GIG_TYPE_HYBRID:
		return models.GigTypeHybrid
	default:
		return models.GigTypeOnSite
	}
}

func gigUrgencyToProto(s string) gigv1.GigUrgency {
	switch s {
	case models.GigUrgencyRegular:
		return gigv1.GigUrgency_GIG_URGENCY_REGULAR
	case models.GigUrgencyHighPriority:
		return gigv1.GigUrgency_GIG_URGENCY_HIGH_PRIORITY
	case models.GigUrgencyUrgent:
		return gigv1.GigUrgency_GIG_URGENCY_URGENT
	default:
		return gigv1.GigUrgency_GIG_URGENCY_UNSPECIFIED
	}
}

func gigUrgencyFromProto(u gigv1.GigUrgency) string {
	switch u {
	case gigv1.GigUrgency_GIG_URGENCY_REGULAR:
		return models.GigUrgencyRegular
	case gigv1.GigUrgency_GIG_URGENCY_HIGH_PRIORITY:
		return models.GigUrgencyHighPriority
	case gigv1.GigUrgency_GIG_URGENCY_URGENT:
		return models.GigUrgencyUrgent
	default:
		return ""
	}
}

func quoteStatusToProto(s string) gigv1.QuoteStatus {
	switch s {
	case models.QuoteStatusPending:
		return gigv1.QuoteStatus_QUOTE_STATUS_PENDING
	case models.QuoteStatusAccepted:
		return gigv1.QuoteStatus_QUOTE_STATUS_ACCEPTED
	case models.QuoteStatusRejected:
		return gigv1.QuoteStatus_QUOTE_STATUS_REJECTED
	case models.QuoteStatusWithdrawn:
		return gigv1.QuoteStatus_QUOTE_STATUS_WITHDRAWN
	case models.QuoteStatusHired:
		return gigv1.QuoteStatus_QUOTE_STATUS_HIRED
	default:
		return gigv1.QuoteStatus_QUOTE_STATUS_UNSPECIFIED
	}
}

func orderStatusToProto(s string) gigv1.OrderStatus {
	switch s {
	case models.OrderStatusActive:
		return gigv1.OrderStatus_ORDER_STATUS_ACTIVE
	case models.OrderStatusCompleted:
		return gigv1.OrderStatus_ORDER_STATUS_COMPLETED
	case models.OrderStatusCancelledByClient:
		return gigv1.OrderStatus_ORDER_STATUS_CANCELLED_BY_CLIENT
	case models.OrderStatusCancelledByPro:
		return gigv1.OrderStatus_ORDER_STATUS_CANCELLED_BY_PRO
	default:
		return gigv1.OrderStatus_ORDER_STATUS_UNSPECIFIED
	}
}

func orderStatusFromProto(s gigv1.OrderStatus) string {
	switch s {
	case gigv1.OrderStatus_ORDER_STATUS_ACTIVE:
		return models.OrderStatusActive
	case gigv1.OrderStatus_ORDER_STATUS_COMPLETED:
		return models.OrderStatusCompleted
	case gigv1.OrderStatus_ORDER_STATUS_CANCELLED_BY_CLIENT:
		return models.OrderStatusCancelledByClient
	case gigv1.OrderStatus_ORDER_STATUS_CANCELLED_BY_PRO:
		return models.OrderStatusCancelledByPro
	default:
		return ""
	}
}

func orderToProto(o *models.GigOrder) *gigv1.GigOrder {
	if o == nil {
		return nil
	}
	pb := &gigv1.GigOrder{
		Id:             o.ID.String(),
		GigId:          o.GigID.String(),
		ClientId:       o.ClientID.String(),
		ProId:          o.ProID.String(),
		HiredQuoteId:   o.HiredQuoteID.String(),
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
	return pb
}

func ordersToProto(orders []*models.GigOrder) []*gigv1.GigOrder {
	out := make([]*gigv1.GigOrder, 0, len(orders))
	for _, o := range orders {
		out = append(out, orderToProto(o))
	}
	return out
}

// ================== RATING CONVERTERS ==================

func ratingToProto(r *models.Rating) *gigv1.Rating {
	if r == nil {
		return nil
	}
	pb := &gigv1.Rating{
		Id:          r.ID.String(),
		GigId:       r.GigID.String(),
		RaterId:     r.RaterID.String(),
		RatedUserId: r.RatedUserID.String(),
		RaterRole:   r.RaterRole,
		Score:       int32(r.Score),
		Media:       reviewMediaToProto(r.Media),
		CreatedAt:   r.CreatedAt.Unix(),
		UpdatedAt:   r.UpdatedAt.Unix(),
		IsEdited:    !r.UpdatedAt.Equal(r.CreatedAt),
	}
	if r.ReviewText.Valid {
		pb.ReviewText = r.ReviewText.String
	}
	if r.Rater != nil {
		pb.Rater = &gigv1.UserSummary{
			UserId:      r.Rater.UserID.String(),
			Username:    r.Rater.Username,
			DisplayName: r.Rater.DisplayName,
			AvatarUrl:   r.Rater.AvatarURL,
		}
	}
	if r.Feedback != nil {
		pb.Feedback = &gigv1.RatingFeedbackSummary{
			HelpfulCount:    int32(r.Feedback.HelpfulCount),
			NotHelpfulCount: int32(r.Feedback.NotHelpfulCount),
			ViewerVote:      ratingFeedbackVoteToProto(r.Feedback.ViewerVote),
		}
	}
	if r.ViewerPermission != nil {
		pb.ViewerPermissions = &gigv1.RatingViewerPermissions{
			CanEdit:   r.ViewerPermission.CanEdit,
			CanDelete: r.ViewerPermission.CanDelete,
			CanVote:   r.ViewerPermission.CanVote,
			CanReport: r.ViewerPermission.CanReport,
		}
	}
	return pb
}

func ratingsToProto(ratings []*models.Rating) []*gigv1.Rating {
	result := make([]*gigv1.Rating, 0, len(ratings))
	for _, r := range ratings {
		result = append(result, ratingToProto(r))
	}
	return result
}

func userRatingSummaryToProto(s *models.UserRatingSummary) *gigv1.UserRatingSummary {
	if s == nil {
		return nil
	}
	return &gigv1.UserRatingSummary{
		UserId:                s.UserID.String(),
		AvgRating:             float32(s.AvgRating),
		TotalRatings:          int32(s.TotalRatings),
		CompletedGigsAsPro:    int32(s.CompletedGigsAsPro),
		CompletedGigsAsClient: int32(s.CompletedGigsAsClient),
		CancellationCount:     int32(s.CancellationCount),
		TotalReviews:          int32(s.TotalReviews),
		Distribution: &gigv1.RatingDistribution{
			FiveStar:  int32(s.FiveStarCount),
			FourStar:  int32(s.FourStarCount),
			ThreeStar: int32(s.ThreeStarCount),
			TwoStar:   int32(s.TwoStarCount),
			OneStar:   int32(s.OneStarCount),
		},
	}
}

func reviewMediaToProto(media []*models.ReviewMedia) []*gigv1.ReviewMedia {
	if len(media) == 0 {
		return nil
	}
	result := make([]*gigv1.ReviewMedia, 0, len(media))
	for _, item := range media {
		if item == nil {
			continue
		}
		result = append(result, &gigv1.ReviewMedia{
			Id:           item.ID.String(),
			Kind:         reviewMediaKindToProto(item.Kind),
			SourceUrl:    item.SourceURL,
			ThumbnailUrl: item.ThumbnailURL,
			MimeType:     item.MimeType,
			Width:        int32(item.Width),
			Height:       int32(item.Height),
			DurationMs:   item.DurationMs,
			SortOrder:    int32(item.SortOrder),
		})
	}
	return result
}

func reviewMediaKindToProto(kind string) gigv1.ReviewMediaKind {
	switch kind {
	case models.ReviewMediaKindImage:
		return gigv1.ReviewMediaKind_REVIEW_MEDIA_KIND_IMAGE
	case models.ReviewMediaKindVideo:
		return gigv1.ReviewMediaKind_REVIEW_MEDIA_KIND_VIDEO
	default:
		return gigv1.ReviewMediaKind_REVIEW_MEDIA_KIND_UNSPECIFIED
	}
}

func ratingFeedbackVoteToProto(vote string) gigv1.RatingFeedbackVote {
	switch vote {
	case models.RatingFeedbackVoteHelpful:
		return gigv1.RatingFeedbackVote_RATING_FEEDBACK_VOTE_HELPFUL
	case models.RatingFeedbackVoteNotHelpful:
		return gigv1.RatingFeedbackVote_RATING_FEEDBACK_VOTE_NOT_HELPFUL
	default:
		return gigv1.RatingFeedbackVote_RATING_FEEDBACK_VOTE_UNSPECIFIED
	}
}
