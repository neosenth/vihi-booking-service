package service

import (
	"context"
	"log"
	"slices"
	"strings"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/client"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"git.xsenth.com/neosenth/vihi-gig-service/pkg/errutil"
	"github.com/google/uuid"
)

const (
	maxQuoteNotificationViewIDs = 100
	quoteBadgePageSize          = 250
	bestMatchRatingWeight       = 0.45
	bestMatchExperienceWeight   = 0.25
	bestMatchPriceWeight        = 0.20
	bestMatchReliabilityWeight  = 0.10
)

type quoteViewContext struct {
	quote             *models.Quote
	gig               *models.Gig
	gigMediaURL       string
	quoter            *client.UserSummary
	quoterRating      *models.UserRatingSummary
	bestMatchQuoteID  uuid.UUID
	pendingQuoteCount int
}

func (s *GigService) BatchGetQuoteNotificationViews(
	ctx context.Context,
	viewerID uuid.UUID,
	quoteIDs []string,
) ([]*gigv1.QuoteNotificationView, error) {
	if viewerID == uuid.Nil || len(quoteIDs) == 0 {
		return nil, nil
	}

	if len(quoteIDs) > maxQuoteNotificationViewIDs {
		quoteIDs = quoteIDs[:maxQuoteNotificationViewIDs]
	}

	seen := make(map[uuid.UUID]struct{}, len(quoteIDs))
	normalizedIDs := make([]uuid.UUID, 0, len(quoteIDs))
	for _, rawID := range quoteIDs {
		quoteID, err := uuid.Parse(strings.TrimSpace(rawID))
		if err != nil || quoteID == uuid.Nil {
			continue
		}
		if _, exists := seen[quoteID]; exists {
			continue
		}
		seen[quoteID] = struct{}{}
		normalizedIDs = append(normalizedIDs, quoteID)
	}
	if len(normalizedIDs) == 0 {
		return nil, nil
	}

	quoteMap, err := s.quoteRepo.BatchGetByIDs(ctx, normalizedIDs)
	if err != nil {
		return nil, err
	}

	gigIDs := make([]uuid.UUID, 0, len(quoteMap))
	gigSeen := make(map[uuid.UUID]struct{}, len(quoteMap))
	for _, quote := range quoteMap {
		if quote == nil || quote.GigID == uuid.Nil {
			continue
		}
		if _, exists := gigSeen[quote.GigID]; exists {
			continue
		}
		gigSeen[quote.GigID] = struct{}{}
		gigIDs = append(gigIDs, quote.GigID)
	}

	gigMap, err := s.gigRepo.BatchGetByGigIDs(ctx, gigIDs)
	if err != nil {
		return nil, err
	}

	userCache := map[uuid.UUID]*client.UserSummary{}
	ratingCache := map[uuid.UUID]*models.UserRatingSummary{}
	badgeCache := map[uuid.UUID]quoteBadgeContext{}
	mediaCache := map[uuid.UUID]string{}
	views := make([]*gigv1.QuoteNotificationView, 0, len(normalizedIDs))

	for _, quoteID := range normalizedIDs {
		quote := quoteMap[quoteID]
		if quote == nil {
			continue
		}
		gig := gigMap[quote.GigID]
		if gig == nil {
			continue
		}

		contextView, err := s.loadQuoteViewContext(
			ctx,
			quote,
			gig,
			mediaCache,
			userCache,
			ratingCache,
			badgeCache,
		)
		if err != nil {
			log.Printf("[quote-notification-view] skip viewer=%s quote=%s: %v", viewerID, quoteID, err)
			continue
		}

		view := buildQuoteNotificationView(viewerID, contextView)
		if view != nil {
			views = append(views, view)
		}
	}

	return views, nil
}

func (s *GigService) GetQuoteDetailView(
	ctx context.Context,
	viewerID uuid.UUID,
	quoteID uuid.UUID,
) (*gigv1.QuoteDetailView, error) {
	if viewerID == uuid.Nil || quoteID == uuid.Nil {
		return nil, errutil.ErrInvalidInput
	}

	quote, err := s.quoteRepo.GetByID(ctx, quoteID)
	if err != nil {
		return nil, err
	}
	if quote == nil {
		return nil, errutil.ErrNotFound
	}

	gig, err := s.gigRepo.GetByID(ctx, quote.GigID)
	if err != nil {
		return nil, err
	}
	if gig == nil {
		return nil, errutil.ErrNotFound
	}

	if viewerID != gig.ClientID && viewerID != quote.QuoterID {
		return nil, errutil.ErrNotParticipant
	}

	contextView, err := s.loadQuoteViewContext(
		ctx,
		quote,
		gig,
		map[uuid.UUID]string{},
		map[uuid.UUID]*client.UserSummary{},
		map[uuid.UUID]*models.UserRatingSummary{},
		map[uuid.UUID]quoteBadgeContext{},
	)
	if err != nil {
		return nil, err
	}

	view := &gigv1.QuoteDetailView{
		QuoteId:                 quote.ID.String(),
		GigId:                   gig.ID.String(),
		ContentId:               gig.ContentID.String(),
		GigTitle:                gig.Title,
		GigTitleLocalized:       localizedText(gig.TitleLocale, gig.Title),
		Urgency:                 gigUrgencyToProtoView(gig.Urgency),
		GigDescription:          strings.TrimSpace(gig.Description.String),
		GigDescriptionLocalized: localizedText(gig.DescriptionLocale, strings.TrimSpace(gig.Description.String)),
		GigMediaUrl:             strings.TrimSpace(contextView.gigMediaURL),
		LocationLabel:           strings.TrimSpace(gig.LocationName.String),
		CreatedAt:               gig.CreatedAt.Unix(),
		QuoteStatus:             quoteStatusToProtoView(quote.Status),
		ActionState:             quoteDetailActionState(viewerID, contextView),
		Quote:                   quoteToProtoView(quote, userSummaryToProto(contextView.quoter)),
		Quoter:                  userSummaryToProto(contextView.quoter),
		QuoterRatingSummary: ratingSummaryToProto(
			contextView.quoterRating,
		),
		Badges:         quoteBadges(contextView),
		ConversationId: quoteConversationID(quote),
	}

	return view, nil
}

func (s *GigService) loadQuoteViewContext(
	ctx context.Context,
	quote *models.Quote,
	gig *models.Gig,
	mediaCache map[uuid.UUID]string,
	userCache map[uuid.UUID]*client.UserSummary,
	ratingCache map[uuid.UUID]*models.UserRatingSummary,
	badgeCache map[uuid.UUID]quoteBadgeContext,
) (*quoteViewContext, error) {
	if quote == nil || gig == nil {
		return nil, errutil.ErrNotFound
	}

	gigMediaURL := s.loadQuoteMediaURL(ctx, gig.ContentID, mediaCache)
	quoterSummary, err := s.loadQuoteUserSummary(ctx, quote.QuoterID, userCache)
	if err != nil {
		return nil, err
	}
	quoterRating, err := s.loadQuoteRatingSummary(ctx, quote.QuoterID, ratingCache)
	if err != nil {
		return nil, err
	}
	badges, err := s.loadQuoteBadgeContext(ctx, gig.ID, ratingCache, badgeCache)
	if err != nil {
		return nil, err
	}

	return &quoteViewContext{
		quote:             quote,
		gig:               gig,
		gigMediaURL:       gigMediaURL,
		quoter:            quoterSummary,
		quoterRating:      quoterRating,
		bestMatchQuoteID:  badges.bestMatchQuoteID,
		pendingQuoteCount: badges.pendingQuoteCount,
	}, nil
}

func (s *GigService) loadQuoteMediaURL(
	ctx context.Context,
	contentID uuid.UUID,
	cache map[uuid.UUID]string,
) string {
	if contentID == uuid.Nil {
		return ""
	}
	if cache != nil {
		if cached, ok := cache[contentID]; ok {
			return cached
		}
	}
	thumbnailURL := strings.TrimSpace(s.gigContentThumbnailURL(ctx, contentID))
	if cache != nil {
		cache[contentID] = thumbnailURL
	}
	return thumbnailURL
}

func (s *GigService) loadQuoteUserSummary(
	ctx context.Context,
	userID uuid.UUID,
	cache map[uuid.UUID]*client.UserSummary,
) (*client.UserSummary, error) {
	if cached, ok := cache[userID]; ok {
		return cached, nil
	}
	if s.userClient == nil || userID == uuid.Nil {
		summary := &client.UserSummary{ID: userID}
		cache[userID] = summary
		return summary, nil
	}
	summary, err := s.userClient.GetUser(ctx, userID)
	if err != nil {
		log.Printf("[quote-view] user lookup failed user=%s: %v", userID, err)
		summary = &client.UserSummary{ID: userID}
	}
	cache[userID] = summary
	return summary, nil
}

func (s *GigService) loadQuoteRatingSummary(
	ctx context.Context,
	userID uuid.UUID,
	cache map[uuid.UUID]*models.UserRatingSummary,
) (*models.UserRatingSummary, error) {
	if cached, ok := cache[userID]; ok {
		return cached, nil
	}
	summary, err := s.ratingRepo.GetUserRatingSummary(ctx, userID)
	if err != nil {
		return nil, err
	}
	if summary == nil {
		summary = &models.UserRatingSummary{UserID: userID}
	}
	cache[userID] = summary
	return summary, nil
}

type quoteBadgeContext struct {
	bestMatchQuoteID  uuid.UUID
	pendingQuoteCount int
}

func (s *GigService) loadQuoteBadgeContext(
	ctx context.Context,
	gigID uuid.UUID,
	ratingCache map[uuid.UUID]*models.UserRatingSummary,
	cache map[uuid.UUID]quoteBadgeContext,
) (quoteBadgeContext, error) {
	if cached, ok := cache[gigID]; ok {
		return cached, nil
	}

	pendingQuotes, err := s.listAllQuotesByGigAndStatus(ctx, gigID, models.QuoteStatusPending)
	if err != nil {
		return quoteBadgeContext{}, err
	}
	if len(pendingQuotes) == 0 {
		cache[gigID] = quoteBadgeContext{}
		return cache[gigID], nil
	}

	summaries := make(map[uuid.UUID]*models.UserRatingSummary, len(pendingQuotes))
	for _, quote := range pendingQuotes {
		if quote == nil || quote.QuoterID == uuid.Nil {
			continue
		}
		summary, err := s.loadQuoteRatingSummary(ctx, quote.QuoterID, ratingCache)
		if err != nil {
			return quoteBadgeContext{}, err
		}
		summaries[quote.QuoterID] = summary
	}

	result := quoteBadgeContext{
		pendingQuoteCount: len(pendingQuotes),
	}
	if len(pendingQuotes) >= 2 {
		result.bestMatchQuoteID = bestMatchQuoteID(pendingQuotes, summaries)
	}
	cache[gigID] = result
	return result, nil
}

func (s *GigService) listAllQuotesByGigAndStatus(
	ctx context.Context,
	gigID uuid.UUID,
	status string,
) ([]*models.Quote, error) {
	quotes, total, err := s.quoteRepo.ListByGigID(ctx, gigID, status, 1, quoteBadgePageSize)
	if err != nil {
		return nil, err
	}
	if int64(len(quotes)) >= total || total <= quoteBadgePageSize {
		return quotes, nil
	}
	quotes, _, err = s.quoteRepo.ListByGigID(ctx, gigID, status, 1, int(total))
	if err != nil {
		return nil, err
	}
	return quotes, nil
}

func buildQuoteNotificationView(
	viewerID uuid.UUID,
	contextView *quoteViewContext,
) *gigv1.QuoteNotificationView {
	if contextView == nil || contextView.quote == nil || contextView.gig == nil {
		return nil
	}

	quote := contextView.quote
	gig := contextView.gig
	isPoster := viewerID == gig.ClientID
	isQuoter := viewerID == quote.QuoterID
	if !isPoster && !isQuoter {
		return nil
	}

	view := &gigv1.QuoteNotificationView{
		QuoteId:        quote.ID.String(),
		GigId:          gig.ID.String(),
		ViewerId:       viewerID.String(),
		ConversationId: quoteConversationID(quote),
		GigTitle:       gig.Title,
		Price:          quote.Amount,
		Currency:       firstNonEmpty(strings.TrimSpace(quote.Currency), strings.TrimSpace(gig.Currency)),
		MediaUrl:       strings.TrimSpace(contextView.gigMediaURL),
		ContentId:      gig.ContentID.String(),
		Quoter:         userSummaryToProto(contextView.quoter),
		QuoterRatingSummary: ratingSummaryToProto(
			contextView.quoterRating,
		),
		Badges:             quoteBadges(contextView),
		CanOpenQuoteDetail: quote.ID != uuid.Nil,
	}

	switch quote.Status {
	case models.QuoteStatusPending:
		if !isPoster {
			return nil
		}
		view.State = gigv1.QuoteNotificationViewState_QUOTE_NOTIFICATION_VIEW_STATE_PENDING
	case models.QuoteStatusAccepted, models.QuoteStatusHired:
		view.State = gigv1.QuoteNotificationViewState_QUOTE_NOTIFICATION_VIEW_STATE_ACCEPTED
	case models.QuoteStatusRejected:
		view.State = gigv1.QuoteNotificationViewState_QUOTE_NOTIFICATION_VIEW_STATE_REJECTED
	case models.QuoteStatusWithdrawn:
		view.State = gigv1.QuoteNotificationViewState_QUOTE_NOTIFICATION_VIEW_STATE_WITHDRAWN
	default:
		return nil
	}

	return view
}

func quoteBadges(contextView *quoteViewContext) []gigv1.QuoteBadge {
	if contextView == nil || contextView.quote == nil {
		return nil
	}

	badges := make([]gigv1.QuoteBadge, 0, 2)
	if isHighlyRated(contextView.quoterRating) {
		badges = append(badges, gigv1.QuoteBadge_QUOTE_BADGE_HIGHLY_RATED)
	}
	if contextView.quote.Status == models.QuoteStatusPending &&
		contextView.pendingQuoteCount >= 2 &&
		contextView.bestMatchQuoteID != uuid.Nil &&
		contextView.quote.ID == contextView.bestMatchQuoteID {
		badges = append([]gigv1.QuoteBadge{gigv1.QuoteBadge_QUOTE_BADGE_BEST_MATCH}, badges...)
	}
	return badges
}

func bestMatchQuoteID(
	pendingQuotes []*models.Quote,
	summaries map[uuid.UUID]*models.UserRatingSummary,
) uuid.UUID {
	if len(pendingQuotes) < 2 {
		return uuid.Nil
	}

	medianAmount := medianQuoteAmount(pendingQuotes)
	best := pendingQuotes[0]
	bestScore := bestMatchScore(best, summaries[best.QuoterID], medianAmount)

	for _, candidate := range pendingQuotes[1:] {
		score := bestMatchScore(candidate, summaries[candidate.QuoterID], medianAmount)
		if score > bestScore {
			best = candidate
			bestScore = score
			continue
		}
		if score == bestScore && quoteBeats(candidate, best, summaries) {
			best = candidate
			bestScore = score
		}
	}

	if best == nil {
		return uuid.Nil
	}
	return best.ID
}

func bestMatchScore(
	quote *models.Quote,
	summary *models.UserRatingSummary,
	medianAmount float64,
) float64 {
	if quote == nil {
		return 0
	}
	return bestMatchRatingWeight*ratingScore(summary) +
		bestMatchExperienceWeight*experienceScore(summary) +
		bestMatchPriceWeight*priceCompetitivenessScore(quote.Amount, medianAmount) +
		bestMatchReliabilityWeight*reliabilityScore(summary)
}

func ratingScore(summary *models.UserRatingSummary) float64 {
	if summary == nil || summary.AvgRating <= 0 {
		return 0
	}
	return clamp(summary.AvgRating/5.0, 0, 1)
}

func experienceScore(summary *models.UserRatingSummary) float64 {
	if summary == nil || summary.CompletedGigsAsPro <= 0 {
		return 0
	}
	return clamp(float64(summary.CompletedGigsAsPro)/20.0, 0, 1)
}

func priceCompetitivenessScore(amount int64, medianAmount float64) float64 {
	if amount <= 0 {
		return 0
	}
	if medianAmount <= 0 {
		return 1
	}
	price := float64(amount)
	if price <= medianAmount {
		return 1
	}
	return clamp(medianAmount/price, 0, 1)
}

func reliabilityScore(summary *models.UserRatingSummary) float64 {
	if summary == nil || summary.CancellationCount <= 0 {
		return 1
	}
	return clamp(1.0-(float64(summary.CancellationCount)/10.0), 0, 1)
}

func quoteBeats(
	left *models.Quote,
	right *models.Quote,
	summaries map[uuid.UUID]*models.UserRatingSummary,
) bool {
	if left == nil {
		return false
	}
	if right == nil {
		return true
	}
	leftSummary := summaries[left.QuoterID]
	rightSummary := summaries[right.QuoterID]

	leftRating := 0.0
	if leftSummary != nil {
		leftRating = leftSummary.AvgRating
	}
	rightRating := 0.0
	if rightSummary != nil {
		rightRating = rightSummary.AvgRating
	}
	if leftRating != rightRating {
		return leftRating > rightRating
	}

	leftCancellations := 0
	if leftSummary != nil {
		leftCancellations = leftSummary.CancellationCount
	}
	rightCancellations := 0
	if rightSummary != nil {
		rightCancellations = rightSummary.CancellationCount
	}
	if leftCancellations != rightCancellations {
		return leftCancellations < rightCancellations
	}

	return left.CreatedAt.Before(right.CreatedAt)
}

func medianQuoteAmount(quotes []*models.Quote) float64 {
	if len(quotes) == 0 {
		return 0
	}
	values := make([]int64, 0, len(quotes))
	for _, quote := range quotes {
		if quote == nil || quote.Amount <= 0 {
			continue
		}
		values = append(values, quote.Amount)
	}
	if len(values) == 0 {
		return 0
	}
	slices.Sort(values)
	mid := len(values) / 2
	if len(values)%2 == 1 {
		return float64(values[mid])
	}
	return float64(values[mid-1]+values[mid]) / 2.0
}

func isHighlyRated(summary *models.UserRatingSummary) bool {
	if summary == nil {
		return false
	}
	return summary.AvgRating >= 4.7 && summary.TotalRatings >= 5
}

func clamp(value, minValue, maxValue float64) float64 {
	if value < minValue {
		return minValue
	}
	if value > maxValue {
		return maxValue
	}
	return value
}

func quoteDetailActionState(
	viewerID uuid.UUID,
	contextView *quoteViewContext,
) gigv1.QuoteDetailActionState {
	if contextView == nil || contextView.quote == nil || contextView.gig == nil {
		return gigv1.QuoteDetailActionState_QUOTE_DETAIL_ACTION_STATE_UNSPECIFIED
	}
	quote := contextView.quote

	switch quote.Status {
	case models.QuoteStatusPending:
		if viewerID == contextView.gig.ClientID {
			return gigv1.QuoteDetailActionState_QUOTE_DETAIL_ACTION_STATE_PENDING
		}
		return gigv1.QuoteDetailActionState_QUOTE_DETAIL_ACTION_STATE_UNSPECIFIED
	case models.QuoteStatusAccepted, models.QuoteStatusHired:
		return gigv1.QuoteDetailActionState_QUOTE_DETAIL_ACTION_STATE_MESSAGE
	case models.QuoteStatusRejected:
		return gigv1.QuoteDetailActionState_QUOTE_DETAIL_ACTION_STATE_REJECTED
	case models.QuoteStatusWithdrawn:
		return gigv1.QuoteDetailActionState_QUOTE_DETAIL_ACTION_STATE_WITHDRAWN
	default:
		return gigv1.QuoteDetailActionState_QUOTE_DETAIL_ACTION_STATE_UNSPECIFIED
	}
}

func quoteToProtoView(
	quote *models.Quote,
	quoter *gigv1.UserSummary,
) *gigv1.Quote {
	if quote == nil {
		return nil
	}
	protoQuote := &gigv1.Quote{
		Id:        quote.ID.String(),
		GigId:     quote.GigID.String(),
		QuoterId:  quote.QuoterID.String(),
		Amount:    quote.Amount,
		Currency:  strings.TrimSpace(quote.Currency),
		Status:    quoteStatusToProtoView(quote.Status),
		CreatedAt: quote.CreatedAt.Unix(),
		UpdatedAt: quote.UpdatedAt.Unix(),
		Quoter:    quoter,
	}
	if quote.Pitch.Valid {
		protoQuote.Pitch = strings.TrimSpace(quote.Pitch.String)
	}
	if quote.StartDate.Valid {
		protoQuote.StartDate = quote.StartDate.Time.Unix()
	}
	if quote.CompletionDate.Valid {
		protoQuote.CompletionDate = quote.CompletionDate.Time.Unix()
	}
	if quote.ConversationID.Valid {
		protoQuote.ConversationId = quote.ConversationID.UUID.String()
	}
	return protoQuote
}

func userSummaryToProto(summary *client.UserSummary) *gigv1.UserSummary {
	if summary == nil {
		return nil
	}
	return &gigv1.UserSummary{
		UserId:      summary.ID.String(),
		Username:    strings.TrimSpace(summary.Username),
		DisplayName: strings.TrimSpace(summary.DisplayName),
		AvatarUrl:   strings.TrimSpace(summary.AvatarURL),
	}
}

func ratingSummaryToProto(summary *models.UserRatingSummary) *gigv1.UserRatingSummary {
	if summary == nil {
		return nil
	}
	return &gigv1.UserRatingSummary{
		UserId:                summary.UserID.String(),
		AvgRating:             float32(summary.AvgRating),
		TotalRatings:          int32(summary.TotalRatings),
		CompletedGigsAsPro:    int32(summary.CompletedGigsAsPro),
		CompletedGigsAsClient: int32(summary.CompletedGigsAsClient),
		CancellationCount:     int32(summary.CancellationCount),
		TotalReviews:          int32(summary.TotalReviews),
		Distribution: &gigv1.RatingDistribution{
			FiveStar:  int32(summary.FiveStarCount),
			FourStar:  int32(summary.FourStarCount),
			ThreeStar: int32(summary.ThreeStarCount),
			TwoStar:   int32(summary.TwoStarCount),
			OneStar:   int32(summary.OneStarCount),
		},
	}
}

func quoteConversationID(quote *models.Quote) string {
	if quote == nil || !quote.ConversationID.Valid {
		return ""
	}
	return quote.ConversationID.UUID.String()
}

func quoteStatusToProtoView(status string) gigv1.QuoteStatus {
	switch strings.TrimSpace(status) {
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

func gigUrgencyToProtoView(urgency string) gigv1.GigUrgency {
	switch strings.TrimSpace(urgency) {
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
