package service

import (
	"context"
	"log"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/client"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"git.xsenth.com/neosenth/vihi-gig-service/pkg/errutil"
	"github.com/google/uuid"
)

// ListMyReceivedQuoteGigs returns poster-owned gig summaries for the quotes hub.
func (s *GigService) ListMyReceivedQuoteGigs(
	ctx context.Context,
	userID uuid.UUID,
	state string,
	page,
	pageSize int,
) ([]*gigv1.ReceivedQuoteGigSummary, int64, int64, int64, error) {
	summaries, total, totalGigCount, pendingGigCount, err := s.quoteRepo.ListReceivedQuoteGigSummaries(
		ctx,
		userID,
		state,
		page,
		pageSize,
	)
	if err != nil {
		return nil, 0, 0, 0, errutil.WrapError(
			errutil.ErrInternal,
			"list received quote gigs",
		)
	}

	mediaCache := make(map[uuid.UUID]string, len(summaries))
	views := make([]*gigv1.ReceivedQuoteGigSummary, 0, len(summaries))
	for _, summary := range summaries {
		if summary == nil {
			continue
		}
		views = append(views, &gigv1.ReceivedQuoteGigSummary{
			GigId:             summary.GigID.String(),
			ContentId:         summary.ContentID.String(),
			GigTitle:          summary.GigTitle,
			GigTitleLocalized: localizedText(summary.GigTitleLocale, summary.GigTitle),
			GigMediaUrl:       s.loadQuoteMediaURL(ctx, summary.ContentID, mediaCache),
			State:             receivedQuoteGigStateToProto(summary.ReceivedState),
			ActiveQuoteCount:  int32(summary.ActiveQuoteCount),
			BestQuoteAmount:   summary.BestQuoteAmount,
			Currency:          summary.Currency,
			LatestQuoteAt:     summary.LatestQuoteAt.Unix(),
		})
	}

	return views, total, totalGigCount, pendingGigCount, nil
}

// GetGigQuoteViews returns the standard gig quotes response enriched with quoter profile metadata.
func (s *GigService) GetGigQuoteViews(
	ctx context.Context,
	gigID uuid.UUID,
	status string,
	page,
	pageSize int,
) ([]*gigv1.Quote, int64, error) {
	quotes, total, err := s.GetGigQuotes(ctx, gigID, status, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	if len(quotes) == 0 {
		return nil, total, nil
	}

	userSummaries := s.loadQuoteUserSummariesBatch(ctx, quotes)
	ratingCache := make(map[uuid.UUID]*models.UserRatingSummary, len(userSummaries))
	views := make([]*gigv1.Quote, 0, len(quotes))
	for _, quote := range quotes {
		if quote == nil {
			continue
		}
		quoterSummary := userSummaries[quote.QuoterID]
		if quoterSummary == nil {
			quoterSummary = &client.UserSummary{ID: quote.QuoterID}
		}

		var ratingSummary *models.UserRatingSummary
		if quote.QuoterID != uuid.Nil {
			summary, ratingErr := s.loadQuoteRatingSummary(
				ctx,
				quote.QuoterID,
				ratingCache,
			)
			if ratingErr != nil {
				log.Printf(
					"[quote-list-view] rating lookup failed quote=%s quoter=%s: %v",
					quote.ID,
					quote.QuoterID,
					ratingErr,
				)
			} else {
				ratingSummary = summary
			}
		}

		views = append(
			views,
			quoteToProtoView(
				quote,
				enrichedUserSummaryToProto(quoterSummary, ratingSummary),
			),
		)
	}

	return views, total, nil
}

func LoadReceivedQuoteGigStateFilter(
	filter gigv1.ReceivedQuoteGigState,
) string {
	switch filter {
	case gigv1.ReceivedQuoteGigState_RECEIVED_QUOTE_GIG_STATE_PENDING:
		return models.QuoteStatusPending
	case gigv1.ReceivedQuoteGigState_RECEIVED_QUOTE_GIG_STATE_ACCEPTED:
		return models.QuoteStatusAccepted
	case gigv1.ReceivedQuoteGigState_RECEIVED_QUOTE_GIG_STATE_REJECTED:
		return models.QuoteStatusRejected
	default:
		return ""
	}
}

func receivedQuoteGigStateToProto(
	state string,
) gigv1.ReceivedQuoteGigState {
	switch state {
	case models.QuoteStatusPending:
		return gigv1.ReceivedQuoteGigState_RECEIVED_QUOTE_GIG_STATE_PENDING
	case models.QuoteStatusAccepted:
		return gigv1.ReceivedQuoteGigState_RECEIVED_QUOTE_GIG_STATE_ACCEPTED
	case models.QuoteStatusRejected:
		return gigv1.ReceivedQuoteGigState_RECEIVED_QUOTE_GIG_STATE_REJECTED
	default:
		return gigv1.ReceivedQuoteGigState_RECEIVED_QUOTE_GIG_STATE_UNSPECIFIED
	}
}

func (s *GigService) loadQuoteUserSummariesBatch(
	ctx context.Context,
	quotes []*models.Quote,
) map[uuid.UUID]*client.UserSummary {
	result := make(map[uuid.UUID]*client.UserSummary, len(quotes))
	if len(quotes) == 0 {
		return result
	}

	ids := make([]uuid.UUID, 0, len(quotes))
	seen := make(map[uuid.UUID]struct{}, len(quotes))
	for _, quote := range quotes {
		if quote == nil || quote.QuoterID == uuid.Nil {
			continue
		}
		if _, ok := seen[quote.QuoterID]; ok {
			continue
		}
		seen[quote.QuoterID] = struct{}{}
		ids = append(ids, quote.QuoterID)
	}

	if len(ids) > 0 && s.userClient != nil {
		users, err := s.userClient.BatchGetUsers(ctx, ids)
		if err != nil {
			log.Printf("[quote-list-view] batch user lookup failed: %v", err)
		} else {
			for userID, summary := range users {
				result[userID] = summary
			}
		}
	}

	for _, userID := range ids {
		if _, ok := result[userID]; ok {
			continue
		}
		result[userID] = &client.UserSummary{ID: userID}
	}
	return result
}

func enrichedUserSummaryToProto(
	summary *client.UserSummary,
	ratingSummary *models.UserRatingSummary,
) *gigv1.UserSummary {
	protoSummary := userSummaryToProto(summary)
	if protoSummary == nil || ratingSummary == nil {
		return protoSummary
	}

	avgRating := float32(ratingSummary.AvgRating)
	completedGigs := int32(ratingSummary.CompletedGigsAsPro)
	cancellationCount := int32(ratingSummary.CancellationCount)
	protoSummary.AvgRating = &avgRating
	protoSummary.CompletedGigs = &completedGigs
	protoSummary.CancellationCount = &cancellationCount
	return protoSummary
}
