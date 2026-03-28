package service

import (
	"context"
	"log"
	"strings"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"git.xsenth.com/neosenth/vihi-gig-service/pkg/errutil"
	"github.com/google/uuid"
)

func (s *GigService) BatchGetQuoteNotificationViews(
	ctx context.Context,
	viewerID uuid.UUID,
	quoteIDs []string,
) ([]*gigv1.QuoteNotificationView, error) {
	if viewerID == uuid.Nil || len(quoteIDs) == 0 {
		return nil, nil
	}

	const maxQuoteIDs = 100
	if len(quoteIDs) > maxQuoteIDs {
		quoteIDs = quoteIDs[:maxQuoteIDs]
	}

	seen := make(map[uuid.UUID]struct{}, len(quoteIDs))
	views := make([]*gigv1.QuoteNotificationView, 0, len(quoteIDs))
	for _, rawID := range quoteIDs {
		quoteID, err := uuid.Parse(strings.TrimSpace(rawID))
		if err != nil || quoteID == uuid.Nil {
			continue
		}
		if _, exists := seen[quoteID]; exists {
			continue
		}
		seen[quoteID] = struct{}{}

		view, err := s.buildQuoteNotificationView(ctx, viewerID, quoteID)
		if err != nil {
			log.Printf("[quote-notification-view] skip viewer=%s quote=%s: %v", viewerID, quoteID, err)
			continue
		}
		if view != nil {
			views = append(views, view)
		}
	}

	return views, nil
}

func (s *GigService) buildQuoteNotificationView(
	ctx context.Context,
	viewerID uuid.UUID,
	quoteID uuid.UUID,
) (*gigv1.QuoteNotificationView, error) {
	quote, err := s.quoteRepo.GetByID(ctx, quoteID)
	if err != nil {
		if err == errutil.ErrNotFound {
			return nil, nil
		}
		return nil, err
	}
	if quote == nil {
		return nil, nil
	}

	gig, err := s.gigRepo.GetByID(ctx, quote.GigID)
	if err != nil {
		if err == errutil.ErrNotFound {
			return nil, nil
		}
		return nil, err
	}
	if gig == nil {
		return nil, nil
	}

	isPoster := viewerID == gig.PosterID
	isQuoter := viewerID == quote.QuoterID
	if !isPoster && !isQuoter {
		return nil, nil
	}

	view := &gigv1.QuoteNotificationView{
		QuoteId:    quote.ID.String(),
		GigId:      gig.ID.String(),
		ViewerId:   viewerID.String(),
		GigTitle:   gig.Title,
		Price:      quote.Amount,
		Currency:   firstNonEmpty(quote.Currency, gig.Currency),
		MediaUrl:   s.gigContentThumbnailURL(ctx, gig.ContentID),
		ContentId:  gig.ContentID.String(),
		ConversationId: "",
	}
	if quote.ConversationID.Valid {
		view.ConversationId = quote.ConversationID.UUID.String()
	}

	switch quote.Status {
	case models.QuoteStatusPending:
		if !isPoster {
			return nil, nil
		}
		view.State = gigv1.QuoteNotificationViewState_QUOTE_NOTIFICATION_VIEW_STATE_PENDING
		view.Title = "Quote alert"
		view.Body = "A quote was placed on your gig"
		view.Actions = []*gigv1.QuoteNotificationAction{
			quoteNotificationAction(
				gigv1.QuoteNotificationActionType_QUOTE_NOTIFICATION_ACTION_TYPE_ACCEPT_QUOTE,
				"Accept",
				gigv1.QuoteNotificationActionStyle_QUOTE_NOTIFICATION_ACTION_STYLE_PRIMARY,
				"",
				true,
			),
			quoteNotificationAction(
				gigv1.QuoteNotificationActionType_QUOTE_NOTIFICATION_ACTION_TYPE_REJECT_QUOTE,
				"Reject",
				gigv1.QuoteNotificationActionStyle_QUOTE_NOTIFICATION_ACTION_STYLE_DESTRUCTIVE,
				"",
				true,
			),
		}
	case models.QuoteStatusAccepted, models.QuoteStatusHired:
		view.State = gigv1.QuoteNotificationViewState_QUOTE_NOTIFICATION_VIEW_STATE_ACCEPTED
		view.Title = "Quote alert"
		if isPoster {
			view.Body = "Quote accepted"
		} else {
			view.Body = "Your quote was accepted"
		}
		if strings.TrimSpace(view.GetConversationId()) != "" {
			view.Actions = []*gigv1.QuoteNotificationAction{
				quoteNotificationAction(
					gigv1.QuoteNotificationActionType_QUOTE_NOTIFICATION_ACTION_TYPE_OPEN_CHAT,
					"Open Chat",
					gigv1.QuoteNotificationActionStyle_QUOTE_NOTIFICATION_ACTION_STYLE_PRIMARY,
					"vihi://chat/"+view.GetConversationId(),
					true,
				),
			}
		} else {
			view.Actions = []*gigv1.QuoteNotificationAction{
				quoteNotificationAction(
					gigv1.QuoteNotificationActionType_QUOTE_NOTIFICATION_ACTION_TYPE_VIEW_GIG,
					"View Gig",
					gigv1.QuoteNotificationActionStyle_QUOTE_NOTIFICATION_ACTION_STYLE_SECONDARY,
					"vihi://gig/"+gig.ID.String(),
					true,
				),
			}
		}
	case models.QuoteStatusRejected:
		view.State = gigv1.QuoteNotificationViewState_QUOTE_NOTIFICATION_VIEW_STATE_REJECTED
		view.Title = "Quote alert"
		if isPoster {
			view.Body = "Quote rejected"
		} else {
			view.Body = "Your quote was rejected"
		}
	case models.QuoteStatusWithdrawn:
		view.State = gigv1.QuoteNotificationViewState_QUOTE_NOTIFICATION_VIEW_STATE_WITHDRAWN
		view.Title = "Quote alert"
		if isPoster {
			view.Body = "The quoter withdrew this quote"
		} else {
			view.Body = "You withdrew this quote"
		}
	default:
		return nil, nil
	}

	return view, nil
}

func quoteNotificationAction(
	actionType gigv1.QuoteNotificationActionType,
	label string,
	style gigv1.QuoteNotificationActionStyle,
	deepLink string,
	enabled bool,
) *gigv1.QuoteNotificationAction {
	return &gigv1.QuoteNotificationAction{
		ActionType: actionType,
		Label:      strings.TrimSpace(label),
		Style:      style,
		DeepLink:   strings.TrimSpace(deepLink),
		Enabled:    enabled,
	}
}
