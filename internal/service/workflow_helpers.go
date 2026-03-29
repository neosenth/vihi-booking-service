package service

import (
	"context"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"git.xsenth.com/neosenth/vihi-gig-service/pkg/errutil"
	"github.com/google/uuid"
)

func (s *GigService) loadOrderAndConversation(ctx context.Context, gig *models.Gig) (*models.GigOrder, uuid.UUID, *models.Quote, error) {
	if gig == nil || !gig.HiredQuoteID.Valid {
		return nil, uuid.Nil, nil, errutil.ErrNotFound
	}

	order, err := s.orderRepo.GetByGigID(ctx, gig.ID)
	if err != nil {
		return nil, uuid.Nil, nil, err
	}
	if order == nil {
		return nil, uuid.Nil, nil, errutil.ErrNotFound
	}

	quote, err := s.quoteRepo.GetByID(ctx, gig.HiredQuoteID.UUID)
	if err != nil {
		return nil, uuid.Nil, nil, err
	}
	if quote == nil || !quote.ConversationID.Valid {
		return nil, uuid.Nil, nil, errutil.ErrNotFound
	}

	return order, quote.ConversationID.UUID, quote, nil
}
