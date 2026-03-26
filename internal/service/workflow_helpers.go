package service

import (
	"context"
	"crypto/rand"
	"fmt"
	"math/big"

	"git.xsenth.com/neosenth/vihi-job-service/internal/models"
	"git.xsenth.com/neosenth/vihi-job-service/pkg/errutil"
	"github.com/google/uuid"
)

const happyCodeDigits = 4

func (s *JobService) loadOrderAndConversation(ctx context.Context, job *models.Job) (*models.JobOrder, uuid.UUID, *models.Bid, error) {
	if job == nil || !job.HiredBidID.Valid {
		return nil, uuid.Nil, nil, errutil.ErrNotFound
	}

	order, err := s.orderRepo.GetByJobID(ctx, job.ID)
	if err != nil {
		return nil, uuid.Nil, nil, err
	}
	if order == nil {
		return nil, uuid.Nil, nil, errutil.ErrNotFound
	}

	bid, err := s.bidRepo.GetByID(ctx, job.HiredBidID.UUID)
	if err != nil {
		return nil, uuid.Nil, nil, err
	}
	if bid == nil || !bid.ConversationID.Valid {
		return nil, uuid.Nil, nil, errutil.ErrNotFound
	}

	return order, bid.ConversationID.UUID, bid, nil
}

func generateHappyCode() (string, error) {
	upper := big.NewInt(10000)
	value, err := rand.Int(rand.Reader, upper)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%0*d", happyCodeDigits, value.Int64()), nil
}
