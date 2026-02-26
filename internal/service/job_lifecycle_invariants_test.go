package service

import (
	"testing"

	"git.xsenth.com/neosenth/vihi-job-service/internal/models"
)

func TestAcceptedDemotionsCount(t *testing.T) {
	rejected := []models.RejectedBidInfo{
		{Status: models.BidStatusAccepted},
		{Status: models.BidStatusPending},
		{Status: models.BidStatusAccepted},
	}
	if got := acceptedDemotionsCount(rejected, true); got != 3 {
		t.Fatalf("includeSelected=true: expected 3, got %d", got)
	}
	if got := acceptedDemotionsCount(rejected, false); got != 2 {
		t.Fatalf("includeSelected=false: expected 2, got %d", got)
	}
}
