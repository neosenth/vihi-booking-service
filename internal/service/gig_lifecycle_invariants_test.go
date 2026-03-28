package service

import (
	"testing"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
)

func TestAcceptedDemotionsCount(t *testing.T) {
	rejected := []models.RejectedQuoteInfo{
		{Status: models.QuoteStatusAccepted},
		{Status: models.QuoteStatusPending},
		{Status: models.QuoteStatusAccepted},
	}
	if got := acceptedDemotionsCount(rejected, true); got != 3 {
		t.Fatalf("includeSelected=true: expected 3, got %d", got)
	}
	if got := acceptedDemotionsCount(rejected, false); got != 2 {
		t.Fatalf("includeSelected=false: expected 2, got %d", got)
	}
}
