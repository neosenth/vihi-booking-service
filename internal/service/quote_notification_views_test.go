package service

import (
	"testing"
	"time"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/client"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/google/uuid"
)

func TestBuildQuoteNotificationViewUsesResolvedGigMedia(t *testing.T) {
	viewerID := uuid.New()
	gigID := uuid.New()
	quoteID := uuid.New()
	quoterID := uuid.New()
	contentThumb := "https://cdn.example.com/gig-thumb.jpg"

	view := buildQuoteNotificationView(viewerID, &quoteViewContext{
		quote: &models.Quote{
			ID:        quoteID,
			GigID:     gigID,
			QuoterID:  quoterID,
			Amount:    10000,
			Currency:  "INR",
			Status:    models.QuoteStatusPending,
			CreatedAt: time.Unix(1_775_238_956, 0),
			UpdatedAt: time.Unix(1_775_238_956, 0),
		},
		gig: &models.Gig{
			ID:       gigID,
			PosterID: viewerID,
			Title:    "Sink Repair Job",
			Currency: "INR",
		},
		gigMediaURL: contentThumb,
		quoter: &client.UserSummary{
			ID:          quoterID,
			Username:    "savinay",
			DisplayName: "Savinay",
		},
	})

	if view == nil {
		t.Fatal("expected quote notification view")
	}
	if got := view.GetMediaUrl(); got != contentThumb {
		t.Fatalf("expected media_url %q, got %q", contentThumb, got)
	}
	if got := view.GetPrice(); got != 10000 {
		t.Fatalf("expected price 10000, got %d", got)
	}
	if got := view.GetCurrency(); got != "INR" {
		t.Fatalf("expected currency INR, got %q", got)
	}
}
