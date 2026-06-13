package service

import (
	"context"
	"testing"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/google/uuid"
)

// EvaluateQuoteBlock's first branches short-circuit before any repository call,
// so they are exercised here with a zero-value service (matching the repo-free
// test style in this package). The already-quoted / verification / quota branches
// require live repositories and are covered by PlaceQuote integration behavior via
// the shared quoteVerificationDecision / quota helpers.
func TestEvaluateQuoteBlock_RepoFreeBranches(t *testing.T) {
	svc := &GigService{}
	ctx := context.Background()
	client := uuid.New()
	pro := uuid.New()

	openGig := &models.Gig{ID: uuid.New(), ClientID: client, Status: models.GigStatusOpen}
	closedGig := &models.Gig{ID: uuid.New(), ClientID: client, Status: models.GigStatusHired}

	cases := []struct {
		name   string
		gig    *models.Gig
		userID uuid.UUID
		want   QuoteBlockReason
	}{
		{"nil gig", nil, pro, QuoteBlockNone},
		{"anonymous viewer", openGig, uuid.Nil, QuoteBlockNone},
		{"viewer owns gig", openGig, client, QuoteBlockUserIsClient},
		{"gig not open", closedGig, pro, QuoteBlockGigClosed},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := svc.EvaluateQuoteBlock(ctx, tc.gig, tc.userID)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("want %v, got %v", tc.want, got)
			}
		})
	}
}
