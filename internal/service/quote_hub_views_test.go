package service

import (
	"testing"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
)

func TestReceivedQuoteGigStateMappingsIncludeRejected(t *testing.T) {
	if got := LoadReceivedQuoteGigStateFilter(
		gigv1.ReceivedQuoteGigState_RECEIVED_QUOTE_GIG_STATE_REJECTED,
	); got != models.QuoteStatusRejected {
		t.Fatalf("LoadReceivedQuoteGigStateFilter(rejected) = %q, want %q", got, models.QuoteStatusRejected)
	}

	if got := receivedQuoteGigStateToProto(models.QuoteStatusRejected); got !=
		gigv1.ReceivedQuoteGigState_RECEIVED_QUOTE_GIG_STATE_REJECTED {
		t.Fatalf("receivedQuoteGigStateToProto(rejected) = %v, want rejected", got)
	}
}
