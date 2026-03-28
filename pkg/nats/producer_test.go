package nats

import "testing"

func TestDecorateGigEventPayloadDerivesStableIdentifiers(t *testing.T) {
	payload := decorateGigEventPayload(GigEventPayload{
		Event:          EventQuoteAccepted,
		GigID:          "gig-123",
		QuoteID:          "quote-456",
		ConversationID: "conv-789",
	})

	if payload.EventID != "conversation:conv-789:quote:quote-456:gig.quote.accepted" {
		t.Fatalf("unexpected event_id: %q", payload.EventID)
	}
	if payload.AggregateKey != "conversation:conv-789" {
		t.Fatalf("unexpected aggregate_key: %q", payload.AggregateKey)
	}
}

func TestDecorateGigEventPayloadFallsBackToGigAggregateKey(t *testing.T) {
	payload := decorateGigEventPayload(GigEventPayload{
		Event: EventCreated,
		GigID: "gig-123",
	})

	if payload.EventID != "gig:gig-123:gig.created" {
		t.Fatalf("unexpected event_id: %q", payload.EventID)
	}
	if payload.AggregateKey != "gig:gig-123" {
		t.Fatalf("unexpected aggregate_key: %q", payload.AggregateKey)
	}
}
