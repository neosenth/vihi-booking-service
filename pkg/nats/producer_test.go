package nats

import "testing"

func TestDecorateJobEventPayloadDerivesStableIdentifiers(t *testing.T) {
	payload := decorateJobEventPayload(JobEventPayload{
		Event:          EventBidAccepted,
		JobID:          "job-123",
		BidID:          "bid-456",
		ConversationID: "conv-789",
	})

	if payload.EventID != "conversation:conv-789:bid:bid-456:job.bid.accepted" {
		t.Fatalf("unexpected event_id: %q", payload.EventID)
	}
	if payload.AggregateKey != "conversation:conv-789" {
		t.Fatalf("unexpected aggregate_key: %q", payload.AggregateKey)
	}
}

func TestDecorateJobEventPayloadFallsBackToJobAggregateKey(t *testing.T) {
	payload := decorateJobEventPayload(JobEventPayload{
		Event: EventCreated,
		JobID: "job-123",
	})

	if payload.EventID != "job:job-123:job.created" {
		t.Fatalf("unexpected event_id: %q", payload.EventID)
	}
	if payload.AggregateKey != "job:job-123" {
		t.Fatalf("unexpected aggregate_key: %q", payload.AggregateKey)
	}
}
