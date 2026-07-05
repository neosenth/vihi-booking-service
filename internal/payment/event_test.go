package payment

import "testing"

func TestInternalStatus_Valid(t *testing.T) {
	valid := []InternalStatus{
		StatusCreated, StatusAuthorized, StatusHeld, StatusReleased,
		StatusPaidOut, StatusRefunded, StatusFailed,
	}
	for _, s := range valid {
		if !s.Valid() {
			t.Fatalf("status %q reported invalid, want valid", s)
		}
	}
	invalid := []InternalStatus{"", "pending", "captured", "HELD", "settled"}
	for _, s := range invalid {
		if s.Valid() {
			t.Fatalf("status %q reported valid, want invalid", s)
		}
	}
}

// The string values are the exact tokens stored in the
// payment_intents.internal_status column (and its CHECK constraint). Pin them so
// a rename can't silently break the DB contract.
func TestInternalStatus_WireValues(t *testing.T) {
	cases := map[InternalStatus]string{
		StatusCreated:    "created",
		StatusAuthorized: "authorized",
		StatusHeld:       "held",
		StatusReleased:   "released",
		StatusPaidOut:    "paid_out",
		StatusRefunded:   "refunded",
		StatusFailed:     "failed",
	}
	for s, want := range cases {
		if string(s) != want {
			t.Fatalf("status %v string = %q, want %q", s, string(s), want)
		}
	}
}

func TestEventType_WireValues(t *testing.T) {
	cases := map[EventType]string{
		EventPaymentAuthorized: "PaymentAuthorized",
		EventEscrowHeld:        "EscrowHeld",
		EventEscrowReleased:    "EscrowReleased",
		EventPayoutCompleted:   "PayoutCompleted",
		EventRefundCompleted:   "RefundCompleted",
		EventPaymentFailed:     "PaymentFailed",
		EventPayoutFailed:      "PayoutFailed",
		EventDisputeRaised:     "DisputeRaised",
		EventDisputeResolved:   "DisputeResolved",
	}
	for e, want := range cases {
		if string(e) != want {
			t.Fatalf("event %v string = %q, want %q", e, string(e), want)
		}
	}
}
