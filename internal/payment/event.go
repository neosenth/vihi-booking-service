package payment

// InternalStatus is the provider-agnostic money lifecycle — the single source
// of money truth (PIVOT_IMPLEMENTATION_PLAN.md §2.4):
//
//	CREATED -> AUTHORIZED -> HELD -> RELEASED -> PAID_OUT  (or -> REFUNDED / -> FAILED)
//
// It is independent of any PSP's status vocabulary; adapters map their statuses
// onto these constants. The string values are exactly the values stored in the
// payment_intents.internal_status column (and its CHECK constraint).
type InternalStatus string

const (
	StatusCreated    InternalStatus = "created"
	StatusAuthorized InternalStatus = "authorized"
	StatusHeld       InternalStatus = "held"
	StatusReleased   InternalStatus = "released"
	StatusPaidOut    InternalStatus = "paid_out"
	StatusRefunded   InternalStatus = "refunded"
	StatusFailed     InternalStatus = "failed"
)

// Valid reports whether s is a known internal status.
func (s InternalStatus) Valid() bool {
	switch s {
	case StatusCreated, StatusAuthorized, StatusHeld, StatusReleased,
		StatusPaidOut, StatusRefunded, StatusFailed:
		return true
	default:
		return false
	}
}

// EventType is the provider-agnostic internal event published to NATS for
// booking-service to consume (PIVOT_IMPLEMENTATION_PLAN.md §2.5). A real adapter's
// HandleWebhook translates PSP webhooks into exactly these events, so the
// downstream consumer never learns which provider is in use.
type EventType string

const (
	// EventPaymentAuthorized — the customer authorized the advance (funds not
	// yet held). Informational.
	EventPaymentAuthorized EventType = "PaymentAuthorized"
	// EventEscrowHeld — funds are held in escrow. Drives the booking workflow
	// awaiting_advance_payment -> awaiting_pro_start.
	EventEscrowHeld EventType = "EscrowHeld"
	// EventEscrowReleased — escrow released on completion; ledger split applied.
	EventEscrowReleased EventType = "EscrowReleased"
	// EventPayoutCompleted — the pro's net was paid out.
	EventPayoutCompleted EventType = "PayoutCompleted"
	// EventRefundCompleted — the advance was refunded (cancel / dispute).
	EventRefundCompleted EventType = "RefundCompleted"
	// EventPaymentFailed — authorization / capture failed; workflow stays in
	// awaiting_advance_payment and surfaces a retry.
	EventPaymentFailed EventType = "PaymentFailed"
	// EventPayoutFailed — a payout attempt failed; staff can retry.
	EventPayoutFailed EventType = "PayoutFailed"
	// EventDisputeRaised — a participant raised a dispute.
	EventDisputeRaised EventType = "DisputeRaised"
	// EventDisputeResolved — staff resolved a dispute.
	EventDisputeResolved EventType = "DisputeResolved"
)

// InternalEvent is the provider-agnostic event the service publishes to NATS
// after an authoritative money transition. It carries everything booking-service
// needs to drive a version-CAS workflow transition, deduplicated by EventID.
// (PIVOT_IMPLEMENTATION_PLAN.md §2.5.)
type InternalEvent struct {
	Type               EventType      `json:"type"`
	EventID            string         `json:"event_id"`
	PaymentIntentID    string         `json:"payment_intent_id,omitempty"`
	BookingID          string         `json:"booking_id,omitempty"`
	ServiceID          string         `json:"service_id,omitempty"`
	WorkflowInstanceID string         `json:"workflow_instance_id,omitempty"`
	AmountMinor        int64          `json:"amount_minor,omitempty"`
	NetMinor           int64          `json:"net_minor,omitempty"`
	PlatformFeeMinor   int64          `json:"platform_fee_minor,omitempty"`
	Currency           string         `json:"currency,omitempty"`
	NewStatus          InternalStatus `json:"new_status,omitempty"`
	ProviderRef        string         `json:"provider_ref,omitempty"`
	FailureReason      string         `json:"failure_reason,omitempty"`
}

// EmitFunc is injected into a PaymentProvider so the provider can publish
// InternalEvents without owning the transport. In the mock this is how the
// provider signals transitions (it NEVER applies a transition itself — §2.9 #4);
// in a real adapter HandleWebhook returns events and the service emits them.
type EmitFunc func(InternalEvent)
