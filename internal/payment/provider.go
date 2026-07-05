package payment

import "context"

// PaymentProvider is the ports-&-adapters seam for the payment rail
// (PIVOT_IMPLEMENTATION_PLAN.md §2.2). MockPaymentProvider implements it today;
// a real PSP (Razorpay Route / Cashfree Easy Split) plugs in as a single new
// adapter implementing this interface, with NO change to callers, the wire
// contract, or the DB schema.
//
// HARD BOUNDARY: an implementation never receives raw card/CVV/bank/UPI data —
// only an opaque CheckoutReturnToken and provider_* references (SAQ-A posture).
// The customer authorizes funds on a server-hosted redirect URL (CheckoutHandle).
type PaymentProvider interface {
	// Name returns the provider key ("mock", "razorpay", "cashfree").
	Name() string

	// CreatePaymentIntent creates the advance intent. AmountMinor is the TOTAL
	// the customer pays (service price + platform fee, full-in-escrow);
	// PlatformFeeMinor is passed at intent time so split-at-create PSPs work.
	CreatePaymentIntent(ctx context.Context, req CreateIntentRequest) (PaymentIntentResult, error)

	// ConfirmOrCapture confirms/captures an authorized intent. A confirmed
	// intent is HELD in escrow.
	ConfirmOrCapture(ctx context.Context, req ConfirmRequest) (PaymentIntentResult, error)

	// ReleaseEscrow releases held funds on completion: net -> pro, fee ->
	// platform. The provider always receives their full quote.
	ReleaseEscrow(ctx context.Context, req ReleaseRequest) (PayoutResult, error)

	// Refund refunds a held/authorized intent (cancel / dispute resolution).
	Refund(ctx context.Context, req RefundRequest) (RefundResult, error)

	// GetStatus reconciles the current status of a provider order.
	GetStatus(ctx context.Context, providerOrderID string) (StatusResult, error)

	// HandleWebhook translates a signed PSP webhook into provider-agnostic
	// InternalEvents (no-op for the mock; the re-injection point for a real
	// adapter).
	HandleWebhook(ctx context.Context, raw WebhookEnvelope) ([]InternalEvent, error)
}

// CreateIntentRequest is the input to CreatePaymentIntent.
type CreateIntentRequest struct {
	IdempotencyKey   string
	BookingID        string
	ServiceID        string
	PayerID          string
	PayeeID          string
	Currency         string
	PayoutAccountRef string
	// AmountMinor is the TOTAL the customer pays = service price + platform fee
	// (full-in-escrow).
	AmountMinor int64
	// PlatformFeeMinor is the ViHi fee (<=10% of the service price), kept on
	// release; passed at intent time so Cashfree split-at-create works (§2.9 #3).
	PlatformFeeMinor int64
}

// ConfirmRequest is the input to ConfirmOrCapture.
type ConfirmRequest struct {
	IdempotencyKey      string
	ProviderOrderID     string
	CheckoutReturnToken string
}

// ReleaseRequest is the input to ReleaseEscrow.
type ReleaseRequest struct {
	IdempotencyKey   string
	ProviderOrderID  string
	PayeeAccountRef  string
	Currency         string
	AmountMinor      int64 // gross held (service price + fee)
	PlatformFeeMinor int64 // fee kept by the platform
}

// RefundRequest is the input to Refund.
type RefundRequest struct {
	IdempotencyKey  string
	ProviderOrderID string
	Currency        string
	Reason          string
	AmountMinor     int64
}

// CheckoutHandle is the ONLY artifact the client touches. It is ALWAYS a
// server-hosted redirect URL so a real PSP SDK is wrapped server-side and the
// app never gains an SDK dependency or a UI branch (§2.9 #1).
type CheckoutHandle struct {
	Kind  string // always "redirect_url"
	Value string
}

// CheckoutKindRedirectURL is the only supported CheckoutHandle kind.
const CheckoutKindRedirectURL = "redirect_url"

// PaymentIntentResult is the result of CreatePaymentIntent / ConfirmOrCapture.
type PaymentIntentResult struct {
	ProviderOrderID   string
	ProviderPaymentID string
	Status            InternalStatus
	Checkout          CheckoutHandle
}

// PayoutResult is the result of ReleaseEscrow.
type PayoutResult struct {
	ProviderTransferID string
	Status             InternalStatus
}

// RefundResult is the result of Refund.
type RefundResult struct {
	ProviderRefundID string
	Status           InternalStatus
}

// StatusResult is the result of GetStatus.
type StatusResult struct {
	Status            InternalStatus
	ProviderPaymentID string
}

// WebhookEnvelope is the raw signed PSP webhook handed to HandleWebhook.
type WebhookEnvelope struct {
	Signature string
	Headers   map[string]string
	Body      []byte
}
