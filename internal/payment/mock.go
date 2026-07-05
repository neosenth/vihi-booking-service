package payment

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Mock modes (PAYMENT_MOCK_MODE).
const (
	MockModeInstant = "instant" // default: confirm holds + (release|refund) settle immediately
	MockModeDelayed = "delayed" // confirm holds, but payout settles after a delay / SimulateSettle
	MockModeFail    = "fail"    // confirm fails (PaymentFailed)
)

// Synthetic ref prefixes — written into the same nullable provider_* columns a
// real PSP would use, so swapping providers is purely an adapter change.
const (
	mockOrderPrefix    = "mock_ord_"
	mockPaymentPrefix  = "mock_pay_"
	mockTransferPrefix = "mock_trf_"
	mockRefundPrefix   = "mock_rfnd_"
	mockEscrowPrefix   = "mock_esc_"
)

// MockPaymentProvider implements PaymentProvider with simulated money. It NEVER
// drives a workflow transition itself: it returns a result AND emits
// InternalEvents through the injected EmitFunc, and the booking-service consumer is
// the only thing that applies transitions (PIVOT_IMPLEMENTATION_PLAN.md §2.3 /
// §2.9 #4). CreatePaymentIntent in particular only AUTHORIZES — it never returns
// HELD and never emits EscrowHeld; holding happens at ConfirmOrCapture.
type MockPaymentProvider struct {
	mode        string
	currency    string
	settleDelay time.Duration
	emit        EmitFunc
	now         func() time.Time
}

// MockConfig configures a MockPaymentProvider.
type MockConfig struct {
	Mode        string
	Currency    string
	SettleDelay time.Duration
	// Emit publishes an InternalEvent (typically the NATS producer). May be nil
	// in tests that only assert on returned results.
	Emit EmitFunc
	// Now is injectable for deterministic tests; defaults to time.Now.
	Now func() time.Time
}

// NewMockPaymentProvider builds a MockPaymentProvider, defaulting unknown modes
// to instant.
func NewMockPaymentProvider(cfg MockConfig) *MockPaymentProvider {
	mode := strings.ToLower(strings.TrimSpace(cfg.Mode))
	switch mode {
	case MockModeInstant, MockModeDelayed, MockModeFail:
	default:
		mode = MockModeInstant
	}
	currency := cfg.Currency
	if currency == "" {
		currency = "INR"
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &MockPaymentProvider{
		mode:        mode,
		currency:    currency,
		settleDelay: cfg.SettleDelay,
		emit:        cfg.Emit,
		now:         nowFn,
	}
}

// Name implements PaymentProvider.
func (m *MockPaymentProvider) Name() string { return "mock" }

func (m *MockPaymentProvider) emitEvent(e InternalEvent) {
	if m.emit == nil {
		return
	}
	if e.EventID == "" {
		e.EventID = uuid.NewString()
	}
	if e.Currency == "" {
		e.Currency = m.currency
	}
	m.emit(e)
}

// CreatePaymentIntent always AUTHORIZES (never HELD) and returns a server-hosted
// redirect URL. No event is emitted here — the workflow does not transition on
// PAY_ADVANCE (§2.9 #4); the hold (and EscrowHeld) come from ConfirmOrCapture.
func (m *MockPaymentProvider) CreatePaymentIntent(_ context.Context, req CreateIntentRequest) (PaymentIntentResult, error) {
	orderID := mockOrderPrefix + uuid.NewString()
	return PaymentIntentResult{
		ProviderOrderID: orderID,
		Status:          StatusAuthorized,
		Checkout: CheckoutHandle{
			Kind:  CheckoutKindRedirectURL,
			Value: fmt.Sprintf("vihi://mock-checkout/%s", orderID),
		},
	}, nil
}

// ConfirmOrCapture is where the hold happens. It emits events for the consumer
// to apply; the returned Status reflects the provider's view but is NOT applied
// synchronously by the caller.
//
//	instant: emits PaymentAuthorized + EscrowHeld -> HELD
//	delayed: emits PaymentAuthorized + EscrowHeld -> HELD (payout deferred)
//	fail:    emits PaymentFailed -> FAILED
func (m *MockPaymentProvider) ConfirmOrCapture(_ context.Context, req ConfirmRequest) (PaymentIntentResult, error) {
	paymentID := mockPaymentPrefix + uuid.NewString()

	if m.mode == MockModeFail {
		m.emitEvent(InternalEvent{
			Type:          EventPaymentFailed,
			ProviderRef:   req.ProviderOrderID,
			NewStatus:     StatusFailed,
			FailureReason: "mock_mode=fail",
		})
		return PaymentIntentResult{
			ProviderOrderID:   req.ProviderOrderID,
			ProviderPaymentID: paymentID,
			Status:            StatusFailed,
		}, nil
	}

	// instant + delayed both authorize then hold.
	m.emitEvent(InternalEvent{
		Type:        EventPaymentAuthorized,
		ProviderRef: paymentID,
		NewStatus:   StatusAuthorized,
	})
	m.emitEvent(InternalEvent{
		Type:        EventEscrowHeld,
		ProviderRef: mockEscrowPrefix + uuid.NewString(),
		NewStatus:   StatusHeld,
	})
	return PaymentIntentResult{
		ProviderOrderID:   req.ProviderOrderID,
		ProviderPaymentID: paymentID,
		Status:            StatusHeld,
	}, nil
}

// ReleaseEscrow splits net->pro, fee->platform.
//
//	instant: emits EscrowReleased + PayoutCompleted -> PAID_OUT
//	delayed: emits EscrowReleased -> RELEASED; PayoutCompleted is deferred until
//	         the settle delay elapses (driven by SimulateSettle in the service).
func (m *MockPaymentProvider) ReleaseEscrow(_ context.Context, req ReleaseRequest) (PayoutResult, error) {
	transferID := mockTransferPrefix + uuid.NewString()
	net := req.AmountMinor - req.PlatformFeeMinor
	if net < 0 {
		net = 0
	}

	m.emitEvent(InternalEvent{
		Type:             EventEscrowReleased,
		ProviderRef:      req.ProviderOrderID,
		AmountMinor:      req.AmountMinor,
		NetMinor:         net,
		PlatformFeeMinor: req.PlatformFeeMinor,
		NewStatus:        StatusReleased,
	})

	if m.mode == MockModeDelayed {
		// Payout settles later (SimulateSettle / settle delay). Caller stays at
		// RELEASED until then.
		return PayoutResult{
			ProviderTransferID: transferID,
			Status:             StatusReleased,
		}, nil
	}

	m.emitEvent(InternalEvent{
		Type:             EventPayoutCompleted,
		ProviderRef:      transferID,
		AmountMinor:      req.AmountMinor,
		NetMinor:         net,
		PlatformFeeMinor: req.PlatformFeeMinor,
		NewStatus:        StatusPaidOut,
	})
	return PayoutResult{
		ProviderTransferID: transferID,
		Status:             StatusPaidOut,
	}, nil
}

// SettlePayout completes a previously-released payout (the deferred branch of
// the delayed mode). The service calls this from SimulateSettle.
func (m *MockPaymentProvider) SettlePayout(_ context.Context, providerTransferID string, amountMinor, netMinor, feeMinor int64) PayoutResult {
	m.emitEvent(InternalEvent{
		Type:             EventPayoutCompleted,
		ProviderRef:      providerTransferID,
		AmountMinor:      amountMinor,
		NetMinor:         netMinor,
		PlatformFeeMinor: feeMinor,
		NewStatus:        StatusPaidOut,
	})
	return PayoutResult{ProviderTransferID: providerTransferID, Status: StatusPaidOut}
}

// Refund refunds the held/authorized amount and emits RefundCompleted.
func (m *MockPaymentProvider) Refund(_ context.Context, req RefundRequest) (RefundResult, error) {
	refundID := mockRefundPrefix + uuid.NewString()
	m.emitEvent(InternalEvent{
		Type:          EventRefundCompleted,
		ProviderRef:   refundID,
		AmountMinor:   req.AmountMinor,
		NewStatus:     StatusRefunded,
		FailureReason: req.Reason,
	})
	return RefundResult{ProviderRefundID: refundID, Status: StatusRefunded}, nil
}

// GetStatus is a reconciliation stub for the mock (no external truth to read).
func (m *MockPaymentProvider) GetStatus(_ context.Context, providerOrderID string) (StatusResult, error) {
	return StatusResult{Status: StatusHeld, ProviderPaymentID: providerOrderID}, nil
}

// HandleWebhook is a no-op for the mock — events flow through the publisher, not
// inbound webhooks. This is exactly where a real adapter re-injects events.
func (m *MockPaymentProvider) HandleWebhook(_ context.Context, _ WebhookEnvelope) ([]InternalEvent, error) {
	return nil, nil
}

// SettleDelay reports the configured payout settle delay (delayed mode).
func (m *MockPaymentProvider) SettleDelay() time.Duration { return m.settleDelay }

// Mode reports the configured mock mode.
func (m *MockPaymentProvider) Mode() string { return m.mode }

var _ PaymentProvider = (*MockPaymentProvider)(nil)
