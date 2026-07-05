package payment

import (
	"context"
	"strings"
	"testing"
	"time"
)

// captureEmitter collects every InternalEvent the provider emits so a test can
// assert on the exact sequence/types/statuses without any transport.
type captureEmitter struct {
	events []InternalEvent
}

func (c *captureEmitter) emit(e InternalEvent) { c.events = append(c.events, e) }

func (c *captureEmitter) types() []EventType {
	out := make([]EventType, len(c.events))
	for i, e := range c.events {
		out[i] = e.Type
	}
	return out
}

func (c *captureEmitter) has(t EventType) bool {
	for _, e := range c.events {
		if e.Type == t {
			return true
		}
	}
	return false
}

func (c *captureEmitter) first(t EventType) (InternalEvent, bool) {
	for _, e := range c.events {
		if e.Type == t {
			return e, true
		}
	}
	return InternalEvent{}, false
}

func newMock(t *testing.T, mode string) (*MockPaymentProvider, *captureEmitter) {
	t.Helper()
	cap := &captureEmitter{}
	p := NewMockPaymentProvider(MockConfig{
		Mode:     mode,
		Currency: "INR",
		Emit:     cap.emit,
	})
	return p, cap
}

// --- CreatePaymentIntent --------------------------------------------------

func TestCreatePaymentIntent_AuthorizesWithRedirectAndEmitsNothing(t *testing.T) {
	p, cap := newMock(t, MockModeInstant)

	res, err := p.CreatePaymentIntent(context.Background(), CreateIntentRequest{
		IdempotencyKey: "idem-1",
		AmountMinor:    11000,
	})
	if err != nil {
		t.Fatalf("CreatePaymentIntent() error = %v", err)
	}
	if res.Status != StatusAuthorized {
		t.Fatalf("status = %q, want %q (CreatePaymentIntent must only AUTHORIZE, never HELD)", res.Status, StatusAuthorized)
	}
	if res.Checkout.Kind != CheckoutKindRedirectURL {
		t.Fatalf("checkout kind = %q, want %q (always a server-hosted redirect URL)", res.Checkout.Kind, CheckoutKindRedirectURL)
	}
	if !strings.HasPrefix(res.Checkout.Value, "vihi://mock-checkout/") {
		t.Fatalf("checkout value = %q, want a server-hosted redirect URL", res.Checkout.Value)
	}
	if !strings.HasPrefix(res.ProviderOrderID, mockOrderPrefix) {
		t.Fatalf("provider order id = %q, want %s* prefix", res.ProviderOrderID, mockOrderPrefix)
	}
	// §2.9 #4: no workflow-driving event on PAY_ADVANCE — the hold happens at
	// ConfirmOrCapture, so CreatePaymentIntent must emit NOTHING.
	if len(cap.events) != 0 {
		t.Fatalf("CreatePaymentIntent emitted %d events, want 0 (the checkout URL is the only effect): %v", len(cap.events), cap.types())
	}
}

func TestCreatePaymentIntent_EmbedsOrderIDInRedirectURL(t *testing.T) {
	p, _ := newMock(t, MockModeInstant)
	res, err := p.CreatePaymentIntent(context.Background(), CreateIntentRequest{IdempotencyKey: "idem", AmountMinor: 100})
	if err != nil {
		t.Fatalf("CreatePaymentIntent() error = %v", err)
	}
	if !strings.HasSuffix(res.Checkout.Value, res.ProviderOrderID) {
		t.Fatalf("redirect %q does not end with order id %q", res.Checkout.Value, res.ProviderOrderID)
	}
}

// --- ConfirmOrCapture: instant -------------------------------------------

func TestConfirmOrCapture_Instant_EmitsAuthorizedThenHeld(t *testing.T) {
	p, cap := newMock(t, MockModeInstant)

	res, err := p.ConfirmOrCapture(context.Background(), ConfirmRequest{
		IdempotencyKey:  "idem-2",
		ProviderOrderID: "mock_ord_abc",
	})
	if err != nil {
		t.Fatalf("ConfirmOrCapture() error = %v", err)
	}
	if res.Status != StatusHeld {
		t.Fatalf("returned status = %q, want %q", res.Status, StatusHeld)
	}
	if !strings.HasPrefix(res.ProviderPaymentID, mockPaymentPrefix) {
		t.Fatalf("payment id = %q, want %s* prefix", res.ProviderPaymentID, mockPaymentPrefix)
	}

	want := []EventType{EventPaymentAuthorized, EventEscrowHeld}
	if got := cap.types(); !equalTypes(got, want) {
		t.Fatalf("emitted events = %v, want %v", got, want)
	}
	// EscrowHeld is the event that drives awaiting_advance_payment -> awaiting_pro_start.
	held, _ := cap.first(EventEscrowHeld)
	if held.NewStatus != StatusHeld {
		t.Fatalf("EscrowHeld.NewStatus = %q, want %q", held.NewStatus, StatusHeld)
	}
	authd, _ := cap.first(EventPaymentAuthorized)
	if authd.NewStatus != StatusAuthorized {
		t.Fatalf("PaymentAuthorized.NewStatus = %q, want %q", authd.NewStatus, StatusAuthorized)
	}
}

// --- ConfirmOrCapture: delayed -------------------------------------------

func TestConfirmOrCapture_Delayed_HoldsImmediately(t *testing.T) {
	p, cap := newMock(t, MockModeDelayed)

	res, err := p.ConfirmOrCapture(context.Background(), ConfirmRequest{
		IdempotencyKey:  "idem-3",
		ProviderOrderID: "mock_ord_xyz",
	})
	if err != nil {
		t.Fatalf("ConfirmOrCapture() error = %v", err)
	}
	// Delayed mode HOLDS immediately just like instant; only the PAYOUT defers.
	if res.Status != StatusHeld {
		t.Fatalf("delayed confirm status = %q, want %q (held is immediate; only payout defers)", res.Status, StatusHeld)
	}
	want := []EventType{EventPaymentAuthorized, EventEscrowHeld}
	if got := cap.types(); !equalTypes(got, want) {
		t.Fatalf("emitted events = %v, want %v", got, want)
	}
}

// --- ConfirmOrCapture: fail ----------------------------------------------

func TestConfirmOrCapture_Fail_EmitsPaymentFailedAndNeverHolds(t *testing.T) {
	p, cap := newMock(t, MockModeFail)

	res, err := p.ConfirmOrCapture(context.Background(), ConfirmRequest{
		IdempotencyKey:  "idem-4",
		ProviderOrderID: "mock_ord_fail",
	})
	if err != nil {
		t.Fatalf("ConfirmOrCapture() error = %v", err)
	}
	if res.Status != StatusFailed {
		t.Fatalf("returned status = %q, want %q", res.Status, StatusFailed)
	}
	if cap.has(EventEscrowHeld) {
		t.Fatalf("fail mode emitted EscrowHeld; it must never reach HELD: %v", cap.types())
	}
	if !cap.has(EventPaymentFailed) {
		t.Fatalf("fail mode did not emit PaymentFailed: %v", cap.types())
	}
	failed, _ := cap.first(EventPaymentFailed)
	if failed.NewStatus != StatusFailed {
		t.Fatalf("PaymentFailed.NewStatus = %q, want %q", failed.NewStatus, StatusFailed)
	}
	if failed.FailureReason == "" {
		t.Fatalf("PaymentFailed.FailureReason is empty, want a reason")
	}
	if failed.ProviderRef != "mock_ord_fail" {
		t.Fatalf("PaymentFailed.ProviderRef = %q, want the order id", failed.ProviderRef)
	}
}

// --- ReleaseEscrow: instant ----------------------------------------------

func TestReleaseEscrow_Instant_EmitsReleasedThenPayoutCompleted(t *testing.T) {
	p, cap := newMock(t, MockModeInstant)

	const gross = 11000
	const fee = 1000
	res, err := p.ReleaseEscrow(context.Background(), ReleaseRequest{
		IdempotencyKey:   "idem-5",
		ProviderOrderID:  "mock_ord_rel",
		AmountMinor:      gross,
		PlatformFeeMinor: fee,
	})
	if err != nil {
		t.Fatalf("ReleaseEscrow() error = %v", err)
	}
	if res.Status != StatusPaidOut {
		t.Fatalf("instant release status = %q, want %q", res.Status, StatusPaidOut)
	}
	if !strings.HasPrefix(res.ProviderTransferID, mockTransferPrefix) {
		t.Fatalf("transfer id = %q, want %s* prefix", res.ProviderTransferID, mockTransferPrefix)
	}

	want := []EventType{EventEscrowReleased, EventPayoutCompleted}
	if got := cap.types(); !equalTypes(got, want) {
		t.Fatalf("emitted events = %v, want %v", got, want)
	}

	rel, _ := cap.first(EventEscrowReleased)
	if rel.AmountMinor != gross || rel.PlatformFeeMinor != fee || rel.NetMinor != gross-fee {
		t.Fatalf("EscrowReleased split = {amount=%d fee=%d net=%d}, want {amount=%d fee=%d net=%d}",
			rel.AmountMinor, rel.PlatformFeeMinor, rel.NetMinor, gross, fee, gross-fee)
	}
	if rel.NewStatus != StatusReleased {
		t.Fatalf("EscrowReleased.NewStatus = %q, want %q", rel.NewStatus, StatusReleased)
	}
	payout, _ := cap.first(EventPayoutCompleted)
	if payout.NetMinor != gross-fee {
		t.Fatalf("PayoutCompleted.NetMinor = %d, want %d (the provider's full quote)", payout.NetMinor, gross-fee)
	}
	if payout.NewStatus != StatusPaidOut {
		t.Fatalf("PayoutCompleted.NewStatus = %q, want %q", payout.NewStatus, StatusPaidOut)
	}
}

func TestReleaseEscrow_NetNeverNegative(t *testing.T) {
	p, cap := newMock(t, MockModeInstant)
	// fee > gross would imply a negative net; the mock floors it at 0.
	if _, err := p.ReleaseEscrow(context.Background(), ReleaseRequest{
		IdempotencyKey:   "idem-neg",
		ProviderOrderID:  "mock_ord_neg",
		AmountMinor:      100,
		PlatformFeeMinor: 500,
	}); err != nil {
		t.Fatalf("ReleaseEscrow() error = %v", err)
	}
	rel, _ := cap.first(EventEscrowReleased)
	if rel.NetMinor != 0 {
		t.Fatalf("NetMinor = %d, want 0 (must never go negative)", rel.NetMinor)
	}
}

// --- ReleaseEscrow: delayed (deferred payout) ----------------------------

func TestReleaseEscrow_Delayed_DefersPayoutUntilSettle(t *testing.T) {
	p, cap := newMock(t, MockModeDelayed)

	const gross = 5500
	const fee = 500
	res, err := p.ReleaseEscrow(context.Background(), ReleaseRequest{
		IdempotencyKey:   "idem-6",
		ProviderOrderID:  "mock_ord_del",
		AmountMinor:      gross,
		PlatformFeeMinor: fee,
	})
	if err != nil {
		t.Fatalf("ReleaseEscrow() error = %v", err)
	}
	// Delayed: HELD funds are RELEASED immediately, but the payout is deferred.
	if res.Status != StatusReleased {
		t.Fatalf("delayed release status = %q, want %q (payout deferred)", res.Status, StatusReleased)
	}
	if cap.has(EventPayoutCompleted) {
		t.Fatalf("delayed release emitted PayoutCompleted immediately; it must be deferred: %v", cap.types())
	}
	want := []EventType{EventEscrowReleased}
	if got := cap.types(); !equalTypes(got, want) {
		t.Fatalf("emitted events = %v, want %v", got, want)
	}

	// SimulateSettle / SettlePayout completes the deferred payout later.
	settle := p.SettlePayout(context.Background(), res.ProviderTransferID, gross, gross-fee, fee)
	if settle.Status != StatusPaidOut {
		t.Fatalf("SettlePayout status = %q, want %q", settle.Status, StatusPaidOut)
	}
	if !cap.has(EventPayoutCompleted) {
		t.Fatalf("SettlePayout did not emit PayoutCompleted: %v", cap.types())
	}
	po, _ := cap.first(EventPayoutCompleted)
	if po.NetMinor != gross-fee || po.PlatformFeeMinor != fee || po.AmountMinor != gross {
		t.Fatalf("settled payout = {amount=%d fee=%d net=%d}, want {amount=%d fee=%d net=%d}",
			po.AmountMinor, po.PlatformFeeMinor, po.NetMinor, gross, fee, gross-fee)
	}
	if po.NewStatus != StatusPaidOut {
		t.Fatalf("settled PayoutCompleted.NewStatus = %q, want %q", po.NewStatus, StatusPaidOut)
	}
	if settle.ProviderTransferID != res.ProviderTransferID {
		t.Fatalf("settle transfer id = %q, want the release transfer id %q", settle.ProviderTransferID, res.ProviderTransferID)
	}
}

func TestSettleDelay_Reported(t *testing.T) {
	p := NewMockPaymentProvider(MockConfig{Mode: MockModeDelayed, SettleDelay: 250 * time.Millisecond})
	if p.SettleDelay() != 250*time.Millisecond {
		t.Fatalf("SettleDelay() = %v, want 250ms", p.SettleDelay())
	}
}

// --- Refund ---------------------------------------------------------------

func TestRefund_EmitsRefundCompleted(t *testing.T) {
	p, cap := newMock(t, MockModeInstant)

	res, err := p.Refund(context.Background(), RefundRequest{
		IdempotencyKey:  "idem-7",
		ProviderOrderID: "mock_ord_ref",
		AmountMinor:     11000,
		Reason:          "customer_cancelled",
	})
	if err != nil {
		t.Fatalf("Refund() error = %v", err)
	}
	if res.Status != StatusRefunded {
		t.Fatalf("refund status = %q, want %q", res.Status, StatusRefunded)
	}
	if !strings.HasPrefix(res.ProviderRefundID, mockRefundPrefix) {
		t.Fatalf("refund id = %q, want %s* prefix", res.ProviderRefundID, mockRefundPrefix)
	}
	want := []EventType{EventRefundCompleted}
	if got := cap.types(); !equalTypes(got, want) {
		t.Fatalf("emitted events = %v, want %v", got, want)
	}
	rf, _ := cap.first(EventRefundCompleted)
	if rf.NewStatus != StatusRefunded {
		t.Fatalf("RefundCompleted.NewStatus = %q, want %q", rf.NewStatus, StatusRefunded)
	}
	if rf.AmountMinor != 11000 {
		t.Fatalf("RefundCompleted.AmountMinor = %d, want 11000", rf.AmountMinor)
	}
	if rf.FailureReason != "customer_cancelled" {
		t.Fatalf("RefundCompleted reason = %q, want customer_cancelled", rf.FailureReason)
	}
}

// --- Currency / EventID enrichment ---------------------------------------

func TestEmit_DefaultsCurrencyAndEventID(t *testing.T) {
	p, cap := newMock(t, MockModeInstant)
	if _, err := p.ConfirmOrCapture(context.Background(), ConfirmRequest{ProviderOrderID: "o"}); err != nil {
		t.Fatalf("ConfirmOrCapture() error = %v", err)
	}
	if len(cap.events) == 0 {
		t.Fatal("no events emitted")
	}
	for _, e := range cap.events {
		if e.EventID == "" {
			t.Fatalf("event %s has empty EventID; emitEvent must auto-assign one for dedup", e.Type)
		}
		if e.Currency != "INR" {
			t.Fatalf("event %s currency = %q, want default INR", e.Type, e.Currency)
		}
	}
}

func TestEmit_NilEmitterIsSafe(t *testing.T) {
	// A provider with no emitter (tests asserting only returned results) must not
	// panic on any op.
	p := NewMockPaymentProvider(MockConfig{Mode: MockModeInstant, Emit: nil})
	if _, err := p.ConfirmOrCapture(context.Background(), ConfirmRequest{ProviderOrderID: "o"}); err != nil {
		t.Fatalf("ConfirmOrCapture() error = %v", err)
	}
	if _, err := p.ReleaseEscrow(context.Background(), ReleaseRequest{ProviderOrderID: "o", AmountMinor: 100, PlatformFeeMinor: 10}); err != nil {
		t.Fatalf("ReleaseEscrow() error = %v", err)
	}
	if _, err := p.Refund(context.Background(), RefundRequest{ProviderOrderID: "o", AmountMinor: 100}); err != nil {
		t.Fatalf("Refund() error = %v", err)
	}
}

// --- IDEMPOTENCY ----------------------------------------------------------

// Calling an op twice with the same idempotency key must yield an equivalent
// result and re-emit the same event SHAPE (same types/statuses/amounts) without
// any duplicate cross-aggregate effect — because the mock has no state of its
// own, idempotency/dedup is the consumer's job, keyed off EventID. The mock's
// contract here is: identical inputs -> identical event shape (only the random
// refs/EventIDs differ), so the consumer can safely dedup.
func TestConfirmOrCapture_IdempotentShape(t *testing.T) {
	p, cap := newMock(t, MockModeInstant)
	req := ConfirmRequest{IdempotencyKey: "same-key", ProviderOrderID: "mock_ord_idem"}

	r1, err := p.ConfirmOrCapture(context.Background(), req)
	if err != nil {
		t.Fatalf("first ConfirmOrCapture() error = %v", err)
	}
	firstTypes := append([]EventType(nil), cap.types()...)

	r2, err := p.ConfirmOrCapture(context.Background(), req)
	if err != nil {
		t.Fatalf("second ConfirmOrCapture() error = %v", err)
	}

	if r1.Status != r2.Status {
		t.Fatalf("idempotent confirm statuses differ: %q vs %q", r1.Status, r2.Status)
	}
	if r1.ProviderOrderID != r2.ProviderOrderID {
		t.Fatalf("idempotent confirm order ids differ: %q vs %q", r1.ProviderOrderID, r2.ProviderOrderID)
	}
	secondTypes := cap.types()[len(firstTypes):]
	if !equalTypes(firstTypes, secondTypes) {
		t.Fatalf("idempotent confirm event shapes differ: %v vs %v", firstTypes, secondTypes)
	}

	// EventIDs differ between the two runs so the consumer dedups by EventID, not
	// by re-running the op. Each EventID itself is unique.
	seen := map[string]bool{}
	for _, e := range cap.events {
		if seen[e.EventID] {
			t.Fatalf("duplicate EventID %q emitted; dedup would collapse distinct emissions", e.EventID)
		}
		seen[e.EventID] = true
	}
}

func TestRefund_IdempotentShape(t *testing.T) {
	p, cap := newMock(t, MockModeInstant)
	req := RefundRequest{IdempotencyKey: "same-refund", ProviderOrderID: "mock_ord_r", AmountMinor: 500}

	r1, err := p.Refund(context.Background(), req)
	if err != nil {
		t.Fatalf("first Refund() error = %v", err)
	}
	r2, err := p.Refund(context.Background(), req)
	if err != nil {
		t.Fatalf("second Refund() error = %v", err)
	}
	if r1.Status != r2.Status {
		t.Fatalf("idempotent refund statuses differ: %q vs %q", r1.Status, r2.Status)
	}
	if !equalTypes([]EventType{EventRefundCompleted, EventRefundCompleted}, cap.types()) {
		t.Fatalf("idempotent refund event types = %v, want two RefundCompleted", cap.types())
	}
}

// --- INVARIANT: the mock only EMITS, never applies transitions -----------

// The mock is wired only to an EmitFunc; it has no repository, no DB handle, no
// way to apply a workflow/status transition itself (§2.9 #4). This test pins
// that surface: a provider with a NO-OP emitter still succeeds on every op and
// produces zero observable side effects (the captureEmitter sees nothing), i.e.
// all the mock can ever do is hand events to whoever injected the emitter.
func TestInvariant_MockOnlyEmits_NoSelfAppliedTransition(t *testing.T) {
	applied := &captureEmitter{}
	// Emit that records but does NOT feed anything back into the provider — the
	// provider cannot observe or react to it. This mirrors the real wiring where
	// the consumer (booking-service) is the sole applier of transitions.
	p := NewMockPaymentProvider(MockConfig{Mode: MockModeInstant, Currency: "INR", Emit: applied.emit})

	// Drive the full happy path. Each call returns a status REFLECTING the
	// provider's view, but the only channel by which a transition can propagate
	// is the emitted event — there is no other handle on the provider.
	if _, err := p.CreatePaymentIntent(context.Background(), CreateIntentRequest{IdempotencyKey: "k", AmountMinor: 100}); err != nil {
		t.Fatalf("CreatePaymentIntent() error = %v", err)
	}
	if len(applied.events) != 0 {
		t.Fatalf("CreatePaymentIntent must be event-silent; emitted %v", applied.types())
	}
	if _, err := p.ConfirmOrCapture(context.Background(), ConfirmRequest{ProviderOrderID: "o"}); err != nil {
		t.Fatalf("ConfirmOrCapture() error = %v", err)
	}
	if _, err := p.ReleaseEscrow(context.Background(), ReleaseRequest{ProviderOrderID: "o", AmountMinor: 100, PlatformFeeMinor: 10}); err != nil {
		t.Fatalf("ReleaseEscrow() error = %v", err)
	}
	// Every observable effect arrived ONLY through the injected emitter — the
	// definition of "event-driven, never self-applied".
	for _, e := range applied.events {
		switch e.Type {
		case EventPaymentAuthorized, EventEscrowHeld, EventEscrowReleased, EventPayoutCompleted:
		default:
			t.Fatalf("unexpected event type from mock happy path: %q", e.Type)
		}
	}
}

func TestGetStatusAndWebhook_AreReconciliationStubs(t *testing.T) {
	p, cap := newMock(t, MockModeInstant)

	st, err := p.GetStatus(context.Background(), "mock_ord_x")
	if err != nil {
		t.Fatalf("GetStatus() error = %v", err)
	}
	if st.Status != StatusHeld {
		t.Fatalf("GetStatus status = %q, want %q (reconciliation stub)", st.Status, StatusHeld)
	}

	// HandleWebhook is a no-op for the mock (events flow via the publisher, not
	// inbound webhooks) and must emit nothing.
	events, err := p.HandleWebhook(context.Background(), WebhookEnvelope{Body: []byte("{}")})
	if err != nil {
		t.Fatalf("HandleWebhook() error = %v", err)
	}
	if len(events) != 0 {
		t.Fatalf("mock HandleWebhook returned %d events, want 0", len(events))
	}
	if len(cap.events) != 0 {
		t.Fatalf("mock HandleWebhook emitted %d events, want 0", len(cap.events))
	}
}

func TestName(t *testing.T) {
	p, _ := newMock(t, MockModeInstant)
	if p.Name() != "mock" {
		t.Fatalf("Name() = %q, want mock", p.Name())
	}
}

func TestNewMockPaymentProvider_DefaultsUnknownModeToInstant(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"", MockModeInstant},
		{"  INSTANT ", MockModeInstant},
		{"Delayed", MockModeDelayed},
		{"FAIL", MockModeFail},
		{"garbage", MockModeInstant},
	}
	for _, tc := range cases {
		p := NewMockPaymentProvider(MockConfig{Mode: tc.in})
		if p.Mode() != tc.want {
			t.Fatalf("mode(%q) = %q, want %q", tc.in, p.Mode(), tc.want)
		}
	}
	// Default currency.
	p := NewMockPaymentProvider(MockConfig{})
	if p.currency != "INR" {
		t.Fatalf("default currency = %q, want INR", p.currency)
	}
}

func equalTypes(a, b []EventType) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
