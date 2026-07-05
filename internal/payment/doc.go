// Package payment defines the PaymentProvider port (ports-&-adapters) and its
// adapters for vihi-payment-service.
//
// MockPaymentProvider is the default (PAYMENT_PROVIDER=mock) and drives the full
// advance -> escrow -> payout / refund loop with simulated money. A real PSP
// (Razorpay Route / Cashfree Easy Split) plugs in here as a single new adapter
// implementing the same interface, with no change to callers, the wire
// contract, or the DB schema.
//
// HARD BOUNDARY: implementations never receive raw card/UPI/bank credentials.
// The customer authorizes funds on the PSP's hosted page (a server-hosted
// redirect URL); the service only ever holds opaque provider references.
//
// The interface lives in provider.go, the internal event model in event.go, and
// MockPaymentProvider in mock.go. See PIVOT_IMPLEMENTATION_PLAN.md §2.
package payment
