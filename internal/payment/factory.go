package payment

import (
	"fmt"
	"strings"
	"time"
)

// ProviderParams are the inputs to NewProvider, decoupled from internal/config
// to keep this package import-free of the rest of the service.
type ProviderParams struct {
	Provider    string // mock | razorpay | cashfree
	MockMode    string
	Currency    string
	SettleDelay time.Duration
	Emit        EmitFunc
}

// NewProvider selects and constructs the PaymentProvider for the configured
// provider key. Razorpay/Cashfree are Stage D — they return an explicit
// unimplemented error here (NOT a silent fake), so the failure is loud at
// startup if mis-selected (PIVOT_IMPLEMENTATION_PLAN.md §2.6 / Stage D).
func NewProvider(p ProviderParams) (PaymentProvider, error) {
	switch strings.ToLower(strings.TrimSpace(p.Provider)) {
	case "mock", "":
		return NewMockPaymentProvider(MockConfig{
			Mode:        p.MockMode,
			Currency:    p.Currency,
			SettleDelay: p.SettleDelay,
			Emit:        p.Emit,
		}), nil
	case "razorpay":
		return nil, fmt.Errorf("payment provider %q not implemented yet (Stage D); set PAYMENT_PROVIDER=mock", p.Provider)
	case "cashfree":
		return nil, fmt.Errorf("payment provider %q not implemented yet (Stage D); set PAYMENT_PROVIDER=mock", p.Provider)
	default:
		return nil, fmt.Errorf("unknown PAYMENT_PROVIDER %q (want mock|razorpay|cashfree)", p.Provider)
	}
}
