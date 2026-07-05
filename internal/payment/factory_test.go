package payment

import (
	"strings"
	"testing"
)

func TestNewProvider_MockAndEmpty(t *testing.T) {
	for _, key := range []string{"mock", "", "  MOCK  "} {
		p, err := NewProvider(ProviderParams{Provider: key, MockMode: MockModeInstant})
		if err != nil {
			t.Fatalf("NewProvider(%q) error = %v", key, err)
		}
		if p == nil {
			t.Fatalf("NewProvider(%q) returned nil provider", key)
		}
		if p.Name() != "mock" {
			t.Fatalf("NewProvider(%q).Name() = %q, want mock", key, p.Name())
		}
	}
}

func TestNewProvider_RealPSPsAreLoudlyUnimplemented(t *testing.T) {
	// Stage D: razorpay/cashfree must return an explicit error, NOT a silent fake.
	for _, key := range []string{"razorpay", "cashfree", "CashFree"} {
		p, err := NewProvider(ProviderParams{Provider: key})
		if err == nil {
			t.Fatalf("NewProvider(%q) returned nil error; real PSPs must fail loudly", key)
		}
		if p != nil {
			t.Fatalf("NewProvider(%q) returned a non-nil provider for an unimplemented PSP", key)
		}
		if !strings.Contains(err.Error(), "not implemented") {
			t.Fatalf("NewProvider(%q) error = %v, want 'not implemented'", key, err)
		}
	}
}

func TestNewProvider_UnknownProviderErrors(t *testing.T) {
	p, err := NewProvider(ProviderParams{Provider: "stripe"})
	if err == nil {
		t.Fatal("NewProvider(stripe) returned nil error; unknown providers must error")
	}
	if p != nil {
		t.Fatal("NewProvider(stripe) returned a non-nil provider")
	}
	if !strings.Contains(err.Error(), "unknown") {
		t.Fatalf("error = %v, want 'unknown'", err)
	}
}
