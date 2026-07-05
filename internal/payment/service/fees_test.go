package service

import "testing"

func TestComputePlatformFeeMinor(t *testing.T) {
	cases := []struct {
		name    string
		service int64
		bps     int
		want    int64
	}{
		{"10pct of 10000", 10000, 1000, 1000},
		{"5pct of 10000", 10000, 500, 500},
		{"10pct of 999 floors down", 999, 1000, 99},     // 999*1000/10000 = 99.9 -> 99
		{"floor never exceeds rate", 12345, 1000, 1234}, // 1234.5 -> 1234
		{"zero service", 0, 1000, 0},
		{"negative service", -100, 1000, 0},
		{"zero bps", 10000, 0, 0},
		{"negative bps", 10000, -100, 0},
		{"max 10pct cap (bps=1000)", 50000, 1000, 5000},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ComputePlatformFeeMinor(tc.service, tc.bps)
			if got != tc.want {
				t.Fatalf("ComputePlatformFeeMinor(%d, %d) = %d, want %d", tc.service, tc.bps, got, tc.want)
			}
		})
	}
}

// The fee is integer-floor and so can never exceed feeBPS/10000 of the service
// price (PIVOT_IMPLEMENTATION_PLAN.md §2.7).
func TestComputePlatformFeeMinor_NeverExceedsRate(t *testing.T) {
	for svc := int64(1); svc <= 100000; svc += 137 {
		fee := ComputePlatformFeeMinor(svc, 1000) // 10%
		if fee*10 > svc {
			t.Fatalf("fee %d on service %d exceeds 10%% (fee*10=%d > svc=%d)", fee, svc, fee*10, svc)
		}
	}
}

func TestTotalAdvanceMinor(t *testing.T) {
	cases := []struct {
		service int64
		bps     int
		want    int64
	}{
		{10000, 1000, 11000}, // service + 10% fee
		{10000, 500, 10500},  // service + 5% fee
		{10000, 0, 10000},    // no fee
		{0, 1000, 0},
	}
	for _, tc := range cases {
		got := TotalAdvanceMinor(tc.service, tc.bps)
		if got != tc.want {
			t.Fatalf("TotalAdvanceMinor(%d, %d) = %d, want %d", tc.service, tc.bps, got, tc.want)
		}
		// total = service + fee invariant
		if got != tc.service+ComputePlatformFeeMinor(tc.service, tc.bps) {
			t.Fatalf("TotalAdvanceMinor != service + fee for (%d, %d)", tc.service, tc.bps)
		}
	}
}

// Net to the pro == the service price (the customer pays the fee on TOP; the
// provider always receives their full quote — §2.7).
func TestNetToProEqualsServicePrice(t *testing.T) {
	const service int64 = 8000
	const bps = 1000
	total := TotalAdvanceMinor(service, bps)
	fee := ComputePlatformFeeMinor(service, bps)
	net := total - fee
	if net != service {
		t.Fatalf("net to pro = %d, want service price %d", net, service)
	}
}
