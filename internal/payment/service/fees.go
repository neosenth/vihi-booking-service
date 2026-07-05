package service

// ComputePlatformFeeMinor returns the buyer-side platform fee in minor units for
// a service price, using basis points (1000 = 10%). The fee is charged to the
// CUSTOMER on top of the provider's price; the provider always receives their
// full quote (PIVOT_IMPLEMENTATION_PLAN.md §2.7). Integer floor division — the
// fee never exceeds feeBPS/10000 of the service price.
func ComputePlatformFeeMinor(serviceMinor int64, feeBPS int) int64 {
	if serviceMinor <= 0 || feeBPS <= 0 {
		return 0
	}
	return serviceMinor * int64(feeBPS) / 10000
}

// TotalAdvanceMinor returns the total the customer pays = service price + fee
// (full-in-escrow).
func TotalAdvanceMinor(serviceMinor int64, feeBPS int) int64 {
	return serviceMinor + ComputePlatformFeeMinor(serviceMinor, feeBPS)
}
