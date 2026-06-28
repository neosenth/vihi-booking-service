package handler

import (
	"testing"

	"git.xsenth.com/neosenth/vihi-booking-service/internal/models"
	bookingv1 "git.xsenth.com/neosenth/vihi-gen-go/booking/v1"
)

func TestCartLineStatus(t *testing.T) {
	const now = int64(1_000_000)
	const dur = int32(60) // 60 min => 3_600_000 ms
	// A future slot at now+1h, [4_600_000, 8_200_000).
	const future = now + 3_600_000

	busyOverlap := []models.BusyInterval{{StartMs: future + 60_000, EndMs: future + 120_000}}   // inside the slot
	busyAdjacent := []models.BusyInterval{{StartMs: future - 60_000, EndMs: future}}            // ends exactly at start (half-open: no overlap)
	busyElsewhere := []models.BusyInterval{{StartMs: future + 7_200_000, EndMs: future + 9_000_000}} // well after

	cases := []struct {
		name     string
		start    int64
		validate bool
		busy     []models.BusyInterval
		want     bookingv1.CartLineStatus
	}{
		{"past slot is PAST", now - 1, false, nil, bookingv1.CartLineStatus_CART_LINE_STATUS_PAST},
		{"start exactly now is PAST", now, false, nil, bookingv1.CartLineStatus_CART_LINE_STATUS_PAST},
		{"future, no validate, OK", future, false, busyOverlap, bookingv1.CartLineStatus_CART_LINE_STATUS_OK},
		{"future, validate, no busy, OK", future, true, nil, bookingv1.CartLineStatus_CART_LINE_STATUS_OK},
		{"future, validate, overlap, TAKEN", future, true, busyOverlap, bookingv1.CartLineStatus_CART_LINE_STATUS_TAKEN},
		{"future, validate, adjacent (half-open), OK", future, true, busyAdjacent, bookingv1.CartLineStatus_CART_LINE_STATUS_OK},
		{"future, validate, elsewhere, OK", future, true, busyElsewhere, bookingv1.CartLineStatus_CART_LINE_STATUS_OK},
		{"PAST wins over a busy overlap", now - 1, true, busyOverlap, bookingv1.CartLineStatus_CART_LINE_STATUS_PAST},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := cartLineStatus(tc.start, dur, now, tc.validate, tc.busy)
			if got != tc.want {
				t.Fatalf("cartLineStatus(start=%d validate=%v) = %v, want %v", tc.start, tc.validate, got, tc.want)
			}
		})
	}
}

func TestSlotSpan(t *testing.T) {
	lines := []*models.CartItem{
		{ScheduledStart: 5_000, DurationMinutes: 30}, // ends 5_000 + 1_800_000
		{ScheduledStart: 1_000, DurationMinutes: 60}, // ends 1_000 + 3_600_000 (latest end)
		{ScheduledStart: 9_000, DurationMinutes: 15}, // latest start, ends 9_000 + 900_000
	}
	minStart, maxEnd := slotSpan(lines)
	if minStart != 1_000 {
		t.Fatalf("minStart = %d, want 1000", minStart)
	}
	if wantEnd := int64(1_000 + 3_600_000); maxEnd != wantEnd {
		t.Fatalf("maxEnd = %d, want %d", maxEnd, wantEnd)
	}
}

func TestGroupByProvider(t *testing.T) {
	items := []*models.CartItem{
		{ProviderID: "a"}, {ProviderID: "b"}, {ProviderID: "a"},
	}
	got := groupByProvider(items)
	if len(got["a"]) != 2 || len(got["b"]) != 1 {
		t.Fatalf("groupByProvider = %v, want a:2 b:1", got)
	}
}
