package handler

import (
	"testing"

	"git.xsenth.com/neosenth/vihi-booking-service/internal/models"
)

func TestOverlapsBusy(t *testing.T) {
	// A 2:00–3:00 PM booking (epoch-ish millis; values are illustrative).
	const min = int64(60000)
	busy := []models.BusyInterval{
		{StartMs: 120 * min, EndMs: 180 * min}, // [120,180)
	}
	cases := []struct {
		name            string
		start, end      int64
		wantOverlapping bool
	}{
		{"slot fully inside booking", 130 * min, 160 * min, true},
		{"slot starts in booking", 170 * min, 200 * min, true},
		{"slot ends in booking", 100 * min, 130 * min, true},
		{"slot covers booking", 100 * min, 200 * min, true},
		{"slot exactly before (touching)", 90 * min, 120 * min, false},
		{"slot exactly after (touching)", 180 * min, 210 * min, false},
		{"slot well before", 0, 60 * min, false},
		{"slot well after", 300 * min, 360 * min, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := overlapsBusy(c.start, c.end, busy); got != c.wantOverlapping {
				t.Fatalf("overlapsBusy(%d,%d) = %v, want %v", c.start, c.end, got, c.wantOverlapping)
			}
		})
	}

	if overlapsBusy(0, 60*min, nil) {
		t.Fatal("no busy intervals should never overlap")
	}
}
