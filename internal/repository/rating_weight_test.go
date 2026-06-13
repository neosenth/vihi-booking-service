package repository

import (
	"math"
	"testing"
)

func TestRatingWeight_FloorAndRamp(t *testing.T) {
	const base = 0.3
	const fullAt = 5

	cases := []struct {
		completed int
		want      float64
	}{
		{completed: 0, want: 0.30},  // brand-new account still counts a little
		{completed: 1, want: 0.44},
		{completed: 2, want: 0.58},
		{completed: 3, want: 0.72},
		{completed: 4, want: 0.86},
		{completed: 5, want: 1.00},  // full weight reached
		{completed: 20, want: 1.00}, // capped at 1
	}
	for _, tc := range cases {
		got := RatingWeight(base, fullAt, tc.completed)
		if math.Abs(got-tc.want) > 1e-9 {
			t.Fatalf("RatingWeight(%.1f, %d, %d) = %.4f, want %.4f",
				base, fullAt, tc.completed, got, tc.want)
		}
	}
}

func TestRatingWeight_ClampsInputs(t *testing.T) {
	if w := RatingWeight(-1, 5, 0); w != 0 {
		t.Fatalf("negative base should clamp to a 0 floor, got %.4f", w)
	}
	if w := RatingWeight(2, 5, 0); w != 1 {
		t.Fatalf("base > 1 should clamp to 1, got %.4f", w)
	}
	if w := RatingWeight(0.3, 0, 3); w != 1 {
		t.Fatalf("fullAt < 1 should clamp so any history reaches full weight, got %.4f", w)
	}
	if w := RatingWeight(0.3, 5, -4); w != 0.3 {
		t.Fatalf("negative completed should be treated as 0 (floor), got %.4f", w)
	}
}
