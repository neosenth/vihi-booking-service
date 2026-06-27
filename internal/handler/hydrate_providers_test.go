package handler

import (
	"testing"

	bookingv1 "git.xsenth.com/neosenth/vihi-gen-go/booking/v1"
	userv1 "git.xsenth.com/neosenth/vihi-gen-go/user/v1"
)

func TestHydrateProvidersWith(t *testing.T) {
	bookings := []*bookingv1.Booking{
		{Id: "b1", ProviderId: "p1"},
		{Id: "b2", ProviderId: "p1"}, // same pro -> must reuse cache
		{Id: "b3", ProviderId: "p2"},
		{Id: "b4", ProviderId: ""},   // no provider -> skipped, no fetch
		{Id: "b5", ProviderId: "p3"}, // fetch returns nil (missing pro)
		{Id: "b6", ProviderId: "p3"}, // nil cached -> not refetched
	}

	calls := map[string]int{}
	fetch := func(pid string) *userv1.PublicUser {
		calls[pid]++
		switch pid {
		case "p1":
			return &userv1.PublicUser{Id: "p1", FirstName: "Rina", LastName: "Sharma"}
		case "p2":
			return &userv1.PublicUser{Id: "p2", FirstName: "Ananya", LastName: "Rao"}
		default:
			return nil // p3 not found
		}
	}

	hydrateProvidersWith(bookings, fetch)

	// Deduped: one fetch per distinct non-empty id, nil result not retried.
	if calls["p1"] != 1 {
		t.Errorf("p1 fetched %d times, want 1 (dedup)", calls["p1"])
	}
	if calls["p2"] != 1 {
		t.Errorf("p2 fetched %d times, want 1", calls["p2"])
	}
	if calls["p3"] != 1 {
		t.Errorf("p3 fetched %d times, want 1 (nil result must be cached)", calls["p3"])
	}
	if _, ok := calls[""]; ok {
		t.Errorf("empty provider id should never be fetched")
	}

	// Assignment: hydrated where found, left nil where missing/empty.
	if got := bookings[0].GetProvider().GetFirstName(); got != "Rina" {
		t.Errorf("b1 provider name = %q, want Rina", got)
	}
	if got := bookings[1].GetProvider().GetFirstName(); got != "Rina" {
		t.Errorf("b2 provider name = %q, want Rina (cached)", got)
	}
	if got := bookings[2].GetProvider().GetFirstName(); got != "Ananya" {
		t.Errorf("b3 provider name = %q, want Ananya", got)
	}
	if bookings[3].GetProvider() != nil {
		t.Errorf("b4 (empty provider id) must stay unhydrated")
	}
	if bookings[4].GetProvider() != nil {
		t.Errorf("b5 (pro not found) must stay unhydrated")
	}
	if bookings[5].GetProvider() != nil {
		t.Errorf("b6 (pro not found, cached) must stay unhydrated")
	}
}
