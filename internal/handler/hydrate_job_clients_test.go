package handler

import (
	"testing"
	"time"

	"git.xsenth.com/neosenth/vihi-booking-service/internal/client"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/repository"
	bookingv1 "git.xsenth.com/neosenth/vihi-gen-go/booking/v1"
	"github.com/google/uuid"
)

func TestHydrateJobClientsWith_PhoneGatingMatrix(t *testing.T) {
	pro := uuid.New()
	otherPro := uuid.New()
	clientA := uuid.New()
	clientB := uuid.New()

	mk := func(provider, cl uuid.UUID, status bookingv1.BookingStatus) *bookingv1.Booking {
		return &bookingv1.Booking{ProviderId: provider.String(), ClientId: cl.String(), Status: status}
	}
	bookings := []*bookingv1.Booking{
		mk(pro, clientA, bookingv1.BookingStatus_BOOKING_STATUS_CONFIRMED),    // phone visible
		mk(pro, clientA, bookingv1.BookingStatus_BOOKING_STATUS_PRO_ENROUTE),  // phone visible
		mk(pro, clientB, bookingv1.BookingStatus_BOOKING_STATUS_IN_PROGRESS),  // phone visible
		mk(pro, clientB, bookingv1.BookingStatus_BOOKING_STATUS_COMPLETED),    // summary only
		mk(pro, clientB, bookingv1.BookingStatus_BOOKING_STATUS_RELEASED),     // summary only
		mk(pro, clientA, bookingv1.BookingStatus_BOOKING_STATUS_REFUNDED),     // summary only
		mk(otherPro, clientA, bookingv1.BookingStatus_BOOKING_STATUS_CONFIRMED), // viewer ≠ provider → untouched
	}

	var fetchedIDs []uuid.UUID
	fetch := func(ids []uuid.UUID) map[uuid.UUID]*client.UserSummary {
		fetchedIDs = ids
		return map[uuid.UUID]*client.UserSummary{
			clientA: {ID: clientA, Username: "asha", DisplayName: "Asha K.", AvatarURL: "https://cdn/a.jpg", Phone: "+911111111111"},
			clientB: {ID: clientB, Username: "bela", DisplayName: "Bela M.", AvatarURL: "https://cdn/b.jpg", Phone: "+912222222222"},
		}
	}
	hydrateJobClientsWith(pro, bookings, fetch)

	// Fetch is batched with the viewer's distinct clients only.
	if len(fetchedIDs) != 2 {
		t.Fatalf("fetched ids = %v, want the 2 distinct clients", fetchedIDs)
	}

	for i, wantPhone := range []string{"+911111111111", "+911111111111", "+912222222222", "", "", ""} {
		b := bookings[i]
		if b.GetClient().GetDisplayName() == "" {
			t.Errorf("booking %d: client summary not hydrated", i)
		}
		if got := b.GetClientPhone(); got != wantPhone {
			t.Errorf("booking %d (status %v): phone = %q, want %q", i, b.GetStatus(), got, wantPhone)
		}
	}
	// A booking whose provider is NOT the viewer must stay untouched entirely.
	if last := bookings[6]; last.GetClient() != nil || last.GetClientPhone() != "" {
		t.Errorf("foreign booking was hydrated: client=%v phone=%q", last.GetClient(), last.GetClientPhone())
	}
}

func TestHydrateJobClientsWith_NoViewerJobsSkipsFetch(t *testing.T) {
	viewer := uuid.New()
	bookings := []*bookingv1.Booking{
		{ProviderId: uuid.New().String(), ClientId: uuid.New().String()},
	}
	called := false
	hydrateJobClientsWith(viewer, bookings, func([]uuid.UUID) map[uuid.UUID]*client.UserSummary {
		called = true
		return nil
	})
	if called {
		t.Fatal("fetch called although the viewer owns none of the bookings")
	}
}

func TestBuildEarningsAggregates(t *testing.T) {
	loc := time.FixedZone("IST", 5*3600+1800)
	// Fixed "now": 2026-07-02 in IST → week window 2026-06-26..07-02,
	// month window 2026-07-01..02.
	now := time.Date(2026, 7, 2, 15, 0, 0, 0, loc)
	daily := []repository.EarningsDayRow{
		{Day: "2026-06-26", TotalMinor: 100_00, Jobs: 1}, // oldest week day, June
		{Day: "2026-06-30", TotalMinor: 250_00, Jobs: 2}, // week, June
		{Day: "2026-07-01", TotalMinor: 400_00, Jobs: 1}, // week + month
		{Day: "2026-07-02", TotalMinor: 150_00, Jobs: 1}, // today
	}
	resp := buildEarningsAggregates(daily, now)

	if resp.GetTodayMinor() != 150_00 || resp.GetJobsToday() != 1 {
		t.Errorf("today = %d/%d, want 15000/1", resp.GetTodayMinor(), resp.GetJobsToday())
	}
	if resp.GetWeekMinor() != 900_00 || resp.GetJobsWeek() != 5 {
		t.Errorf("week = %d/%d, want 90000/5", resp.GetWeekMinor(), resp.GetJobsWeek())
	}
	if resp.GetMonthMinor() != 550_00 || resp.GetJobsMonth() != 2 {
		t.Errorf("month = %d/%d, want 55000/2", resp.GetMonthMinor(), resp.GetJobsMonth())
	}
	if resp.GetAvgPerJobMinor() != 275_00 {
		t.Errorf("avg/job = %d, want 27500", resp.GetAvgPerJobMinor())
	}
	if len(resp.GetWeekSeries()) != 7 {
		t.Fatalf("week series has %d entries, want 7", len(resp.GetWeekSeries()))
	}
	if first := resp.GetWeekSeries()[0]; first.GetDate() != "2026-06-26" || first.GetTotalMinor() != 100_00 {
		t.Errorf("series[0] = %s/%d, want 2026-06-26/10000", first.GetDate(), first.GetTotalMinor())
	}
	if last := resp.GetWeekSeries()[6]; last.GetDate() != "2026-07-02" || last.GetTotalMinor() != 150_00 {
		t.Errorf("series[6] = %s/%d, want 2026-07-02/15000", last.GetDate(), last.GetTotalMinor())
	}
	// Gap days render as explicit zero bars.
	if zero := resp.GetWeekSeries()[1]; zero.GetDate() != "2026-06-27" || zero.GetTotalMinor() != 0 || zero.GetJobs() != 0 {
		t.Errorf("series[1] = %+v, want zero bar for 2026-06-27", zero)
	}
}

func TestEarningsSince_CoversBothWindows(t *testing.T) {
	loc := time.UTC
	// Mid-month: the rolling week starts before nothing special; month start is
	// earlier → since = month start.
	mid := time.Date(2026, 7, 20, 10, 0, 0, 0, loc)
	if got := earningsSince(mid); !got.Equal(time.Date(2026, 7, 1, 0, 0, 0, 0, loc)) {
		t.Errorf("mid-month since = %v, want July 1", got)
	}
	// Month start: the rolling week reaches into June → since = week start.
	early := time.Date(2026, 7, 2, 10, 0, 0, 0, loc)
	if got := earningsSince(early); !got.Equal(time.Date(2026, 6, 26, 0, 0, 0, 0, loc)) {
		t.Errorf("early-month since = %v, want June 26", got)
	}
}
