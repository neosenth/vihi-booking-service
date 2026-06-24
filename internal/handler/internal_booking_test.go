package handler

import (
	"testing"

	bookingv1 "git.xsenth.com/neosenth/vihi-gen-go/booking/v1"
)

func TestBookingStyleRoundTrip(t *testing.T) {
	cases := []struct {
		proto bookingv1.BookingStyle
		db    string
	}{
		{bookingv1.BookingStyle_BOOKING_STYLE_INSTANT_SLOT, "INSTANT_SLOT"},
		{bookingv1.BookingStyle_BOOKING_STYLE_UNSPECIFIED, ""},
	}
	for _, tc := range cases {
		if got := bookingStyleToDB(tc.proto); got != tc.db {
			t.Fatalf("bookingStyleToDB(%v) = %q, want %q", tc.proto, got, tc.db)
		}
		// proto -> db -> proto must be stable for the known styles.
		if got := bookingStyleFromDB(tc.db); got != tc.proto {
			t.Fatalf("bookingStyleFromDB(%q) = %v, want %v", tc.db, got, tc.proto)
		}
	}
}

func TestCategoryFromProto_ParentAndTrim(t *testing.T) {
	// Top-level: empty/whitespace parent -> invalid NullString (stored NULL).
	top := categoryFromProto(&bookingv1.ServiceCategory{
		Id:           "  cat-1  ",
		ParentId:     "   ",
		Name:         "Hair",
		Slug:         "hair",
		BookingStyle: bookingv1.BookingStyle_BOOKING_STYLE_INSTANT_SLOT,
		SortOrder:    3,
		Active:       true,
	})
	if top.ID != "cat-1" {
		t.Fatalf("ID not trimmed: %q", top.ID)
	}
	if top.ParentID.Valid {
		t.Fatalf("blank parent_id should map to NULL, got %q", top.ParentID.String)
	}
	if top.BookingStyle != "INSTANT_SLOT" || top.SortOrder != 3 || !top.Active {
		t.Fatalf("unexpected mapping: %+v", top)
	}

	// Subcategory: non-empty parent -> valid NullString.
	sub := categoryFromProto(&bookingv1.ServiceCategory{
		Name:     "Haircut",
		Slug:     "haircut",
		ParentId: "cat-1",
	})
	if !sub.ParentID.Valid || sub.ParentID.String != "cat-1" {
		t.Fatalf("parent_id not carried: %+v", sub.ParentID)
	}
	if sub.ID != "" {
		t.Fatalf("empty id should stay empty (create path), got %q", sub.ID)
	}
}

// Compile-time guard: the staff catalog RPCs are part of the interface the
// generated handler constructor expects.
var _ = NewInternalBookingHandler
