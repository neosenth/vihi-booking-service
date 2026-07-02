package models

import (
	"database/sql"
	"time"

	"github.com/google/uuid"
)

// Booking status values (persisted as TEXT; mapped to booking.v1.BookingStatus).
const (
	BookingStatusPendingPayment    = "pending_payment"
	BookingStatusConfirmed         = "confirmed"
	BookingStatusProEnroute        = "pro_enroute"
	BookingStatusInProgress        = "in_progress"
	BookingStatusCompleted         = "completed"
	BookingStatusReleased          = "released"
	BookingStatusCancelledByClient = "cancelled_by_client"
	BookingStatusCancelledByPro    = "cancelled_by_pro"
	BookingStatusNoShow            = "no_show"
	BookingStatusDisputed          = "disputed"
	BookingStatusRefunded          = "refunded"
)

// ActiveBookingStatuses are the statuses that occupy a provider's calendar
// (i.e. block a slot from being offered again). A booking awaiting payment
// still holds its slot; terminal/cancelled/refunded statuses free it.
var ActiveBookingStatuses = []string{
	BookingStatusPendingPayment,
	BookingStatusConfirmed,
	BookingStatusProEnroute,
	BookingStatusInProgress,
}

// BusyInterval is a half-open [StartMs, EndMs) window (epoch millis) that a
// provider is occupied — used to subtract booked time from availability.
type BusyInterval struct {
	StartMs int64 `db:"start_ms"`
	EndMs   int64 `db:"end_ms"`
}

// Booking payment-state values (mirror of payment-service; mapped to
// booking.v1.BookingPaymentState).
const (
	BookingPaymentStatePending  = "pending"
	BookingPaymentStateHeld     = "held"
	BookingPaymentStateReleased = "released"
	BookingPaymentStateRefunded = "refunded"
	BookingPaymentStateFailed   = "failed"
)

// Booking is the Lumé instant-booking aggregate (Phase 2). Escrow money-truth
// lives in payment-service; the payment_* / escrow_status / payout_id columns
// mirror it. Version drives optimistic-concurrency updates.
type Booking struct {
	ID            uuid.UUID `db:"id"`
	ClientID      uuid.UUID `db:"client_id"`
	ProviderID    uuid.UUID `db:"provider_id"`
	CategoryID    string    `db:"category_id"`
	SubcategoryID string    `db:"subcategory_id"`
	PackageID     string    `db:"package_id"`
	ServiceTitle  string    `db:"service_title"`
	Status        string    `db:"status"`
	BookingStyle  string    `db:"booking_style"`

	ScheduledStart  int64 `db:"scheduled_start"` // epoch millis
	DurationMinutes int32 `db:"duration_minutes"`

	AddressID    string  `db:"address_id"`
	AddressLabel string  `db:"address_label"`
	AddressLine  string  `db:"address_line"`
	AddressLat   float64 `db:"address_lat"`
	AddressLng   float64 `db:"address_lng"`

	Currency          string `db:"currency"`
	ServicePriceMinor int64  `db:"service_price_minor"`
	Addons            JSONB  `db:"addons"`
	AddonsTotalMinor  int64  `db:"addons_total_minor"`
	VisitFeeMinor     int64  `db:"visit_fee_minor"`
	DiscountMinor     int64  `db:"discount_minor"`
	CouponCode        string `db:"coupon_code"`
	TotalMinor        int64  `db:"total_minor"`

	PaymentState    string `db:"payment_state"`
	PaymentIntentID string `db:"payment_intent_id"`
	PayoutID        string `db:"payout_id"`
	EscrowStatus    string `db:"escrow_status"`

	CompletionCode             string       `db:"completion_code"`
	CompletionCodeAttempts     int32        `db:"completion_code_attempts"`
	CompletionCodeCooldownUntil sql.NullTime `db:"completion_code_cooldown_until"`

	// HoldExpiresAt bounds a pending_payment slot reservation: while set and in
	// the future the slot is held for this client; once the payment confirms it
	// is cleared (NULL). Expired holds are ignored for availability and swept.
	HoldExpiresAt sql.NullTime `db:"hold_expires_at"`

	// CompletedAt is the moment the completion code was accepted (or a dispute
	// released escrow to the pro). Drives the provider earnings aggregates.
	CompletedAt sql.NullTime `db:"completed_at"`

	Version   int32     `db:"version"`
	CreatedAt time.Time `db:"created_at"`
	UpdatedAt time.Time `db:"updated_at"`
}
