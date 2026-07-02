package service

import (
	"context"
	cryptorand "crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"math/big"
	"time"

	"git.xsenth.com/neosenth/vihi-booking-service/internal/client"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/models"
	"github.com/google/uuid"
)

// Booking lifecycle errors (mapped to Connect codes by the handler).
var (
	ErrBookingNotFound        = errors.New("booking not found")
	ErrBookingForbidden       = errors.New("not your booking")
	ErrBookingInvalidState    = errors.New("booking is not in a valid state for this action")
	ErrCompletionCodeInvalid  = errors.New("incorrect completion code")
	ErrCompletionCodeCooldown = errors.New("too many attempts; try again later")
	ErrRescheduleWindow       = errors.New("bookings can only be rescheduled at least 4h before the slot")
	ErrRatingExists           = errors.New("you have already rated this booking")
)

const (
	maxCompletionAttempts = 5
	completionCooldown    = 15 * time.Minute
	rescheduleWindow      = 4 * time.Hour
)

// BookingStore is the persistence surface BookingService needs (satisfied by
// repository.BookingRepository; mocked in tests).
type BookingStore interface {
	Create(ctx context.Context, b *models.Booking) (*models.Booking, error)
	CreateWithSlotGuard(ctx context.Context, b *models.Booking) (*models.Booking, error)
	GetByID(ctx context.Context, id uuid.UUID) (*models.Booking, error)
	Update(ctx context.Context, b *models.Booking) error
	ListByClient(ctx context.Context, clientID uuid.UUID, statuses []string, limit, offset int) ([]*models.Booking, int, error)
	ListByProvider(ctx context.Context, providerID uuid.UUID, statuses []string, limit, offset int) ([]*models.Booking, int, error)
	ListInFlight(ctx context.Context, providerID, clientID uuid.NullUUID) ([]*models.Booking, error)
}

// BookingEscrow is the payment-saga surface (satisfied by *client.PaymentClient;
// mocked in tests). Bookings drive the payment integration with idempotency-key
// discipline, calling it directly (not via a workflow-coupled transactional
// outbox) — see the booking-service notes.
type BookingEscrow interface {
	CreateAdvanceIntent(ctx context.Context, req client.CreateAdvanceIntentRequest) (*client.CreateAdvanceIntentResult, error)
	ConfirmEscrow(ctx context.Context, req client.ConfirmEscrowRequest) (*client.ConfirmEscrowResult, error)
	ReleaseEscrow(ctx context.Context, req client.ReleaseEscrowRequest) (*client.ReleaseEscrowResult, error)
	RefundPayment(ctx context.Context, req client.RefundPaymentRequest) (*client.RefundPaymentResult, error)
}

// RatingStore is the rating-persistence surface BookingService needs for
// SubmitRating (satisfied by *repository.RatingRepository; mocked in tests).
type RatingStore interface {
	ExistsByBookingAndRater(ctx context.Context, bookingID, raterID uuid.UUID) (bool, error)
	Create(ctx context.Context, r *models.Rating) (*models.Rating, error)
}

type BookingService struct {
	store    BookingStore
	escrow   BookingEscrow
	ratings  RatingStore
	feeBPS   int64
	currency string
	holdTTL  time.Duration
}

// defaultHoldTTL bounds how long a checkout reserves its slot before the hold
// is treated as abandoned. Overridable via SetHoldTTL (BOOKING_HOLD_TTL).
const defaultHoldTTL = 10 * time.Minute

func NewBookingService(store BookingStore, escrow BookingEscrow, feeBPS int64, currency string) *BookingService {
	if currency == "" {
		currency = "INR"
	}
	return &BookingService{store: store, escrow: escrow, feeBPS: feeBPS, currency: currency, holdTTL: defaultHoldTTL}
}

// SetRatingStore wires the rating store used by SubmitRating (kept off the
// constructor so existing call sites are unaffected).
func (s *BookingService) SetRatingStore(rs RatingStore) { s.ratings = rs }

// SetHoldTTL overrides how long a checkout hold survives before it is swept.
// A non-positive duration leaves the default in place.
func (s *BookingService) SetHoldTTL(d time.Duration) {
	if d > 0 {
		s.holdTTL = d
	}
}

// SubmitRating records the caller's rating of the other party on a COMPLETED or
// RELEASED booking. Errors map to Connect codes in the handler. One rating per
// rater per booking.
func (s *BookingService) SubmitRating(ctx context.Context, bookingID, raterID uuid.UUID, score int, reviewText string) (*models.Rating, error) {
	if s.ratings == nil {
		return nil, ErrBookingInvalidState
	}
	b, err := s.store.GetByID(ctx, bookingID)
	if err != nil {
		return nil, err
	}
	if b == nil {
		return nil, ErrBookingNotFound
	}
	if raterID != b.ClientID && raterID != b.ProviderID {
		return nil, ErrBookingForbidden
	}
	if b.Status != models.BookingStatusCompleted && b.Status != models.BookingStatusReleased {
		return nil, ErrBookingInvalidState
	}
	role, rated := models.RaterRoleClient, b.ProviderID
	if raterID == b.ProviderID {
		role, rated = models.RaterRolePro, b.ClientID
	}
	exists, err := s.ratings.ExistsByBookingAndRater(ctx, bookingID, raterID)
	if err != nil {
		return nil, err
	}
	if exists {
		return nil, ErrRatingExists
	}
	return s.ratings.Create(ctx, &models.Rating{
		BookingID:   uuid.NullUUID{UUID: bookingID, Valid: true},
		RaterID:     raterID,
		RatedUserID: rated,
		RaterRole:   role,
		Score:       score,
		ReviewText:  sql.NullString{String: reviewText, Valid: reviewText != ""},
	})
}

func (s *BookingService) platformFee(total int64) int64 {
	if s.feeBPS <= 0 {
		return 0
	}
	return total * s.feeBPS / 10000
}

// CreateBookingParams carries the values the handler resolved (the pro's package
// price/duration come from user-service via GetProviderStorefront).
type CreateBookingParams struct {
	ClientID          uuid.UUID
	ProviderID        uuid.UUID
	CategoryID        string
	SubcategoryID     string
	PackageID         string
	ServiceTitle      string
	ScheduledStart    int64
	DurationMinutes   int32
	ServicePriceMinor int64
	AddressID         string
	AddressLabel      string
	AddressLine       string
	AddressLat        float64
	AddressLng        float64
}

// Create inserts a PENDING_PAYMENT booking, then opens the escrow advance for
// the FULL amount and returns the hosted-checkout handle. Addons/coupons/visit
// fee are 0 until those catalogs exist (Phase 3).
func (s *BookingService) Create(ctx context.Context, p CreateBookingParams) (*models.Booking, string, error) {
	total := p.ServicePriceMinor
	code, err := generateBookingCompletionCode()
	if err != nil {
		return nil, "", fmt.Errorf("generate completion code: %w", err)
	}
	b := &models.Booking{
		ClientID:          p.ClientID,
		ProviderID:        p.ProviderID,
		CategoryID:        p.CategoryID,
		SubcategoryID:     p.SubcategoryID,
		PackageID:         p.PackageID,
		ServiceTitle:      p.ServiceTitle,
		Status:            models.BookingStatusPendingPayment,
		BookingStyle:      "INSTANT_SLOT",
		ScheduledStart:    p.ScheduledStart,
		DurationMinutes:   p.DurationMinutes,
		AddressID:         p.AddressID,
		AddressLabel:      p.AddressLabel,
		AddressLine:       p.AddressLine,
		AddressLat:        p.AddressLat,
		AddressLng:        p.AddressLng,
		Currency:          s.currency,
		ServicePriceMinor: p.ServicePriceMinor,
		Addons:            models.JSONB("[]"),
		TotalMinor:        total,
		PaymentState:      models.BookingPaymentStatePending,
		CompletionCode:    code,
		// Reserve the slot through checkout; an unpaid hold past this is swept.
		HoldExpiresAt: sql.NullTime{Time: time.Now().Add(s.holdTTL), Valid: true},
		Version:       1,
	}
	// Guarded insert: rejects the slot if it now overlaps an active booking or a
	// live hold for this provider (ErrSlotTaken → AlreadyExists at the handler).
	created, err := s.store.CreateWithSlotGuard(ctx, b)
	if err != nil {
		return nil, "", err
	}
	res, err := s.escrow.CreateAdvanceIntent(ctx, client.CreateAdvanceIntentRequest{
		IdempotencyKey:     "booking:" + created.ID.String() + ":create_intent",
		BookingID:          created.ID.String(),
		PayerID:            p.ClientID.String(),
		PayeeID:            p.ProviderID.String(),
		ServiceAmountMinor: total,
		PlatformFeeMinor:   s.platformFee(total),
		Currency:           s.currency,
	})
	if err != nil {
		// Booking stays PENDING_PAYMENT with no intent; recoverable by retry.
		return nil, "", fmt.Errorf("open escrow advance: %w", err)
	}
	created.PaymentIntentID = res.PaymentID
	created.EscrowStatus = res.Status
	if err := s.store.Update(ctx, created); err != nil {
		return nil, "", err
	}
	return created, res.CheckoutHandle, nil
}

// ConfirmPayment captures the authorized advance into escrow (HELD) after the
// client returns from hosted checkout, moving the booking to CONFIRMED.
func (s *BookingService) ConfirmPayment(ctx context.Context, bookingID, callerID uuid.UUID, returnToken string) (*models.Booking, error) {
	b, err := s.load(ctx, bookingID)
	if err != nil {
		return nil, err
	}
	if b.ClientID != callerID {
		return nil, ErrBookingForbidden
	}
	if b.Status == models.BookingStatusConfirmed {
		return b, nil // idempotent
	}
	if b.Status != models.BookingStatusPendingPayment {
		return nil, ErrBookingInvalidState
	}
	// The slot hold must still be live; an expired hold means the slot was
	// released (and may have been swept or re-taken), so payment cannot confirm.
	if b.HoldExpiresAt.Valid && !b.HoldExpiresAt.Time.After(time.Now()) {
		return nil, ErrBookingInvalidState
	}
	res, err := s.escrow.ConfirmEscrow(ctx, client.ConfirmEscrowRequest{
		IdempotencyKey:      "booking:" + b.ID.String() + ":confirm",
		PaymentID:           b.PaymentIntentID,
		CheckoutReturnToken: returnToken,
	})
	if err != nil {
		return nil, fmt.Errorf("confirm escrow: %w", err)
	}
	b.EscrowStatus = res.Status
	if res.Status == "held" {
		b.Status = models.BookingStatusConfirmed
		b.PaymentState = models.BookingPaymentStateHeld
		b.HoldExpiresAt = sql.NullTime{} // confirmed: the slot is booked, not held
	} else {
		b.PaymentState = models.BookingPaymentStateFailed
	}
	if err := s.store.Update(ctx, b); err != nil {
		return nil, err
	}
	return b, nil
}

func (s *BookingService) Get(ctx context.Context, bookingID, callerID uuid.UUID) (*models.Booking, error) {
	b, err := s.load(ctx, bookingID)
	if err != nil {
		return nil, err
	}
	if b.ClientID != callerID && b.ProviderID != callerID {
		return nil, ErrBookingForbidden
	}
	return b, nil
}

func (s *BookingService) ListMine(ctx context.Context, clientID uuid.UUID, statuses []string, limit, offset int) ([]*models.Booking, int, error) {
	return s.store.ListByClient(ctx, clientID, statuses, limit, offset)
}

func (s *BookingService) ListJobs(ctx context.Context, providerID uuid.UUID, statuses []string, limit, offset int) ([]*models.Booking, int, error) {
	return s.store.ListByProvider(ctx, providerID, statuses, limit, offset)
}

// Start transitions a confirmed booking to PRO_ENROUTE (enroute=true) or
// IN_PROGRESS. Pro-only.
func (s *BookingService) Start(ctx context.Context, bookingID, callerID uuid.UUID, enroute bool) (*models.Booking, error) {
	b, err := s.load(ctx, bookingID)
	if err != nil {
		return nil, err
	}
	if b.ProviderID != callerID {
		return nil, ErrBookingForbidden
	}
	if enroute {
		if b.Status != models.BookingStatusConfirmed {
			return nil, ErrBookingInvalidState
		}
		b.Status = models.BookingStatusProEnroute
	} else {
		if b.Status != models.BookingStatusConfirmed && b.Status != models.BookingStatusProEnroute {
			return nil, ErrBookingInvalidState
		}
		b.Status = models.BookingStatusInProgress
	}
	if err := s.store.Update(ctx, b); err != nil {
		return nil, err
	}
	return b, nil
}

// ConfirmCompletion validates the client's completion code (with attempt limit +
// cooldown), marks the booking COMPLETED and releases escrow → RELEASED. If a
// prior release failed, a retry on a COMPLETED booking re-attempts the release.
func (s *BookingService) ConfirmCompletion(ctx context.Context, bookingID, callerID uuid.UUID, code string) (*models.Booking, error) {
	b, err := s.load(ctx, bookingID)
	if err != nil {
		return nil, err
	}
	if b.ProviderID != callerID {
		return nil, ErrBookingForbidden
	}

	switch b.Status {
	case models.BookingStatusCompleted:
		// Code already accepted; just retry the escrow release.
	case models.BookingStatusInProgress, models.BookingStatusProEnroute:
		if b.CompletionCodeCooldownUntil.Valid && time.Now().Before(b.CompletionCodeCooldownUntil.Time) {
			return nil, ErrCompletionCodeCooldown
		}
		if code == "" || code != b.CompletionCode {
			b.CompletionCodeAttempts++
			if b.CompletionCodeAttempts >= maxCompletionAttempts {
				b.CompletionCodeCooldownUntil = sql.NullTime{Time: time.Now().Add(completionCooldown), Valid: true}
				b.CompletionCodeAttempts = 0
			}
			if uErr := s.store.Update(ctx, b); uErr != nil {
				return nil, uErr
			}
			return nil, ErrCompletionCodeInvalid
		}
		b.Status = models.BookingStatusCompleted
		b.CompletedAt = sql.NullTime{Time: time.Now(), Valid: true}
		b.CompletionCodeCooldownUntil = sql.NullTime{}
		if uErr := s.store.Update(ctx, b); uErr != nil {
			return nil, uErr
		}
	default:
		return nil, ErrBookingInvalidState
	}

	res, err := s.escrow.ReleaseEscrow(ctx, client.ReleaseEscrowRequest{
		IdempotencyKey:   "booking:" + b.ID.String() + ":release",
		BookingID:        b.ID.String(),
		PlatformFeeMinor: s.platformFee(b.TotalMinor),
	})
	if err != nil {
		// Stays COMPLETED with escrow HELD; ConfirmCompletion can be retried.
		return nil, fmt.Errorf("release escrow: %w", err)
	}
	b.Status = models.BookingStatusReleased
	b.PaymentState = models.BookingPaymentStateReleased
	b.EscrowStatus = "released"
	b.PayoutID = res.PayoutID
	if err := s.store.Update(ctx, b); err != nil {
		return nil, err
	}
	return b, nil
}

// Cancel cancels a non-terminal booking; if escrow is HELD it is refunded.
func (s *BookingService) Cancel(ctx context.Context, bookingID, callerID uuid.UUID, reason string) (*models.Booking, error) {
	b, err := s.load(ctx, bookingID)
	if err != nil {
		return nil, err
	}
	byClient := b.ClientID == callerID
	byPro := b.ProviderID == callerID
	if !byClient && !byPro {
		return nil, ErrBookingForbidden
	}
	// Recovery: a booking already cancelled but with escrow still HELD (a prior
	// refund call failed mid-cancel) just re-attempts the idempotent refund.
	if (b.Status == models.BookingStatusCancelledByClient || b.Status == models.BookingStatusCancelledByPro) &&
		b.PaymentState == models.BookingPaymentStateHeld {
		return s.refundCancelled(ctx, b, reason)
	}
	if isTerminalBookingStatus(b.Status) {
		return nil, ErrBookingInvalidState
	}
	// Flip the status under the optimistic-version CAS BEFORE any money call so
	// a Cancel racing a ConfirmCompletion can never also issue a refund: whichever
	// transition loses the CAS returns ErrBookingConcurrentUpdate before RefundPayment.
	if byClient {
		b.Status = models.BookingStatusCancelledByClient
	} else {
		b.Status = models.BookingStatusCancelledByPro
	}
	if err := s.store.Update(ctx, b); err != nil {
		return nil, err
	}
	if b.PaymentState == models.BookingPaymentStateHeld {
		return s.refundCancelled(ctx, b, reason)
	}
	return b, nil
}

// refundCancelled issues the idempotent escrow refund for an already-cancelled
// booking and persists the refunded state. Safe to retry after a failed refund.
func (s *BookingService) refundCancelled(ctx context.Context, b *models.Booking, reason string) (*models.Booking, error) {
	if _, rErr := s.escrow.RefundPayment(ctx, client.RefundPaymentRequest{
		IdempotencyKey: "booking:" + b.ID.String() + ":refund",
		BookingID:      b.ID.String(),
		Reason:         reason,
	}); rErr != nil {
		return nil, fmt.Errorf("refund escrow: %w", rErr)
	}
	b.PaymentState = models.BookingPaymentStateRefunded
	b.EscrowStatus = "refunded"
	if err := s.store.Update(ctx, b); err != nil {
		return nil, err
	}
	return b, nil
}

// Reschedule moves a confirmed booking to a new slot, at least 4h before the
// current slot.
func (s *BookingService) Reschedule(ctx context.Context, bookingID, callerID uuid.UUID, newStart int64) (*models.Booking, error) {
	b, err := s.load(ctx, bookingID)
	if err != nil {
		return nil, err
	}
	if b.ClientID != callerID && b.ProviderID != callerID {
		return nil, ErrBookingForbidden
	}
	if b.Status != models.BookingStatusConfirmed && b.Status != models.BookingStatusProEnroute {
		return nil, ErrBookingInvalidState
	}
	cutoff := time.UnixMilli(b.ScheduledStart).Add(-rescheduleWindow)
	if time.Now().After(cutoff) {
		return nil, ErrRescheduleWindow
	}
	// The new slot must be in the future.
	if time.UnixMilli(newStart).Before(time.Now()) {
		return nil, ErrRescheduleWindow
	}
	b.ScheduledStart = newStart
	if err := s.store.Update(ctx, b); err != nil {
		return nil, err
	}
	return b, nil
}

// DisputeResolution is the staff-chosen settlement direction for a disputed
// booking (mirrors booking.v1.DisputeResolution).
type DisputeResolution int

const (
	DisputeResolutionUnspecified DisputeResolution = iota
	DisputeResolutionRefundClient
	DisputeResolutionReleasePro
)

// ResolveDispute settles a booking's escrow per the staff decision and moves it
// to a terminal resolved status: REFUND_CLIENT refunds held escrow to the client
// (booking → REFUNDED); RELEASE_PRO releases held escrow to the provider
// (booking → RELEASED). It is idempotent on already-settled bookings: if the
// booking is already in the matching terminal state it is returned unchanged, so
// a retried staff action never double-settles. The escrow calls are themselves
// idempotency-keyed at the payment rail.
func (s *BookingService) ResolveDispute(ctx context.Context, bookingID uuid.UUID, resolution DisputeResolution, note string) (*models.Booking, error) {
	b, err := s.load(ctx, bookingID)
	if err != nil {
		return nil, err
	}
	switch resolution {
	case DisputeResolutionRefundClient:
		if b.Status == models.BookingStatusRefunded {
			return b, nil
		}
		if _, rErr := s.escrow.RefundPayment(ctx, client.RefundPaymentRequest{
			IdempotencyKey: "booking:" + b.ID.String() + ":dispute_refund",
			BookingID:      b.ID.String(),
			Reason:         disputeReason("refund_client", note),
		}); rErr != nil {
			return nil, fmt.Errorf("refund escrow: %w", rErr)
		}
		b.Status = models.BookingStatusRefunded
		b.PaymentState = models.BookingPaymentStateRefunded
		b.EscrowStatus = "refunded"
	case DisputeResolutionReleasePro:
		if b.Status == models.BookingStatusReleased {
			return b, nil
		}
		res, rErr := s.escrow.ReleaseEscrow(ctx, client.ReleaseEscrowRequest{
			IdempotencyKey:   "booking:" + b.ID.String() + ":dispute_release",
			BookingID:        b.ID.String(),
			PlatformFeeMinor: s.platformFee(b.TotalMinor),
		})
		if rErr != nil {
			return nil, fmt.Errorf("release escrow: %w", rErr)
		}
		b.Status = models.BookingStatusReleased
		b.PaymentState = models.BookingPaymentStateReleased
		b.EscrowStatus = "released"
		b.PayoutID = res.PayoutID
		if !b.CompletedAt.Valid {
			// Disputed bookings can be released without ever passing COMPLETED.
			b.CompletedAt = sql.NullTime{Time: time.Now(), Valid: true}
		}
	default:
		return nil, ErrBookingInvalidState
	}
	if err := s.store.Update(ctx, b); err != nil {
		return nil, err
	}
	return b, nil
}

// CancelInFlightForStaff bulk-cancels every non-terminal booking (optionally
// filtered to a provider and/or client), refunding held escrow on each, and
// returns the count cancelled. Each booking is cancelled under the same
// status-then-money discipline as the client/pro Cancel path; a booking that
// fails to settle aborts the batch so the failure is visible (the already-flipped
// rows stay cancelled-with-held and are recoverable by re-running the cancel).
func (s *BookingService) CancelInFlightForStaff(ctx context.Context, reason string, providerID, clientID uuid.NullUUID) (int, error) {
	inFlight, err := s.store.ListInFlight(ctx, providerID, clientID)
	if err != nil {
		return 0, err
	}
	cancelled := 0
	for _, b := range inFlight {
		b.Status = models.BookingStatusCancelledByPro
		if err := s.store.Update(ctx, b); err != nil {
			// Lost the CAS to a concurrent transition; skip — it is no longer in-flight.
			continue
		}
		if b.PaymentState == models.BookingPaymentStateHeld {
			if _, rErr := s.refundCancelled(ctx, b, reason); rErr != nil {
				return cancelled, rErr
			}
		}
		cancelled++
	}
	return cancelled, nil
}

func disputeReason(action, note string) string {
	if note == "" {
		return "dispute:" + action
	}
	return "dispute:" + action + ":" + note
}

func (s *BookingService) load(ctx context.Context, id uuid.UUID) (*models.Booking, error) {
	b, err := s.store.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if b == nil {
		return nil, ErrBookingNotFound
	}
	return b, nil
}

func isTerminalBookingStatus(status string) bool {
	switch status {
	case models.BookingStatusCompleted,
		models.BookingStatusReleased,
		models.BookingStatusCancelledByClient,
		models.BookingStatusCancelledByPro,
		models.BookingStatusNoShow,
		models.BookingStatusDisputed,
		models.BookingStatusRefunded:
		return true
	default:
		return false
	}
}

// generateBookingCompletionCode returns a crypto-random 6-digit code. 6 digits
// (1e6 space) keep brute-force infeasible under the 5-attempts-per-cooldown gate.
func generateBookingCompletionCode() (string, error) {
	n, err := cryptorand.Int(cryptorand.Reader, big.NewInt(1000000))
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%06d", n.Int64()), nil
}
