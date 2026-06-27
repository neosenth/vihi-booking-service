package service

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"git.xsenth.com/neosenth/vihi-booking-service/internal/client"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/models"
	"github.com/google/uuid"
)

// ---- fakes ----------------------------------------------------------------

type fakeBookingStore struct {
	byID map[uuid.UUID]*models.Booking
	// slotTakenErr, when set, makes CreateWithSlotGuard fail (simulates a slot
	// collision without a real database).
	slotTakenErr error
}

func newFakeBookingStore() *fakeBookingStore {
	return &fakeBookingStore{byID: map[uuid.UUID]*models.Booking{}}
}

func cloneBooking(b *models.Booking) *models.Booking { c := *b; return &c }

func (f *fakeBookingStore) Create(_ context.Context, b *models.Booking) (*models.Booking, error) {
	if b.ID == uuid.Nil {
		b.ID = uuid.New()
	}
	if b.Version == 0 {
		b.Version = 1
	}
	f.byID[b.ID] = cloneBooking(b)
	return cloneBooking(b), nil
}

// CreateWithSlotGuard returns slotTakenErr when set (to simulate a collision),
// otherwise behaves like Create — the overlap guard itself is repository-level.
func (f *fakeBookingStore) CreateWithSlotGuard(ctx context.Context, b *models.Booking) (*models.Booking, error) {
	if f.slotTakenErr != nil {
		return nil, f.slotTakenErr
	}
	return f.Create(ctx, b)
}

func (f *fakeBookingStore) GetByID(_ context.Context, id uuid.UUID) (*models.Booking, error) {
	b, ok := f.byID[id]
	if !ok {
		return nil, nil
	}
	return cloneBooking(b), nil
}

func (f *fakeBookingStore) Update(_ context.Context, b *models.Booking) error {
	cur, ok := f.byID[b.ID]
	if !ok {
		return errors.New("not found")
	}
	if cur.Version != b.Version {
		return errors.New("version conflict")
	}
	stored := cloneBooking(b)
	stored.Version = b.Version + 1
	f.byID[b.ID] = stored
	b.Version++
	return nil
}

func (f *fakeBookingStore) ListByClient(_ context.Context, clientID uuid.UUID, _ []string, _, _ int) ([]*models.Booking, int, error) {
	var out []*models.Booking
	for _, b := range f.byID {
		if b.ClientID == clientID {
			out = append(out, cloneBooking(b))
		}
	}
	return out, len(out), nil
}

func (f *fakeBookingStore) ListByProvider(_ context.Context, providerID uuid.UUID, _ []string, _, _ int) ([]*models.Booking, int, error) {
	var out []*models.Booking
	for _, b := range f.byID {
		if b.ProviderID == providerID {
			out = append(out, cloneBooking(b))
		}
	}
	return out, len(out), nil
}

func (f *fakeBookingStore) ListInFlight(_ context.Context, providerID, clientID uuid.NullUUID) ([]*models.Booking, error) {
	var out []*models.Booking
	for _, b := range f.byID {
		if isTerminalBookingStatus(b.Status) {
			continue
		}
		if providerID.Valid && b.ProviderID != providerID.UUID {
			continue
		}
		if clientID.Valid && b.ClientID != clientID.UUID {
			continue
		}
		out = append(out, cloneBooking(b))
	}
	return out, nil
}

type fakeBookingEscrow struct {
	createKeys, confirmKeys, releaseKeys, refundKeys []string
	confirmStatus                                    string
}

func (f *fakeBookingEscrow) CreateAdvanceIntent(_ context.Context, req client.CreateAdvanceIntentRequest) (*client.CreateAdvanceIntentResult, error) {
	f.createKeys = append(f.createKeys, req.IdempotencyKey)
	return &client.CreateAdvanceIntentResult{PaymentID: "pi_" + req.BookingID, Status: "pending", CheckoutHandle: "co_handle"}, nil
}

func (f *fakeBookingEscrow) ConfirmEscrow(_ context.Context, req client.ConfirmEscrowRequest) (*client.ConfirmEscrowResult, error) {
	f.confirmKeys = append(f.confirmKeys, req.IdempotencyKey)
	st := f.confirmStatus
	if st == "" {
		st = "held"
	}
	return &client.ConfirmEscrowResult{PaymentID: req.PaymentID, Status: st}, nil
}

func (f *fakeBookingEscrow) ReleaseEscrow(_ context.Context, req client.ReleaseEscrowRequest) (*client.ReleaseEscrowResult, error) {
	f.releaseKeys = append(f.releaseKeys, req.IdempotencyKey)
	return &client.ReleaseEscrowResult{PayoutID: "po_" + req.BookingID, Status: "released"}, nil
}

func (f *fakeBookingEscrow) RefundPayment(_ context.Context, req client.RefundPaymentRequest) (*client.RefundPaymentResult, error) {
	f.refundKeys = append(f.refundKeys, req.IdempotencyKey)
	return &client.RefundPaymentResult{RefundID: "rf", Status: "refunded"}, nil
}

// ---- tests ----------------------------------------------------------------

func TestBookingCreate_OpensEscrowAdvanceWithIdempotencyKey(t *testing.T) {
	store := newFakeBookingStore()
	esc := &fakeBookingEscrow{}
	svc := NewBookingService(store, esc, 1000, "INR")
	clientID, proID := uuid.New(), uuid.New()

	b, handle, err := svc.Create(context.Background(), CreateBookingParams{
		ClientID: clientID, ProviderID: proID, PackageID: "pkg1",
		ServiceTitle: "Hair Botox", ScheduledStart: 1_700_000_000_000,
		DurationMinutes: 90, ServicePriceMinor: 250000,
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if handle != "co_handle" {
		t.Fatalf("checkout handle = %q", handle)
	}
	if b.Status != models.BookingStatusPendingPayment {
		t.Fatalf("status = %q", b.Status)
	}
	if b.TotalMinor != 250000 || b.PaymentIntentID != "pi_"+b.ID.String() {
		t.Fatalf("total=%d intent=%q", b.TotalMinor, b.PaymentIntentID)
	}
	wantKey := "booking:" + b.ID.String() + ":create_intent"
	if len(esc.createKeys) != 1 || esc.createKeys[0] != wantKey {
		t.Fatalf("create-intent keys = %v, want [%s]", esc.createKeys, wantKey)
	}
}

func TestBookingConfirmPayment_HeldConfirms(t *testing.T) {
	store := newFakeBookingStore()
	esc := &fakeBookingEscrow{}
	svc := NewBookingService(store, esc, 1000, "INR")
	clientID, proID := uuid.New(), uuid.New()
	b, _, err := svc.Create(context.Background(), CreateBookingParams{ClientID: clientID, ProviderID: proID, PackageID: "p", ServicePriceMinor: 100000, ScheduledStart: 1})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	got, err := svc.ConfirmPayment(context.Background(), b.ID, clientID, "return-tok")
	if err != nil {
		t.Fatalf("ConfirmPayment: %v", err)
	}
	if got.Status != models.BookingStatusConfirmed || got.PaymentState != models.BookingPaymentStateHeld {
		t.Fatalf("status=%q payment=%q", got.Status, got.PaymentState)
	}
	wantKey := "booking:" + b.ID.String() + ":confirm"
	if len(esc.confirmKeys) != 1 || esc.confirmKeys[0] != wantKey {
		t.Fatalf("confirm keys = %v, want [%s]", esc.confirmKeys, wantKey)
	}
}

func TestBookingCreate_PropagatesSlotTaken(t *testing.T) {
	store := newFakeBookingStore()
	store.slotTakenErr = errors.New("slot is no longer available")
	esc := &fakeBookingEscrow{}
	svc := NewBookingService(store, esc, 1000, "INR")

	_, _, err := svc.Create(context.Background(), CreateBookingParams{
		ClientID: uuid.New(), ProviderID: uuid.New(), PackageID: "p",
		ServicePriceMinor: 100000, ScheduledStart: 1, DurationMinutes: 60,
	})
	if !errors.Is(err, store.slotTakenErr) {
		t.Fatalf("Create err = %v, want slot-taken", err)
	}
	// A rejected slot must not open an escrow advance.
	if len(esc.createKeys) != 0 {
		t.Fatalf("escrow opened on a taken slot: %v", esc.createKeys)
	}
}

func TestBookingConfirmPayment_RejectsExpiredHold(t *testing.T) {
	store := newFakeBookingStore()
	esc := &fakeBookingEscrow{}
	svc := NewBookingService(store, esc, 1000, "INR")
	clientID, proID := uuid.New(), uuid.New()
	seed := &models.Booking{
		ClientID: clientID, ProviderID: proID, Status: models.BookingStatusPendingPayment,
		PaymentState: models.BookingPaymentStatePending, PaymentIntentID: "pi_x",
		TotalMinor: 100000, Currency: "INR", Version: 1,
		HoldExpiresAt: sql.NullTime{Time: time.Now().Add(-time.Minute), Valid: true},
	}
	if _, err := store.Create(context.Background(), seed); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if _, err := svc.ConfirmPayment(context.Background(), seed.ID, clientID, "tok"); !errors.Is(err, ErrBookingInvalidState) {
		t.Fatalf("ConfirmPayment on expired hold = %v, want invalid-state", err)
	}
	// An expired hold must not capture escrow.
	if len(esc.confirmKeys) != 0 {
		t.Fatalf("escrow confirmed on an expired hold: %v", esc.confirmKeys)
	}
}

func TestBookingConfirmCompletion_ValidatesCodeAndReleases(t *testing.T) {
	store := newFakeBookingStore()
	esc := &fakeBookingEscrow{}
	svc := NewBookingService(store, esc, 1000, "INR")
	clientID, proID := uuid.New(), uuid.New()
	seed := &models.Booking{
		ClientID: clientID, ProviderID: proID, Status: models.BookingStatusInProgress,
		CompletionCode: "1234", PaymentState: models.BookingPaymentStateHeld,
		TotalMinor: 100000, Currency: "INR", Version: 1,
	}
	if _, err := store.Create(context.Background(), seed); err != nil {
		t.Fatalf("seed: %v", err)
	}

	// A non-provider cannot complete.
	if _, err := svc.ConfirmCompletion(context.Background(), seed.ID, clientID, "1234"); !errors.Is(err, ErrBookingForbidden) {
		t.Fatalf("client completion err = %v, want forbidden", err)
	}
	// Wrong code is rejected and releases nothing.
	if _, err := svc.ConfirmCompletion(context.Background(), seed.ID, proID, "0000"); !errors.Is(err, ErrCompletionCodeInvalid) {
		t.Fatalf("wrong-code err = %v, want invalid", err)
	}
	if len(esc.releaseKeys) != 0 {
		t.Fatalf("release fired on wrong code: %v", esc.releaseKeys)
	}
	// Correct code completes + releases.
	got, err := svc.ConfirmCompletion(context.Background(), seed.ID, proID, "1234")
	if err != nil {
		t.Fatalf("ConfirmCompletion: %v", err)
	}
	if got.Status != models.BookingStatusReleased || got.PaymentState != models.BookingPaymentStateReleased || got.PayoutID == "" {
		t.Fatalf("status=%q payment=%q payout=%q", got.Status, got.PaymentState, got.PayoutID)
	}
	wantKey := "booking:" + seed.ID.String() + ":release"
	if len(esc.releaseKeys) != 1 || esc.releaseKeys[0] != wantKey {
		t.Fatalf("release keys = %v, want [%s]", esc.releaseKeys, wantKey)
	}
}

func TestBookingCancel_RefundsHeldEscrow(t *testing.T) {
	store := newFakeBookingStore()
	esc := &fakeBookingEscrow{}
	svc := NewBookingService(store, esc, 1000, "INR")
	clientID, proID := uuid.New(), uuid.New()
	seed := &models.Booking{
		ClientID: clientID, ProviderID: proID, Status: models.BookingStatusConfirmed,
		PaymentState: models.BookingPaymentStateHeld, TotalMinor: 100000, Currency: "INR", Version: 1,
	}
	if _, err := store.Create(context.Background(), seed); err != nil {
		t.Fatalf("seed: %v", err)
	}
	got, err := svc.Cancel(context.Background(), seed.ID, clientID, "changed plans")
	if err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if got.Status != models.BookingStatusCancelledByClient || got.PaymentState != models.BookingPaymentStateRefunded {
		t.Fatalf("status=%q payment=%q", got.Status, got.PaymentState)
	}
	wantKey := "booking:" + seed.ID.String() + ":refund"
	if len(esc.refundKeys) != 1 || esc.refundKeys[0] != wantKey {
		t.Fatalf("refund keys = %v, want [%s]", esc.refundKeys, wantKey)
	}
}

type fakeRatingStore struct {
	existing map[string]bool
	created  []*models.Rating
}

func newFakeRatingStore() *fakeRatingStore {
	return &fakeRatingStore{existing: map[string]bool{}}
}

func (f *fakeRatingStore) ExistsByBookingAndRater(_ context.Context, bookingID, raterID uuid.UUID) (bool, error) {
	return f.existing[bookingID.String()+"|"+raterID.String()], nil
}

func (f *fakeRatingStore) Create(_ context.Context, r *models.Rating) (*models.Rating, error) {
	if r.ID == uuid.Nil {
		r.ID = uuid.New()
	}
	f.existing[r.BookingID.UUID.String()+"|"+r.RaterID.String()] = true
	f.created = append(f.created, r)
	return r, nil
}

func TestSubmitRating_ParticipantCompletedNoDuplicate(t *testing.T) {
	store := newFakeBookingStore()
	rs := newFakeRatingStore()
	svc := NewBookingService(store, &fakeBookingEscrow{}, 1000, "INR")
	svc.SetRatingStore(rs)
	clientID, proID, outsider := uuid.New(), uuid.New(), uuid.New()

	completed := uuid.New()
	store.byID[completed] = &models.Booking{ID: completed, ClientID: clientID, ProviderID: proID, Status: models.BookingStatusCompleted, Version: 1}

	// Non-participant is rejected.
	if _, err := svc.SubmitRating(context.Background(), completed, outsider, 5, "great"); !errors.Is(err, ErrBookingForbidden) {
		t.Fatalf("outsider: want ErrBookingForbidden, got %v", err)
	}

	// Client rates the pro.
	r, err := svc.SubmitRating(context.Background(), completed, clientID, 5, "great")
	if err != nil {
		t.Fatalf("client submit: %v", err)
	}
	if r.RaterRole != models.RaterRoleClient || r.RatedUserID != proID {
		t.Fatalf("role=%q rated=%v", r.RaterRole, r.RatedUserID)
	}
	if !r.BookingID.Valid || r.BookingID.UUID != completed {
		t.Fatalf("booking id not set: %+v", r.BookingID)
	}

	// Duplicate rating by the same rater is rejected.
	if _, err := svc.SubmitRating(context.Background(), completed, clientID, 4, ""); !errors.Is(err, ErrRatingExists) {
		t.Fatalf("duplicate: want ErrRatingExists, got %v", err)
	}

	// A booking that is not completed cannot be rated.
	confirmed := uuid.New()
	store.byID[confirmed] = &models.Booking{ID: confirmed, ClientID: clientID, ProviderID: proID, Status: models.BookingStatusConfirmed, Version: 1}
	if _, err := svc.SubmitRating(context.Background(), confirmed, clientID, 5, ""); !errors.Is(err, ErrBookingInvalidState) {
		t.Fatalf("not-completed: want ErrBookingInvalidState, got %v", err)
	}
}
