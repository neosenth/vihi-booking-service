// Package service holds the payment domain logic for vihi-payment-service. It
// orchestrates the PaymentProvider port + repository + ledger + NATS events for
// the advance / escrow / payout / refund / dispute flows
// (PIVOT_IMPLEMENTATION_PLAN.md §2). Money is in minor units; every money op
// carries an idempotency key; the internal_status is the source of money truth.
package service

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"git.xsenth.com/neosenth/vihi-booking-service/internal/payment"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/payment/models"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/payment/repository"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// ErrNotFound is returned when a referenced entity does not exist.
var ErrNotFound = errors.New("not found")

// ErrInvalidArgument is returned for malformed inputs.
var ErrInvalidArgument = errors.New("invalid argument")

// Config holds the domain knobs the service needs.
type Config struct {
	Provider       string // mock | razorpay | cashfree
	PlatformFeeBPS int
	Currency       string
}

// PaymentService is the payment domain service.
type PaymentService struct {
	repo     *repository.Repository
	provider payment.PaymentProvider
	emit     payment.EmitFunc
	cfg      Config
}

// NewPaymentService constructs a PaymentService. emit may be nil (events
// disabled — dev without NATS); the provider still works.
func NewPaymentService(repo *repository.Repository, provider payment.PaymentProvider, emit payment.EmitFunc, cfg Config) *PaymentService {
	if cfg.Currency == "" {
		cfg.Currency = "INR"
	}
	if emit == nil {
		emit = func(payment.InternalEvent) {}
	}
	return &PaymentService{repo: repo, provider: provider, emit: emit, cfg: cfg}
}

// ---------------------------------------------------------------------------
// Public reads (PaymentService)
// ---------------------------------------------------------------------------

// GetPayment returns a single payment intent by id.
func (s *PaymentService) GetPayment(ctx context.Context, paymentID string) (*models.PaymentIntent, error) {
	id, err := uuid.Parse(paymentID)
	if err != nil {
		return nil, fmt.Errorf("%w: payment_id", ErrInvalidArgument)
	}
	intent, err := s.repo.GetIntentByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if intent == nil {
		return nil, ErrNotFound
	}
	return intent, nil
}

// GetPaymentStatusForBooking returns the latest intent for a booking.
func (s *PaymentService) GetPaymentStatusForBooking(ctx context.Context, bookingID string) (*models.PaymentIntent, error) {
	id, err := uuid.Parse(bookingID)
	if err != nil {
		return nil, fmt.Errorf("%w: booking_id", ErrInvalidArgument)
	}
	intent, err := s.repo.GetLatestIntentByBooking(ctx, id)
	if err != nil {
		return nil, err
	}
	if intent == nil {
		return nil, ErrNotFound
	}
	return intent, nil
}

// ListPaymentsForBooking returns all intents for a booking.
func (s *PaymentService) ListPaymentsForBooking(ctx context.Context, bookingID string) ([]*models.PaymentIntent, error) {
	id, err := uuid.Parse(bookingID)
	if err != nil {
		return nil, fmt.Errorf("%w: booking_id", ErrInvalidArgument)
	}
	return s.repo.ListIntentsByBooking(ctx, id)
}

// ---------------------------------------------------------------------------
// CreateAdvanceIntent
// ---------------------------------------------------------------------------

// CreateAdvanceParams is the input to CreateAdvanceIntent.
type CreateAdvanceParams struct {
	IdempotencyKey     string
	BookingID          string
	ServiceID          string
	PayerID            string
	PayeeID            string
	ServiceAmountMinor int64
	PlatformFeeMinor   int64 // hint from caller; the domain recomputes from BPS
	Currency           string
	PayoutAccountRef   string
	WorkflowInstanceID string
}

// CreateAdvanceIntent computes the buyer-side fee in the domain (from
// PlatformFeeBPS), holds the full advance (service + fee) via the provider, and
// persists the intent. Returns the intent + the server-hosted checkout handle.
// It does NOT transition the booking workflow — the hold (and the EscrowHeld
// event) come from ConfirmEscrow (§2.9 #4).
func (s *PaymentService) CreateAdvanceIntent(ctx context.Context, p CreateAdvanceParams) (*models.PaymentIntent, string, error) {
	if strings.TrimSpace(p.IdempotencyKey) == "" {
		return nil, "", fmt.Errorf("%w: idempotency_key required", ErrInvalidArgument)
	}
	bookingID, err := uuid.Parse(p.BookingID)
	if err != nil {
		return nil, "", fmt.Errorf("%w: booking_id", ErrInvalidArgument)
	}
	payerID, err := uuid.Parse(p.PayerID)
	if err != nil {
		return nil, "", fmt.Errorf("%w: payer_id", ErrInvalidArgument)
	}
	payeeID, err := uuid.Parse(p.PayeeID)
	if err != nil {
		return nil, "", fmt.Errorf("%w: payee_id", ErrInvalidArgument)
	}
	if p.ServiceAmountMinor <= 0 {
		return nil, "", fmt.Errorf("%w: service_amount_minor must be > 0", ErrInvalidArgument)
	}
	currency := p.Currency
	if currency == "" {
		currency = s.cfg.Currency
	}

	// Fee is authoritative from the domain BPS, not the caller's hint.
	fee := ComputePlatformFeeMinor(p.ServiceAmountMinor, s.cfg.PlatformFeeBPS)
	total := p.ServiceAmountMinor + fee

	res, err := s.provider.CreatePaymentIntent(ctx, payment.CreateIntentRequest{
		IdempotencyKey:   p.IdempotencyKey,
		BookingID:        p.BookingID,
		ServiceID:        p.ServiceID,
		PayerID:          p.PayerID,
		PayeeID:          p.PayeeID,
		Currency:         currency,
		PayoutAccountRef: p.PayoutAccountRef,
		AmountMinor:      total,
		PlatformFeeMinor: fee,
	})
	if err != nil {
		return nil, "", fmt.Errorf("provider create intent: %w", err)
	}
	if res.Checkout.Kind != payment.CheckoutKindRedirectURL {
		return nil, "", fmt.Errorf("provider returned non-redirect checkout handle %q", res.Checkout.Kind)
	}

	intent := &models.PaymentIntent{
		BookingID:        bookingID,
		ServiceID:        parseNullUUID(p.ServiceID),
		PayerID:          payerID,
		PayeeID:          payeeID,
		AmountMinor:      total,
		PlatformFeeMinor: fee,
		Currency:         currency,
		InternalStatus:   string(res.Status),
		PaymentType:      "advance",
		Provider:         s.provider.Name(),
		IdempotencyKey:   p.IdempotencyKey,
	}
	intent.WorkflowInstanceID = parseNullUUID(p.WorkflowInstanceID)
	setNullString(&intent.ProviderOrderID, res.ProviderOrderID)
	setNullString(&intent.ProviderPaymentID, res.ProviderPaymentID)

	var saved *models.PaymentIntent
	if err := s.repo.WithTx(ctx, func(tx *sqlx.Tx) error {
		out, err := s.repo.UpsertIntentTx(ctx, tx, intent)
		if err != nil {
			return err
		}
		saved = out
		return nil
	}); err != nil {
		return nil, "", err
	}

	// Authorized -> informational event (no workflow transition).
	s.emit(payment.InternalEvent{
		Type:               payment.EventPaymentAuthorized,
		PaymentIntentID:    saved.ID.String(),
		BookingID:          saved.BookingID.String(),
		ServiceID:          nullUUIDString(saved.ServiceID),
		WorkflowInstanceID: nullUUIDString(saved.WorkflowInstanceID),
		AmountMinor:        saved.AmountMinor,
		PlatformFeeMinor:   saved.PlatformFeeMinor,
		Currency:           saved.Currency,
		NewStatus:          payment.StatusAuthorized,
		ProviderRef:        saved.ProviderOrderID.String,
	})

	// Derive the checkout URL from the PERSISTED order id so a duplicate (same
	// idempotency key) returns the original checkout handle, not the freshly
	// generated one that was discarded by the idempotent upsert.
	return saved, s.checkoutURLFor(saved), nil
}

// ---------------------------------------------------------------------------
// ConfirmEscrow — the hold (drives awaiting_advance_payment -> awaiting_pro_start)
// ---------------------------------------------------------------------------

// ConfirmEscrow confirms/captures an authorized intent. On success the funds are
// HELD, the escrow hold + held ledger are persisted, and EscrowHeld is emitted
// (the provider emits it; the consumer applies the transition). On a `fail` mock
// mode the intent goes to FAILED and PaymentFailed is emitted.
func (s *PaymentService) ConfirmEscrow(ctx context.Context, paymentID, checkoutReturnToken, idempotencyKey string) (*models.PaymentIntent, error) {
	id, err := uuid.Parse(paymentID)
	if err != nil {
		return nil, fmt.Errorf("%w: payment_id", ErrInvalidArgument)
	}
	intent, err := s.repo.GetIntentByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if intent == nil {
		return nil, ErrNotFound
	}
	// Idempotent: already held / released / etc — return as-is.
	if intent.InternalStatus != string(payment.StatusCreated) && intent.InternalStatus != string(payment.StatusAuthorized) {
		return intent, nil
	}

	res, err := s.providerWithEvents(intent).ConfirmOrCapture(ctx, payment.ConfirmRequest{
		IdempotencyKey:      idempotencyKey,
		ProviderOrderID:     intent.ProviderOrderID.String,
		CheckoutReturnToken: checkoutReturnToken,
	})
	if err != nil {
		return nil, fmt.Errorf("provider confirm: %w", err)
	}

	switch res.Status {
	case payment.StatusFailed:
		if err := s.repo.WithTx(ctx, func(tx *sqlx.Tx) error {
			return s.repo.UpdateIntentStatusTx(ctx, tx, intent.ID, string(payment.StatusFailed), res.ProviderOrderID, res.ProviderPaymentID, "confirm failed")
		}); err != nil {
			return nil, err
		}
	case payment.StatusHeld:
		held := intent.AmountMinor
		if err := s.repo.WithTx(ctx, func(tx *sqlx.Tx) error {
			if err := s.repo.UpdateIntentStatusTx(ctx, tx, intent.ID, string(payment.StatusHeld), res.ProviderOrderID, res.ProviderPaymentID, ""); err != nil {
				return err
			}
			hold := &models.EscrowHold{
				PaymentIntentID: intent.ID,
				AmountMinor:     held,
				Currency:        intent.Currency,
				InternalStatus:  models.EscrowStatusHeld,
			}
			if _, err := s.repo.UpsertEscrowHeldTx(ctx, tx, hold); err != nil {
				return err
			}
			return s.repo.WriteLedgerTx(ctx, tx, buildEscrowHeldEntries(uuid.New(), intent.ID, held, intent.Currency))
		}); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("provider confirm returned unexpected status %q", res.Status)
	}

	return s.repo.GetIntentByID(ctx, intent.ID)
}

// ---------------------------------------------------------------------------
// ReleaseEscrow — on completion, split net->pro / fee->platform
// ---------------------------------------------------------------------------

// ReleaseEscrow releases the held escrow for a booking on completion. It computes
// service = amount - fee, persists the payout + released ledger split, and asks
// the provider to release (emitting EscrowReleased and, unless deferred,
// PayoutCompleted).
func (s *PaymentService) ReleaseEscrow(ctx context.Context, bookingID, idempotencyKey string, feeOverrideMinor int64) (*models.Payout, error) {
	if strings.TrimSpace(idempotencyKey) == "" {
		return nil, fmt.Errorf("%w: idempotency_key required", ErrInvalidArgument)
	}
	bID, err := uuid.Parse(bookingID)
	if err != nil {
		return nil, fmt.Errorf("%w: booking_id", ErrInvalidArgument)
	}
	intent, err := s.repo.GetLatestIntentByBooking(ctx, bID)
	if err != nil {
		return nil, err
	}
	if intent == nil {
		return nil, ErrNotFound
	}
	if intent.InternalStatus != string(payment.StatusHeld) {
		// Idempotent: already released/paid_out — return the existing payout.
		if intent.InternalStatus == string(payment.StatusReleased) || intent.InternalStatus == string(payment.StatusPaidOut) {
			payouts, err := s.repo.ListPayoutsByIntent(ctx, intent.ID)
			if err != nil {
				return nil, err
			}
			if len(payouts) > 0 {
				return payouts[0], nil
			}
		}
		return nil, fmt.Errorf("%w: cannot release escrow from status %q", ErrInvalidArgument, intent.InternalStatus)
	}

	fee := intent.PlatformFeeMinor
	if feeOverrideMinor > 0 {
		fee = feeOverrideMinor
	}
	gross := intent.AmountMinor
	service := gross - fee
	if service < 0 {
		service = 0
		fee = gross
	}
	net := service // the provider receives their full quote

	res, err := s.providerWithEvents(intent).ReleaseEscrow(ctx, payment.ReleaseRequest{
		IdempotencyKey:   idempotencyKey,
		ProviderOrderID:  intent.ProviderOrderID.String,
		Currency:         intent.Currency,
		AmountMinor:      gross,
		PlatformFeeMinor: fee,
	})
	if err != nil {
		return nil, fmt.Errorf("provider release: %w", err)
	}

	payoutStatus := models.PayoutStatusReleased
	paidOut := false
	if res.Status == payment.StatusPaidOut {
		payoutStatus = models.PayoutStatusPaidOut
		paidOut = true
	}
	intentStatus := string(payment.StatusReleased)
	if paidOut {
		intentStatus = string(payment.StatusPaidOut)
	}

	var saved *models.Payout
	if err := s.repo.WithTx(ctx, func(tx *sqlx.Tx) error {
		if err := s.repo.UpdateIntentStatusTx(ctx, tx, intent.ID, intentStatus, "", "", ""); err != nil {
			return err
		}
		if err := s.repo.MarkEscrowReleasedTx(ctx, tx, intent.ID); err != nil {
			return err
		}
		po := &models.Payout{
			PaymentIntentID:  intent.ID,
			PayeeID:          intent.PayeeID,
			GrossMinor:       gross,
			PlatformFeeMinor: fee,
			NetMinor:         net,
			Currency:         intent.Currency,
			InternalStatus:   payoutStatus,
			IdempotencyKey:   idempotencyKey,
		}
		setNullString(&po.ProviderTransferID, res.ProviderTransferID)
		if paidOut {
			po.PaidOutAt.Valid = true
		}
		out, err := s.repo.UpsertPayoutTx(ctx, tx, po)
		if err != nil {
			return err
		}
		saved = out
		return s.repo.WriteLedgerTx(ctx, tx, buildEscrowReleasedEntries(uuid.New(), intent.ID, service, fee, intent.Currency))
	}); err != nil {
		return nil, err
	}
	return saved, nil
}

// ---------------------------------------------------------------------------
// RefundPayment
// ---------------------------------------------------------------------------

// RefundPayment refunds a held/authorized advance for a booking (cancel /
// dispute). It persists the refund + the reversing ledger group and asks the
// provider to refund (emitting RefundCompleted).
func (s *PaymentService) RefundPayment(ctx context.Context, bookingID, idempotencyKey, reason string, amountMinor int64) (*models.Refund, error) {
	if strings.TrimSpace(idempotencyKey) == "" {
		return nil, fmt.Errorf("%w: idempotency_key required", ErrInvalidArgument)
	}
	bID, err := uuid.Parse(bookingID)
	if err != nil {
		return nil, fmt.Errorf("%w: booking_id", ErrInvalidArgument)
	}
	intent, err := s.repo.GetLatestIntentByBooking(ctx, bID)
	if err != nil {
		return nil, err
	}
	if intent == nil {
		return nil, ErrNotFound
	}
	if intent.InternalStatus == string(payment.StatusRefunded) {
		// Idempotent: already refunded.
		refunds, err := s.repo.ListRefundsByIntent(ctx, intent.ID)
		if err != nil {
			return nil, err
		}
		if len(refunds) > 0 {
			return refunds[0], nil
		}
	}
	if intent.InternalStatus != string(payment.StatusHeld) && intent.InternalStatus != string(payment.StatusAuthorized) {
		return nil, fmt.Errorf("%w: cannot refund from status %q", ErrInvalidArgument, intent.InternalStatus)
	}

	amount := amountMinor
	if amount <= 0 || amount > intent.AmountMinor {
		amount = intent.AmountMinor
	}

	res, err := s.providerWithEvents(intent).Refund(ctx, payment.RefundRequest{
		IdempotencyKey:  idempotencyKey,
		ProviderOrderID: intent.ProviderOrderID.String,
		Currency:        intent.Currency,
		Reason:          reason,
		AmountMinor:     amount,
	})
	if err != nil {
		return nil, fmt.Errorf("provider refund: %w", err)
	}

	var saved *models.Refund
	if err := s.repo.WithTx(ctx, func(tx *sqlx.Tx) error {
		rf := &models.Refund{
			PaymentIntentID: intent.ID,
			AmountMinor:     amount,
			Currency:        intent.Currency,
			InternalStatus:  models.RefundStatusRefunded,
			IdempotencyKey:  idempotencyKey,
		}
		setNullString(&rf.ProviderRefundID, res.ProviderRefundID)
		setNullString(&rf.Reason, reason)
		out, err := s.repo.UpsertRefundTx(ctx, tx, rf)
		if err != nil {
			return err
		}
		saved = out
		if err := s.repo.MarkEscrowRefundedTx(ctx, tx, intent.ID); err != nil {
			return err
		}
		if err := s.repo.UpdateIntentStatusTx(ctx, tx, intent.ID, string(payment.StatusRefunded), "", "", ""); err != nil {
			return err
		}
		// Only reverse the ledger if the funds were actually held.
		if intent.InternalStatus == string(payment.StatusHeld) {
			return s.repo.WriteLedgerTx(ctx, tx, buildRefundEntries(uuid.New(), intent.ID, amount, intent.Currency))
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return saved, nil
}

// ---------------------------------------------------------------------------
// Disputes
// ---------------------------------------------------------------------------

// RaiseDispute records a payment-side dispute for a booking and emits
// DisputeRaised.
func (s *PaymentService) RaiseDispute(ctx context.Context, bookingID, raisedBy, reason string, evidenceURLs []string) (*models.Dispute, error) {
	bID, err := uuid.Parse(bookingID)
	if err != nil {
		return nil, fmt.Errorf("%w: booking_id", ErrInvalidArgument)
	}
	raiser, err := uuid.Parse(raisedBy)
	if err != nil {
		return nil, fmt.Errorf("%w: raised_by", ErrInvalidArgument)
	}
	intent, err := s.repo.GetLatestIntentByBooking(ctx, bID)
	if err != nil {
		return nil, err
	}
	if intent == nil {
		return nil, ErrNotFound
	}

	var saved *models.Dispute
	if err := s.repo.WithTx(ctx, func(tx *sqlx.Tx) error {
		d := &models.Dispute{
			PaymentIntentID: intent.ID,
			ServiceID:       intent.ServiceID,
			BookingID:       bID,
			RaisedBy:        raiser,
			Status:          models.DisputeStatusOpen,
			EvidenceURLs:    evidenceURLs,
		}
		setNullString(&d.Reason, reason)
		out, err := s.repo.CreateDisputeTx(ctx, tx, d)
		if err != nil {
			return err
		}
		saved = out
		return nil
	}); err != nil {
		return nil, err
	}

	s.emit(payment.InternalEvent{
		Type:               payment.EventDisputeRaised,
		PaymentIntentID:    intent.ID.String(),
		BookingID:          bID.String(),
		ServiceID:          nullUUIDString(intent.ServiceID),
		WorkflowInstanceID: nullUUIDString(intent.WorkflowInstanceID),
		Currency:           intent.Currency,
		FailureReason:      reason,
	})
	return saved, nil
}

// ResolveDispute resolves a dispute. In favor of the client => refund + dispute
// resolved_refund; otherwise => release + dispute resolved_release. Returns the
// updated dispute plus whichever of refund/payout was produced.
func (s *PaymentService) ResolveDispute(ctx context.Context, disputeID, resolvedBy, idempotencyKey string, inFavorOfClient bool) (*models.Dispute, *models.Refund, *models.Payout, error) {
	dID, err := uuid.Parse(disputeID)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("%w: dispute_id", ErrInvalidArgument)
	}
	resolver, err := uuid.Parse(resolvedBy)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("%w: resolved_by", ErrInvalidArgument)
	}
	if strings.TrimSpace(idempotencyKey) == "" {
		return nil, nil, nil, fmt.Errorf("%w: idempotency_key required", ErrInvalidArgument)
	}
	dispute, err := s.repo.GetDisputeByID(ctx, dID)
	if err != nil {
		return nil, nil, nil, err
	}
	if dispute == nil {
		return nil, nil, nil, ErrNotFound
	}
	intent, err := s.repo.GetIntentByID(ctx, dispute.PaymentIntentID)
	if err != nil {
		return nil, nil, nil, err
	}
	if intent == nil {
		return nil, nil, nil, ErrNotFound
	}

	var refund *models.Refund
	var payout *models.Payout
	if inFavorOfClient {
		refund, err = s.RefundPayment(ctx, intent.BookingID.String(), idempotencyKey, "dispute_resolved_refund", 0)
		if err != nil {
			return nil, nil, nil, err
		}
	} else {
		payout, err = s.ReleaseEscrow(ctx, intent.BookingID.String(), idempotencyKey, 0)
		if err != nil {
			return nil, nil, nil, err
		}
	}

	status := models.DisputeStatusResolvedRelease
	if inFavorOfClient {
		status = models.DisputeStatusResolvedRefund
	}
	if err := s.repo.WithTx(ctx, func(tx *sqlx.Tx) error {
		return s.repo.ResolveDisputeTx(ctx, tx, dID, status, resolver)
	}); err != nil {
		return nil, nil, nil, err
	}

	s.emit(payment.InternalEvent{
		Type:               payment.EventDisputeResolved,
		PaymentIntentID:    intent.ID.String(),
		BookingID:          intent.BookingID.String(),
		ServiceID:          nullUUIDString(intent.ServiceID),
		WorkflowInstanceID: nullUUIDString(intent.WorkflowInstanceID),
		Currency:           intent.Currency,
	})

	updated, err := s.repo.GetDisputeByID(ctx, dID)
	if err != nil {
		return nil, nil, nil, err
	}
	return updated, refund, payout, nil
}

// ListDisputesForReview returns disputes filtered by status (UNSPECIFIED = all).
func (s *PaymentService) ListDisputesForReview(ctx context.Context, status string, page, pageSize int) ([]*models.Dispute, int64, error) {
	page, pageSize = normalizePage(page, pageSize)
	return s.repo.ListDisputes(ctx, status, page, pageSize)
}

// ---------------------------------------------------------------------------
// Payout accounts
// ---------------------------------------------------------------------------

// CreatePayoutAccount creates (or returns) a mock payout account for a user in
// the onboarding state with a synthetic provider ref.
func (s *PaymentService) CreatePayoutAccount(ctx context.Context, userID string) (*models.ProviderPayoutAccount, error) {
	uID, err := uuid.Parse(userID)
	if err != nil {
		return nil, fmt.Errorf("%w: user_id", ErrInvalidArgument)
	}
	acct := &models.ProviderPayoutAccount{
		UserID:         uID,
		InternalStatus: models.PayoutAccountStatusActive,
		Provider:       s.provider.Name(),
	}
	setNullString(&acct.ProviderAccountRef, "mock_acct_"+uID.String())
	return s.repo.UpsertPayoutAccount(ctx, acct)
}

// GetPayoutStatuses returns the payout-account internal_status for each user id,
// keyed by user id. Malformed ids are skipped; users without an account are
// absent (caller defaults absent to "none"). Batched for the admin console.
func (s *PaymentService) GetPayoutStatuses(ctx context.Context, userIDs []string) (map[string]string, error) {
	ids := make([]uuid.UUID, 0, len(userIDs))
	for _, raw := range userIDs {
		if id, err := uuid.Parse(raw); err == nil {
			ids = append(ids, id)
		}
	}
	return s.repo.GetPayoutStatusesByUsers(ctx, ids)
}

// GetPayoutAccount returns a user's payout account.
func (s *PaymentService) GetPayoutAccount(ctx context.Context, userID string) (*models.ProviderPayoutAccount, error) {
	uID, err := uuid.Parse(userID)
	if err != nil {
		return nil, fmt.Errorf("%w: user_id", ErrInvalidArgument)
	}
	acct, err := s.repo.GetPayoutAccount(ctx, uID)
	if err != nil {
		return nil, err
	}
	if acct == nil {
		return nil, ErrNotFound
	}
	return acct, nil
}

// SuspendPayoutAccount suspends a user's payout account.
func (s *PaymentService) SuspendPayoutAccount(ctx context.Context, userID string) (*models.ProviderPayoutAccount, error) {
	uID, err := uuid.Parse(userID)
	if err != nil {
		return nil, fmt.Errorf("%w: user_id", ErrInvalidArgument)
	}
	acct, err := s.repo.SetPayoutAccountStatus(ctx, uID, models.PayoutAccountStatusSuspended)
	if err != nil {
		return nil, err
	}
	if acct == nil {
		return nil, ErrNotFound
	}
	return acct, nil
}

// ---------------------------------------------------------------------------
// Admin reads + payout retry + simulate-settle
// ---------------------------------------------------------------------------

// ListPaymentsForReview returns intents for the admin console.
func (s *PaymentService) ListPaymentsForReview(ctx context.Context, query, status string, page, pageSize int) ([]*models.PaymentIntent, int64, error) {
	page, pageSize = normalizePage(page, pageSize)
	return s.repo.ListIntentsForReview(ctx, query, status, page, pageSize)
}

// PaymentDetail bundles an intent with its escrow / payouts / refunds / ledger.
type PaymentDetail struct {
	Intent  *models.PaymentIntent
	Escrow  *models.EscrowHold
	Payouts []*models.Payout
	Refunds []*models.Refund
	Ledger  []*models.LedgerEntry
}

// GetPaymentDetailForReview returns the full detail bundle for the admin console.
func (s *PaymentService) GetPaymentDetailForReview(ctx context.Context, paymentID string) (*PaymentDetail, error) {
	id, err := uuid.Parse(paymentID)
	if err != nil {
		return nil, fmt.Errorf("%w: payment_id", ErrInvalidArgument)
	}
	intent, err := s.repo.GetIntentByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if intent == nil {
		return nil, ErrNotFound
	}
	escrow, err := s.repo.GetEscrowByIntent(ctx, id)
	if err != nil {
		return nil, err
	}
	payouts, err := s.repo.ListPayoutsByIntent(ctx, id)
	if err != nil {
		return nil, err
	}
	refunds, err := s.repo.ListRefundsByIntent(ctx, id)
	if err != nil {
		return nil, err
	}
	ledger, err := s.repo.ListLedgerByIntent(ctx, id)
	if err != nil {
		return nil, err
	}
	return &PaymentDetail{Intent: intent, Escrow: escrow, Payouts: payouts, Refunds: refunds, Ledger: ledger}, nil
}

// RetryPayout re-attempts a released-but-not-paid payout (settles it on the mock)
// and marks it paid_out.
func (s *PaymentService) RetryPayout(ctx context.Context, payoutID, idempotencyKey string) (*models.Payout, error) {
	pID, err := uuid.Parse(payoutID)
	if err != nil {
		return nil, fmt.Errorf("%w: payout_id", ErrInvalidArgument)
	}
	po, err := s.repo.GetPayoutByID(ctx, pID)
	if err != nil {
		return nil, err
	}
	if po == nil {
		return nil, ErrNotFound
	}
	if po.InternalStatus == models.PayoutStatusPaidOut {
		return po, nil // idempotent
	}
	intent, err := s.repo.GetIntentByID(ctx, po.PaymentIntentID)
	if err != nil {
		return nil, err
	}

	transferID := po.ProviderTransferID.String
	if mock, ok := s.provider.(*payment.MockPaymentProvider); ok {
		withEmit := s.mockWithEvents(mock, intent)
		withEmit.SettlePayout(ctx, transferID, po.GrossMinor, po.NetMinor, po.PlatformFeeMinor)
	}

	if err := s.repo.WithTx(ctx, func(tx *sqlx.Tx) error {
		if err := s.repo.MarkPayoutStatusTx(ctx, tx, po.ID, models.PayoutStatusPaidOut, transferID, "", true); err != nil {
			return err
		}
		if intent != nil {
			return s.repo.UpdateIntentStatusTx(ctx, tx, intent.ID, string(payment.StatusPaidOut), "", "", "")
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return s.repo.GetPayoutByID(ctx, po.ID)
}

// SimulateSettle settles a released-but-deferred payout (mock-only). It rejects
// any non-mock provider.
func (s *PaymentService) SimulateSettle(ctx context.Context, paymentID string) (*models.PaymentIntent, error) {
	if s.provider.Name() != "mock" {
		return nil, fmt.Errorf("%w: SimulateSettle is mock-only (provider=%s)", ErrInvalidArgument, s.provider.Name())
	}
	id, err := uuid.Parse(paymentID)
	if err != nil {
		return nil, fmt.Errorf("%w: payment_id", ErrInvalidArgument)
	}
	intent, err := s.repo.GetIntentByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if intent == nil {
		return nil, ErrNotFound
	}
	if intent.InternalStatus == string(payment.StatusPaidOut) {
		return intent, nil // already settled
	}
	if intent.InternalStatus != string(payment.StatusReleased) {
		return nil, fmt.Errorf("%w: cannot settle from status %q", ErrInvalidArgument, intent.InternalStatus)
	}
	payouts, err := s.repo.ListPayoutsByIntent(ctx, intent.ID)
	if err != nil {
		return nil, err
	}
	if len(payouts) == 0 {
		return nil, fmt.Errorf("%w: no payout to settle", ErrInvalidArgument)
	}
	po := payouts[0]
	if _, err := s.RetryPayout(ctx, po.ID.String(), "settle:"+po.ID.String()); err != nil {
		return nil, err
	}
	return s.repo.GetIntentByID(ctx, intent.ID)
}

// HandleWebhook is the public (Stage D) PSP webhook entry. Under mock it is a
// no-op; a real adapter translates + emits the same InternalEvents.
func (s *PaymentService) HandleWebhook(ctx context.Context, provider, signature string, body []byte) (int32, error) {
	events, err := s.provider.HandleWebhook(ctx, payment.WebhookEnvelope{
		Signature: signature,
		Body:      body,
	})
	if err != nil {
		return 0, err
	}
	for _, e := range events {
		s.emit(e)
	}
	return int32(len(events)), nil
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

// providerWithEvents returns the provider bound to an emit func that enriches
// each emitted event with this intent's identifiers (booking/service). For
// the mock that means re-wrapping it; for any other provider it returns the
// provider unchanged (events flow via HandleWebhook there).
func (s *PaymentService) providerWithEvents(intent *models.PaymentIntent) payment.PaymentProvider {
	if mock, ok := s.provider.(*payment.MockPaymentProvider); ok {
		return s.mockWithEvents(mock, intent)
	}
	return s.provider
}

func (s *PaymentService) mockWithEvents(mock *payment.MockPaymentProvider, intent *models.PaymentIntent) *payment.MockPaymentProvider {
	enrich := func(e payment.InternalEvent) {
		if intent != nil {
			e.PaymentIntentID = intent.ID.String()
			e.BookingID = intent.BookingID.String()
			e.ServiceID = nullUUIDString(intent.ServiceID)
			e.WorkflowInstanceID = nullUUIDString(intent.WorkflowInstanceID)
			if e.Currency == "" {
				e.Currency = intent.Currency
			}
		}
		s.emit(e)
	}
	return payment.NewMockPaymentProvider(payment.MockConfig{
		Mode:        mock.Mode(),
		Currency:    s.cfg.Currency,
		SettleDelay: mock.SettleDelay(),
		Emit:        enrich,
	})
}

func (s *PaymentService) checkoutURLFor(intent *models.PaymentIntent) string {
	if intent.ProviderOrderID.Valid {
		return fmt.Sprintf("vihi://mock-checkout/%s", intent.ProviderOrderID.String)
	}
	return ""
}

// nullUUIDString returns the UUID string or "" for an invalid NullUUID.
func nullUUIDString(u uuid.NullUUID) string {
	if !u.Valid {
		return ""
	}
	return u.UUID.String()
}

func parseNullUUID(s string) uuid.NullUUID {
	s = strings.TrimSpace(s)
	if s == "" {
		return uuid.NullUUID{}
	}
	id, err := uuid.Parse(s)
	if err != nil {
		return uuid.NullUUID{}
	}
	return uuid.NullUUID{UUID: id, Valid: true}
}

// setNullString sets a sql.NullString from a plain string (empty => NULL).
func setNullString(dst *sql.NullString, v string) {
	v = strings.TrimSpace(v)
	if v == "" {
		*dst = sql.NullString{}
		return
	}
	*dst = sql.NullString{String: v, Valid: true}
}

func normalizePage(page, pageSize int) (int, int) {
	if page <= 0 {
		page = 1
	}
	if pageSize <= 0 || pageSize > 100 {
		pageSize = 20
	}
	return page, pageSize
}
