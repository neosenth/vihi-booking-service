package handler

import (
	"context"

	"connectrpc.com/connect"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/payment/models"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/payment/service"
	paymentv1 "git.xsenth.com/neosenth/vihi-gen-go/payment/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/payment/v1/paymentv1connect"
)

// InternalPaymentHandler implements paymentv1connect.InternalPaymentServiceHandler.
type InternalPaymentHandler struct {
	svc *service.PaymentService
}

// NewInternalPaymentHandler constructs an InternalPaymentHandler.
func NewInternalPaymentHandler(svc *service.PaymentService) *InternalPaymentHandler {
	return &InternalPaymentHandler{svc: svc}
}

var _ paymentv1connect.InternalPaymentServiceHandler = (*InternalPaymentHandler)(nil)

// CreateAdvanceIntent creates the advance (service + fee) intent and returns the
// intent + server-hosted checkout handle.
func (h *InternalPaymentHandler) CreateAdvanceIntent(ctx context.Context, req *connect.Request[paymentv1.CreateAdvanceIntentRequest]) (*connect.Response[paymentv1.CreateAdvanceIntentResponse], error) {
	m := req.Msg
	intent, checkout, err := h.svc.CreateAdvanceIntent(ctx, service.CreateAdvanceParams{
		IdempotencyKey:     m.GetIdempotencyKey(),
		BookingID:          m.GetBookingId(),
		PayerID:            m.GetPayerId(),
		PayeeID:            m.GetPayeeId(),
		ServiceAmountMinor: m.GetServiceAmountMinor(),
		PlatformFeeMinor:   m.GetPlatformFeeMinor(),
		Currency:           m.GetCurrency(),
		PayoutAccountRef:   m.GetPayoutAccountRef(),
	})
	if err != nil {
		return nil, toConnectErr(err)
	}
	return connect.NewResponse(&paymentv1.CreateAdvanceIntentResponse{
		Payment:        intentToProto(intent),
		CheckoutHandle: checkout,
	}), nil
}

// ConfirmEscrow confirms/captures an authorized intent (holds funds).
func (h *InternalPaymentHandler) ConfirmEscrow(ctx context.Context, req *connect.Request[paymentv1.ConfirmEscrowRequest]) (*connect.Response[paymentv1.ConfirmEscrowResponse], error) {
	m := req.Msg
	intent, err := h.svc.ConfirmEscrow(ctx, m.GetPaymentId(), m.GetCheckoutReturnToken(), m.GetIdempotencyKey())
	if err != nil {
		return nil, toConnectErr(err)
	}
	return connect.NewResponse(&paymentv1.ConfirmEscrowResponse{Payment: intentToProto(intent)}), nil
}

// ReleaseEscrow releases the held escrow on completion (net->pro, fee->platform).
func (h *InternalPaymentHandler) ReleaseEscrow(ctx context.Context, req *connect.Request[paymentv1.ReleaseEscrowRequest]) (*connect.Response[paymentv1.ReleaseEscrowResponse], error) {
	m := req.Msg
	payout, err := h.svc.ReleaseEscrow(ctx, m.GetBookingId(), m.GetIdempotencyKey(), m.GetPlatformFeeMinor())
	if err != nil {
		return nil, toConnectErr(err)
	}
	return connect.NewResponse(&paymentv1.ReleaseEscrowResponse{Payout: payoutToProto(payout)}), nil
}

// RefundPayment refunds the advance for a booking.
func (h *InternalPaymentHandler) RefundPayment(ctx context.Context, req *connect.Request[paymentv1.RefundPaymentRequest]) (*connect.Response[paymentv1.RefundPaymentResponse], error) {
	m := req.Msg
	refund, err := h.svc.RefundPayment(ctx, m.GetBookingId(), m.GetIdempotencyKey(), m.GetReason(), m.GetAmountMinor())
	if err != nil {
		return nil, toConnectErr(err)
	}
	return connect.NewResponse(&paymentv1.RefundPaymentResponse{Refund: refundToProto(refund)}), nil
}

// RaiseDispute records a payment-side dispute.
func (h *InternalPaymentHandler) RaiseDispute(ctx context.Context, req *connect.Request[paymentv1.RaiseDisputeRequest]) (*connect.Response[paymentv1.RaiseDisputeResponse], error) {
	m := req.Msg
	dispute, err := h.svc.RaiseDispute(ctx, m.GetBookingId(), m.GetRaisedBy(), m.GetReason(), m.GetEvidenceUrls())
	if err != nil {
		return nil, toConnectErr(err)
	}
	return connect.NewResponse(&paymentv1.RaiseDisputeResponse{Dispute: disputeToProto(dispute)}), nil
}

// ResolveDispute resolves a dispute (refund or release) and returns the result.
func (h *InternalPaymentHandler) ResolveDispute(ctx context.Context, req *connect.Request[paymentv1.ResolveDisputeRequest]) (*connect.Response[paymentv1.ResolveDisputeResponse], error) {
	m := req.Msg
	dispute, refund, payout, err := h.svc.ResolveDispute(ctx, m.GetDisputeId(), m.GetResolvedBy(), m.GetIdempotencyKey(), m.GetResolveInFavorOfClient())
	if err != nil {
		return nil, toConnectErr(err)
	}
	return connect.NewResponse(&paymentv1.ResolveDisputeResponse{
		Dispute: disputeToProto(dispute),
		Refund:  refundToProto(refund),
		Payout:  payoutToProto(payout),
	}), nil
}

// CreatePayoutAccount creates a mock payout account for a provider.
func (h *InternalPaymentHandler) CreatePayoutAccount(ctx context.Context, req *connect.Request[paymentv1.CreatePayoutAccountRequest]) (*connect.Response[paymentv1.CreatePayoutAccountResponse], error) {
	acct, err := h.svc.CreatePayoutAccount(ctx, req.Msg.GetUserId())
	if err != nil {
		return nil, toConnectErr(err)
	}
	return connect.NewResponse(&paymentv1.CreatePayoutAccountResponse{Account: payoutAccountToProto(acct)}), nil
}

// GetPayoutAccount returns a provider's payout account.
func (h *InternalPaymentHandler) GetPayoutAccount(ctx context.Context, req *connect.Request[paymentv1.GetPayoutAccountRequest]) (*connect.Response[paymentv1.GetPayoutAccountResponse], error) {
	acct, err := h.svc.GetPayoutAccount(ctx, req.Msg.GetUserId())
	if err != nil {
		return nil, toConnectErr(err)
	}
	return connect.NewResponse(&paymentv1.GetPayoutAccountResponse{Account: payoutAccountToProto(acct)}), nil
}

// GetPayoutAccountStatuses returns each user's payout status (NONE when no
// account exists) for the admin console. Batched to avoid N+1.
func (h *InternalPaymentHandler) GetPayoutAccountStatuses(ctx context.Context, req *connect.Request[paymentv1.GetPayoutAccountStatusesRequest]) (*connect.Response[paymentv1.GetPayoutAccountStatusesResponse], error) {
	statuses, err := h.svc.GetPayoutStatuses(ctx, req.Msg.GetUserIds())
	if err != nil {
		return nil, toConnectErr(err)
	}
	entries := make([]*paymentv1.PayoutAccountStatusEntry, 0, len(req.Msg.GetUserIds()))
	for _, id := range req.Msg.GetUserIds() {
		status := statuses[id]
		if status == "" {
			status = models.PayoutAccountStatusNone
		}
		entries = append(entries, &paymentv1.PayoutAccountStatusEntry{
			UserId: id,
			Status: payoutAccountStatusToProto(status),
		})
	}
	return connect.NewResponse(&paymentv1.GetPayoutAccountStatusesResponse{Accounts: entries}), nil
}

// SuspendPayoutAccount suspends a provider's payout account.
func (h *InternalPaymentHandler) SuspendPayoutAccount(ctx context.Context, req *connect.Request[paymentv1.SuspendPayoutAccountRequest]) (*connect.Response[paymentv1.SuspendPayoutAccountResponse], error) {
	acct, err := h.svc.SuspendPayoutAccount(ctx, req.Msg.GetUserId())
	if err != nil {
		return nil, toConnectErr(err)
	}
	return connect.NewResponse(&paymentv1.SuspendPayoutAccountResponse{Account: payoutAccountToProto(acct)}), nil
}

// ListPaymentsForReview returns intents for the admin console.
func (h *InternalPaymentHandler) ListPaymentsForReview(ctx context.Context, req *connect.Request[paymentv1.ListPaymentsForReviewRequest]) (*connect.Response[paymentv1.ListPaymentsForReviewResponse], error) {
	m := req.Msg
	page, pageSize := pageFromProto(m.GetPagination())
	intents, total, err := h.svc.ListPaymentsForReview(ctx, m.GetQuery(), internalStatusFromProto(m.GetStatusFilter()), page, pageSize)
	if err != nil {
		return nil, toConnectErr(err)
	}
	out := make([]*paymentv1.Payment, 0, len(intents))
	for _, in := range intents {
		out = append(out, intentToProto(in))
	}
	return connect.NewResponse(&paymentv1.ListPaymentsForReviewResponse{
		Payments:   out,
		Pagination: pageResponseFull(page, pageSize, total),
	}), nil
}

// GetPaymentDetailForReview returns the full payment detail (with ledger).
func (h *InternalPaymentHandler) GetPaymentDetailForReview(ctx context.Context, req *connect.Request[paymentv1.GetPaymentDetailForReviewRequest]) (*connect.Response[paymentv1.GetPaymentDetailForReviewResponse], error) {
	detail, err := h.svc.GetPaymentDetailForReview(ctx, req.Msg.GetPaymentId())
	if err != nil {
		return nil, toConnectErr(err)
	}
	payouts := make([]*paymentv1.Payout, 0, len(detail.Payouts))
	for _, p := range detail.Payouts {
		payouts = append(payouts, payoutToProto(p))
	}
	refunds := make([]*paymentv1.Refund, 0, len(detail.Refunds))
	for _, r := range detail.Refunds {
		refunds = append(refunds, refundToProto(r))
	}
	ledger := make([]*paymentv1.LedgerEntry, 0, len(detail.Ledger))
	for _, e := range detail.Ledger {
		ledger = append(ledger, ledgerToProto(e))
	}
	return connect.NewResponse(&paymentv1.GetPaymentDetailForReviewResponse{
		Payment: intentToProto(detail.Intent),
		Escrow:  escrowToProto(detail.Escrow),
		Payouts: payouts,
		Refunds: refunds,
		Ledger:  ledger,
	}), nil
}

// ListDisputesForReview returns disputes for the admin console.
func (h *InternalPaymentHandler) ListDisputesForReview(ctx context.Context, req *connect.Request[paymentv1.ListDisputesForReviewRequest]) (*connect.Response[paymentv1.ListDisputesForReviewResponse], error) {
	m := req.Msg
	page, pageSize := pageFromProto(m.GetPagination())
	disputes, total, err := h.svc.ListDisputesForReview(ctx, disputeStatusFromProto(m.GetStatusFilter()), page, pageSize)
	if err != nil {
		return nil, toConnectErr(err)
	}
	out := make([]*paymentv1.Dispute, 0, len(disputes))
	for _, d := range disputes {
		out = append(out, disputeToProto(d))
	}
	return connect.NewResponse(&paymentv1.ListDisputesForReviewResponse{
		Disputes:   out,
		Pagination: pageResponseFull(page, pageSize, total),
	}), nil
}

// RetryPayout re-attempts a released-but-unpaid payout.
func (h *InternalPaymentHandler) RetryPayout(ctx context.Context, req *connect.Request[paymentv1.RetryPayoutRequest]) (*connect.Response[paymentv1.RetryPayoutResponse], error) {
	m := req.Msg
	payout, err := h.svc.RetryPayout(ctx, m.GetPayoutId(), m.GetIdempotencyKey())
	if err != nil {
		return nil, toConnectErr(err)
	}
	return connect.NewResponse(&paymentv1.RetryPayoutResponse{Payout: payoutToProto(payout)}), nil
}

// SimulateSettle settles a deferred payout (mock-only).
func (h *InternalPaymentHandler) SimulateSettle(ctx context.Context, req *connect.Request[paymentv1.SimulateSettleRequest]) (*connect.Response[paymentv1.SimulateSettleResponse], error) {
	intent, err := h.svc.SimulateSettle(ctx, req.Msg.GetPaymentId())
	if err != nil {
		return nil, toConnectErr(err)
	}
	return connect.NewResponse(&paymentv1.SimulateSettleResponse{Payment: intentToProto(intent)}), nil
}

func pageFromProto(p interface {
	GetPage() int32
	GetPageSize() int32
}) (int, int) {
	if p == nil {
		return 1, 20
	}
	return int(p.GetPage()), int(p.GetPageSize())
}
