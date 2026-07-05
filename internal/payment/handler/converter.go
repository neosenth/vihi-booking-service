package handler

import (
	"database/sql"

	"git.xsenth.com/neosenth/vihi-booking-service/internal/payment/models"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	paymentv1 "git.xsenth.com/neosenth/vihi-gen-go/payment/v1"
	"github.com/google/uuid"
)

// pageResponse builds a single-page PaginationResponse for the given item count.
// (The repository returns full result sets for these admin/booking lists.)
func pageResponse(count int32) *commonv1.PaginationResponse {
	return &commonv1.PaginationResponse{
		Page:        1,
		PageSize:    count,
		TotalPages:  1,
		TotalItems:  int64(count),
		HasNext:     false,
		HasPrevious: false,
	}
}

// pageResponseFull builds a PaginationResponse from explicit page metadata.
func pageResponseFull(page, pageSize int, total int64) *commonv1.PaginationResponse {
	if pageSize <= 0 {
		pageSize = 20
	}
	if page <= 0 {
		page = 1
	}
	totalPages := int32((total + int64(pageSize) - 1) / int64(pageSize))
	if totalPages < 1 {
		totalPages = 1
	}
	return &commonv1.PaginationResponse{
		Page:        int32(page),
		PageSize:    int32(pageSize),
		TotalPages:  totalPages,
		TotalItems:  total,
		HasNext:     int64(page)*int64(pageSize) < total,
		HasPrevious: page > 1,
	}
}

// internalStatusToProto maps the internal_status string to the proto enum.
func internalStatusToProto(s string) paymentv1.InternalPaymentStatus {
	switch s {
	case "created":
		return paymentv1.InternalPaymentStatus_INTERNAL_PAYMENT_STATUS_CREATED
	case "authorized":
		return paymentv1.InternalPaymentStatus_INTERNAL_PAYMENT_STATUS_AUTHORIZED
	case "held":
		return paymentv1.InternalPaymentStatus_INTERNAL_PAYMENT_STATUS_HELD
	case "released":
		return paymentv1.InternalPaymentStatus_INTERNAL_PAYMENT_STATUS_RELEASED
	case "paid_out":
		return paymentv1.InternalPaymentStatus_INTERNAL_PAYMENT_STATUS_PAID_OUT
	case "refunded":
		return paymentv1.InternalPaymentStatus_INTERNAL_PAYMENT_STATUS_REFUNDED
	case "failed":
		return paymentv1.InternalPaymentStatus_INTERNAL_PAYMENT_STATUS_FAILED
	default:
		return paymentv1.InternalPaymentStatus_INTERNAL_PAYMENT_STATUS_UNSPECIFIED
	}
}

// internalStatusFromProto maps the proto status enum to the internal_status
// string (empty for UNSPECIFIED — used as "no filter").
func internalStatusFromProto(s paymentv1.InternalPaymentStatus) string {
	switch s {
	case paymentv1.InternalPaymentStatus_INTERNAL_PAYMENT_STATUS_CREATED:
		return "created"
	case paymentv1.InternalPaymentStatus_INTERNAL_PAYMENT_STATUS_AUTHORIZED:
		return "authorized"
	case paymentv1.InternalPaymentStatus_INTERNAL_PAYMENT_STATUS_HELD:
		return "held"
	case paymentv1.InternalPaymentStatus_INTERNAL_PAYMENT_STATUS_RELEASED:
		return "released"
	case paymentv1.InternalPaymentStatus_INTERNAL_PAYMENT_STATUS_PAID_OUT:
		return "paid_out"
	case paymentv1.InternalPaymentStatus_INTERNAL_PAYMENT_STATUS_REFUNDED:
		return "refunded"
	case paymentv1.InternalPaymentStatus_INTERNAL_PAYMENT_STATUS_FAILED:
		return "failed"
	default:
		return ""
	}
}

func paymentTypeToProto(t string) paymentv1.PaymentType {
	switch t {
	case "advance":
		return paymentv1.PaymentType_PAYMENT_TYPE_ADVANCE
	case "escrow":
		return paymentv1.PaymentType_PAYMENT_TYPE_ESCROW
	case "final":
		return paymentv1.PaymentType_PAYMENT_TYPE_FINAL
	case "refund":
		return paymentv1.PaymentType_PAYMENT_TYPE_REFUND
	case "payout":
		return paymentv1.PaymentType_PAYMENT_TYPE_PAYOUT
	default:
		return paymentv1.PaymentType_PAYMENT_TYPE_UNSPECIFIED
	}
}

func payoutAccountStatusToProto(s string) paymentv1.PayoutAccountStatus {
	switch s {
	case "none":
		return paymentv1.PayoutAccountStatus_PAYOUT_ACCOUNT_STATUS_NONE
	case "onboarding":
		return paymentv1.PayoutAccountStatus_PAYOUT_ACCOUNT_STATUS_ONBOARDING
	case "active":
		return paymentv1.PayoutAccountStatus_PAYOUT_ACCOUNT_STATUS_ACTIVE
	case "suspended":
		return paymentv1.PayoutAccountStatus_PAYOUT_ACCOUNT_STATUS_SUSPENDED
	default:
		return paymentv1.PayoutAccountStatus_PAYOUT_ACCOUNT_STATUS_UNSPECIFIED
	}
}

func disputeStatusToProto(s string) paymentv1.DisputeStatus {
	switch s {
	case "open":
		return paymentv1.DisputeStatus_DISPUTE_STATUS_OPEN
	case "resolved_refund":
		return paymentv1.DisputeStatus_DISPUTE_STATUS_RESOLVED_REFUND
	case "resolved_release":
		return paymentv1.DisputeStatus_DISPUTE_STATUS_RESOLVED_RELEASE
	case "closed":
		return paymentv1.DisputeStatus_DISPUTE_STATUS_CLOSED
	default:
		return paymentv1.DisputeStatus_DISPUTE_STATUS_UNSPECIFIED
	}
}

func disputeStatusFromProto(s paymentv1.DisputeStatus) string {
	switch s {
	case paymentv1.DisputeStatus_DISPUTE_STATUS_OPEN:
		return "open"
	case paymentv1.DisputeStatus_DISPUTE_STATUS_RESOLVED_REFUND:
		return "resolved_refund"
	case paymentv1.DisputeStatus_DISPUTE_STATUS_RESOLVED_RELEASE:
		return "resolved_release"
	case paymentv1.DisputeStatus_DISPUTE_STATUS_CLOSED:
		return "closed"
	default:
		return ""
	}
}

func intentToProto(p *models.PaymentIntent) *paymentv1.Payment {
	if p == nil {
		return nil
	}
	return &paymentv1.Payment{
		Id:                p.ID.String(),
		BookingId:         p.BookingID.String(),
		ServiceId:         nullUUIDString(p.ServiceID),
		PayerId:           p.PayerID.String(),
		PayeeId:           p.PayeeID.String(),
		AmountMinor:       p.AmountMinor,
		Currency:          p.Currency,
		Type:              paymentTypeToProto(p.PaymentType),
		Status:            internalStatusToProto(p.InternalStatus),
		Provider:          p.Provider,
		ProviderOrderId:   p.ProviderOrderID.String,
		ProviderPaymentId: p.ProviderPaymentID.String,
		PlatformFeeMinor:  p.PlatformFeeMinor,
		IdempotencyKey:    p.IdempotencyKey,
		CreatedAt:         p.CreatedAt.Unix(),
		UpdatedAt:         p.UpdatedAt.Unix(),
	}
}

func escrowToProto(h *models.EscrowHold) *paymentv1.EscrowHold {
	if h == nil {
		return nil
	}
	return &paymentv1.EscrowHold{
		Id:               h.ID.String(),
		PaymentId:        h.PaymentIntentID.String(),
		AmountMinor:      h.AmountMinor,
		Currency:         h.Currency,
		Status:           internalStatusToProto(escrowStatusToInternal(h.InternalStatus)),
		ProviderEscrowId: h.ProviderEscrowID.String,
		HeldAt:           h.HeldAt.Unix(),
		ReleasedAt:       nullTimeUnix(h.ReleasedAt),
	}
}

// escrowStatusToInternal maps the escrow-hold status vocab onto the payment
// internal status enum for proto display.
func escrowStatusToInternal(s string) string {
	switch s {
	case models.EscrowStatusHeld:
		return "held"
	case models.EscrowStatusReleased:
		return "released"
	case models.EscrowStatusRefunded:
		return "refunded"
	default:
		return ""
	}
}

func payoutToProto(p *models.Payout) *paymentv1.Payout {
	if p == nil {
		return nil
	}
	return &paymentv1.Payout{
		Id:                 p.ID.String(),
		PaymentId:          p.PaymentIntentID.String(),
		PayeeId:            p.PayeeID.String(),
		GrossMinor:         p.GrossMinor,
		PlatformFeeMinor:   p.PlatformFeeMinor,
		NetMinor:           p.NetMinor,
		Currency:           p.Currency,
		Status:             internalStatusToProto(payoutStatusToInternal(p.InternalStatus)),
		ProviderTransferId: p.ProviderTransferID.String,
		CreatedAt:          p.CreatedAt.Unix(),
		PaidOutAt:          nullTimeUnix(p.PaidOutAt),
	}
}

func payoutStatusToInternal(s string) string {
	switch s {
	case models.PayoutStatusReleased:
		return "released"
	case models.PayoutStatusPaidOut:
		return "paid_out"
	case models.PayoutStatusFailed:
		return "failed"
	default:
		return ""
	}
}

func refundToProto(r *models.Refund) *paymentv1.Refund {
	if r == nil {
		return nil
	}
	return &paymentv1.Refund{
		Id:               r.ID.String(),
		PaymentId:        r.PaymentIntentID.String(),
		AmountMinor:      r.AmountMinor,
		Currency:         r.Currency,
		Status:           internalStatusToProto(refundStatusToInternal(r.InternalStatus)),
		ProviderRefundId: r.ProviderRefundID.String,
		Reason:           r.Reason.String,
		CreatedAt:        r.CreatedAt.Unix(),
	}
}

func refundStatusToInternal(s string) string {
	switch s {
	case models.RefundStatusRefunded:
		return "refunded"
	case models.RefundStatusFailed:
		return "failed"
	default:
		return ""
	}
}

func ledgerToProto(e *models.LedgerEntry) *paymentv1.LedgerEntry {
	if e == nil {
		return nil
	}
	return &paymentv1.LedgerEntry{
		Id:          e.ID.String(),
		TxnGroup:    e.TxnGroup.String(),
		PaymentId:   e.PaymentIntentID.String(),
		Account:     e.Account,
		Direction:   e.Direction,
		AmountMinor: e.AmountMinor,
		Currency:    e.Currency,
		EntryType:   e.EntryType,
		CreatedAt:   e.CreatedAt.Unix(),
	}
}

func payoutAccountToProto(a *models.ProviderPayoutAccount) *paymentv1.ProviderPayoutAccount {
	if a == nil {
		return nil
	}
	return &paymentv1.ProviderPayoutAccount{
		Id:                 a.ID.String(),
		UserId:             a.UserID.String(),
		Status:             payoutAccountStatusToProto(a.InternalStatus),
		Provider:           a.Provider,
		ProviderAccountRef: a.ProviderAccountRef.String,
		CreatedAt:          a.CreatedAt.Unix(),
		UpdatedAt:          a.UpdatedAt.Unix(),
	}
}

func disputeToProto(d *models.Dispute) *paymentv1.Dispute {
	if d == nil {
		return nil
	}
	return &paymentv1.Dispute{
		Id:           d.ID.String(),
		PaymentId:    d.PaymentIntentID.String(),
		ServiceId:    nullUUIDString(d.ServiceID),
		BookingId:    d.BookingID.String(),
		RaisedBy:     d.RaisedBy.String(),
		Status:       disputeStatusToProto(d.Status),
		Reason:       d.Reason.String,
		EvidenceUrls: []string(d.EvidenceURLs),
		ResolvedBy:   nullUUIDString(d.ResolvedBy),
		CreatedAt:    d.CreatedAt.Unix(),
		ResolvedAt:   nullTimeUnix(d.ResolvedAt),
	}
}

func nullUUIDString(u uuid.NullUUID) string {
	if !u.Valid {
		return ""
	}
	return u.UUID.String()
}

func nullTimeUnix(t sql.NullTime) int64 {
	if !t.Valid {
		return 0
	}
	return t.Time.Unix()
}
