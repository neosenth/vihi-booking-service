package client

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"
	paymentv1 "git.xsenth.com/neosenth/vihi-gen-go/payment/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/payment/v1/paymentv1connect"
)

const (
	paymentServiceNameHeader = "X-Service-Name"
	paymentServiceCallerName = "vihi-gig-service"
)

// PaymentClient wraps the InternalPaymentService for the gig->payment leg of the
// escrow saga. It mirrors VerificationClient: a thin Connect client over
// SERVICE_URL_PAYMENT, tagging requests with X-Service-Name. All amounts are
// minor units; refs are opaque; every mutating call carries an idempotency key.
type PaymentClient struct {
	client paymentv1connect.InternalPaymentServiceClient
}

func NewPaymentClient(baseURL string, timeout time.Duration) *PaymentClient {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}
	return &PaymentClient{
		client: paymentv1connect.NewInternalPaymentServiceClient(httpClient, strings.TrimRight(baseURL, "/")),
	}
}

// CreateAdvanceIntentRequest is the gig-side input to open an escrow advance.
type CreateAdvanceIntentRequest struct {
	IdempotencyKey     string
	BookingID          string
	GigID              string
	WorkflowInstanceID string
	PayerID            string
	PayeeID            string
	ServiceAmountMinor int64
	PlatformFeeMinor   int64
	Currency           string
	PayoutAccountRef   string
}

// CreateAdvanceIntentResult carries the opaque intent ref + the server-hosted
// checkout handle the client opens (never raw credentials).
type CreateAdvanceIntentResult struct {
	PaymentID      string
	ProviderRef    string
	Status         string
	CheckoutHandle string
}

func (c *PaymentClient) CreateAdvanceIntent(ctx context.Context, req CreateAdvanceIntentRequest) (*CreateAdvanceIntentResult, error) {
	if c == nil {
		return nil, fmt.Errorf("payment client is nil")
	}
	connectReq := connect.NewRequest(&paymentv1.CreateAdvanceIntentRequest{
		IdempotencyKey:     req.IdempotencyKey,
		BookingId:          req.BookingID,
		GigId:              req.GigID,
		WorkflowInstanceId: req.WorkflowInstanceID,
		PayerId:            req.PayerID,
		PayeeId:            req.PayeeID,
		ServiceAmountMinor: req.ServiceAmountMinor,
		PlatformFeeMinor:   req.PlatformFeeMinor,
		Currency:           req.Currency,
		PayoutAccountRef:   req.PayoutAccountRef,
	})
	connectReq.Header().Set(paymentServiceNameHeader, paymentServiceCallerName)
	resp, err := c.client.CreateAdvanceIntent(ctx, connectReq)
	if err != nil {
		return nil, fmt.Errorf("call payment create-advance-intent: %w", err)
	}
	payment := resp.Msg.GetPayment()
	return &CreateAdvanceIntentResult{
		PaymentID:      payment.GetId(),
		ProviderRef:    payment.GetProviderOrderId(),
		Status:         internalPaymentStatusToString(payment.GetStatus()),
		CheckoutHandle: resp.Msg.GetCheckoutHandle(),
	}, nil
}

// ConfirmEscrowRequest captures an authorized advance into escrow (HELD) after
// the client returns from the hosted checkout. PaymentID is the opaque advance
// intent ref; CheckoutReturnToken is the (opaque) token the PSP redirect handed
// back — the mock ignores it, a real adapter verifies it server-side.
type ConfirmEscrowRequest struct {
	IdempotencyKey      string
	PaymentID           string
	CheckoutReturnToken string
}

type ConfirmEscrowResult struct {
	PaymentID   string
	ProviderRef string
	Status      string
}

func (c *PaymentClient) ConfirmEscrow(ctx context.Context, req ConfirmEscrowRequest) (*ConfirmEscrowResult, error) {
	if c == nil {
		return nil, fmt.Errorf("payment client is nil")
	}
	connectReq := connect.NewRequest(&paymentv1.ConfirmEscrowRequest{
		IdempotencyKey:      req.IdempotencyKey,
		PaymentId:           req.PaymentID,
		CheckoutReturnToken: req.CheckoutReturnToken,
	})
	connectReq.Header().Set(paymentServiceNameHeader, paymentServiceCallerName)
	resp, err := c.client.ConfirmEscrow(ctx, connectReq)
	if err != nil {
		return nil, fmt.Errorf("call payment confirm-escrow: %w", err)
	}
	payment := resp.Msg.GetPayment()
	return &ConfirmEscrowResult{
		PaymentID:   payment.GetId(),
		ProviderRef: payment.GetProviderPaymentId(),
		Status:      internalPaymentStatusToString(payment.GetStatus()),
	}, nil
}

// ReleaseEscrowRequest releases held escrow to the pro on completion.
type ReleaseEscrowRequest struct {
	IdempotencyKey   string
	BookingID        string
	PlatformFeeMinor int64
}

type ReleaseEscrowResult struct {
	PayoutID    string
	ProviderRef string
	Status      string
}

func (c *PaymentClient) ReleaseEscrow(ctx context.Context, req ReleaseEscrowRequest) (*ReleaseEscrowResult, error) {
	if c == nil {
		return nil, fmt.Errorf("payment client is nil")
	}
	connectReq := connect.NewRequest(&paymentv1.ReleaseEscrowRequest{
		IdempotencyKey:   req.IdempotencyKey,
		BookingId:        req.BookingID,
		PlatformFeeMinor: req.PlatformFeeMinor,
	})
	connectReq.Header().Set(paymentServiceNameHeader, paymentServiceCallerName)
	resp, err := c.client.ReleaseEscrow(ctx, connectReq)
	if err != nil {
		return nil, fmt.Errorf("call payment release-escrow: %w", err)
	}
	payout := resp.Msg.GetPayout()
	return &ReleaseEscrowResult{
		PayoutID:    payout.GetId(),
		ProviderRef: payout.GetProviderTransferId(),
		Status:      internalPaymentStatusToString(payout.GetStatus()),
	}, nil
}

// RefundPaymentRequest refunds a (possibly held) advance.
type RefundPaymentRequest struct {
	IdempotencyKey string
	BookingID      string
	AmountMinor    int64 // 0 = full
	Reason         string
}

type RefundPaymentResult struct {
	RefundID    string
	ProviderRef string
	Status      string
}

func (c *PaymentClient) RefundPayment(ctx context.Context, req RefundPaymentRequest) (*RefundPaymentResult, error) {
	if c == nil {
		return nil, fmt.Errorf("payment client is nil")
	}
	connectReq := connect.NewRequest(&paymentv1.RefundPaymentRequest{
		IdempotencyKey: req.IdempotencyKey,
		BookingId:      req.BookingID,
		AmountMinor:    req.AmountMinor,
		Reason:         req.Reason,
	})
	connectReq.Header().Set(paymentServiceNameHeader, paymentServiceCallerName)
	resp, err := c.client.RefundPayment(ctx, connectReq)
	if err != nil {
		return nil, fmt.Errorf("call payment refund: %w", err)
	}
	refund := resp.Msg.GetRefund()
	return &RefundPaymentResult{
		RefundID:    refund.GetId(),
		ProviderRef: refund.GetProviderRefundId(),
		Status:      internalPaymentStatusToString(refund.GetStatus()),
	}, nil
}

// internalPaymentStatusToString maps the rail's internal status enum to the
// compact strings the gig side persists in escrow_status.
func internalPaymentStatusToString(status paymentv1.InternalPaymentStatus) string {
	switch status {
	case paymentv1.InternalPaymentStatus_INTERNAL_PAYMENT_STATUS_CREATED,
		paymentv1.InternalPaymentStatus_INTERNAL_PAYMENT_STATUS_AUTHORIZED:
		return "pending"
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
