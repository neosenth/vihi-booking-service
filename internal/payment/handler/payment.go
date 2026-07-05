// Package handler implements the Connect handlers for vihi-payment-service,
// delegating to internal/service. PaymentService is public (gateway-routed);
// InternalPaymentService (in payment_internal.go) is machine-only.
package handler

import (
	"context"
	"errors"

	"connectrpc.com/connect"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/payment/service"
	paymentv1 "git.xsenth.com/neosenth/vihi-gen-go/payment/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/payment/v1/paymentv1connect"
)

// Service names for gRPC reflection.
const (
	PaymentServiceName         = paymentv1connect.PaymentServiceName
	InternalPaymentServiceName = paymentv1connect.InternalPaymentServiceName
)

// Handler constructors matching the generated connect handlers.
var (
	NewPaymentServiceHandler         = paymentv1connect.NewPaymentServiceHandler
	NewInternalPaymentServiceHandler = paymentv1connect.NewInternalPaymentServiceHandler
)

// PaymentHandler implements paymentv1connect.PaymentServiceHandler.
type PaymentHandler struct {
	svc *service.PaymentService
}

// NewPaymentHandler constructs a PaymentHandler.
func NewPaymentHandler(svc *service.PaymentService) *PaymentHandler {
	return &PaymentHandler{svc: svc}
}

var _ paymentv1connect.PaymentServiceHandler = (*PaymentHandler)(nil)

// GetPayment returns a payment intent by id.
func (h *PaymentHandler) GetPayment(ctx context.Context, req *connect.Request[paymentv1.GetPaymentRequest]) (*connect.Response[paymentv1.GetPaymentResponse], error) {
	intent, err := h.svc.GetPayment(ctx, req.Msg.GetPaymentId())
	if err != nil {
		return nil, toConnectErr(err)
	}
	return connect.NewResponse(&paymentv1.GetPaymentResponse{Payment: intentToProto(intent)}), nil
}

// GetPaymentStatus returns the latest payment status for a booking.
func (h *PaymentHandler) GetPaymentStatus(ctx context.Context, req *connect.Request[paymentv1.GetPaymentStatusRequest]) (*connect.Response[paymentv1.GetPaymentStatusResponse], error) {
	intent, err := h.svc.GetPaymentStatusForBooking(ctx, req.Msg.GetBookingId())
	if err != nil {
		return nil, toConnectErr(err)
	}
	return connect.NewResponse(&paymentv1.GetPaymentStatusResponse{
		Status:  intentToProto(intent).GetStatus(),
		Payment: intentToProto(intent),
	}), nil
}

// ListPaymentsForBooking returns all payments for a booking.
func (h *PaymentHandler) ListPaymentsForBooking(ctx context.Context, req *connect.Request[paymentv1.ListPaymentsForBookingRequest]) (*connect.Response[paymentv1.ListPaymentsForBookingResponse], error) {
	intents, err := h.svc.ListPaymentsForBooking(ctx, req.Msg.GetBookingId())
	if err != nil {
		return nil, toConnectErr(err)
	}
	out := make([]*paymentv1.Payment, 0, len(intents))
	for _, in := range intents {
		out = append(out, intentToProto(in))
	}
	return connect.NewResponse(&paymentv1.ListPaymentsForBookingResponse{
		Payments:   out,
		Pagination: pageResponse(int32(len(out))),
	}), nil
}

// HandleWebhook is the public signature-verified PSP webhook entry (Stage D;
// no-op under mock).
func (h *PaymentHandler) HandleWebhook(ctx context.Context, req *connect.Request[paymentv1.HandleWebhookRequest]) (*connect.Response[paymentv1.HandleWebhookResponse], error) {
	n, err := h.svc.HandleWebhook(ctx, req.Msg.GetProvider(), req.Msg.GetSignature(), req.Msg.GetBody())
	if err != nil {
		return nil, toConnectErr(err)
	}
	return connect.NewResponse(&paymentv1.HandleWebhookResponse{EventsProcessed: n}), nil
}

// toConnectErr maps domain errors to Connect codes.
func toConnectErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, service.ErrNotFound):
		return connect.NewError(connect.CodeNotFound, err)
	case errors.Is(err, service.ErrInvalidArgument):
		return connect.NewError(connect.CodeInvalidArgument, err)
	default:
		return connect.NewError(connect.CodeInternal, err)
	}
}
