package handler

import (
	"context"
	"errors"
	"strings"

	"connectrpc.com/connect"
	bookingv1 "git.xsenth.com/neosenth/vihi-gen-go/booking/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/booking/v1/bookingv1connect"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/service"
	"github.com/google/uuid"
)

// Service name + handler constructor for booking.v1.InternalBookingService
// (service-to-service: staff/admin escrow settlement). Auth is enforced by the
// X-Service-Name gate in the auth interceptor; these endpoints are not exposed
// to end-user tokens.
const InternalBookingServiceName = bookingv1connect.InternalBookingServiceName

var NewInternalBookingServiceHandler = bookingv1connect.NewInternalBookingServiceHandler

// InternalBookingHandler implements booking.v1.InternalBookingService over the
// BookingService (which owns the escrow-settlement + version-CAS discipline).
type InternalBookingHandler struct {
	bookings *service.BookingService
}

func NewInternalBookingHandler(bookings *service.BookingService) *InternalBookingHandler {
	return &InternalBookingHandler{bookings: bookings}
}

var _ bookingv1connect.InternalBookingServiceHandler = (*InternalBookingHandler)(nil)

func disputeResolutionFromProto(r bookingv1.DisputeResolution) (service.DisputeResolution, bool) {
	switch r {
	case bookingv1.DisputeResolution_DISPUTE_RESOLUTION_REFUND_CLIENT:
		return service.DisputeResolutionRefundClient, true
	case bookingv1.DisputeResolution_DISPUTE_RESOLUTION_RELEASE_PRO:
		return service.DisputeResolutionReleasePro, true
	default:
		return service.DisputeResolutionUnspecified, false
	}
}

// ResolveBookingDispute settles a disputed booking's escrow per the staff
// decision (refund the client or release to the pro) and returns the updated
// booking.
func (h *InternalBookingHandler) ResolveBookingDispute(ctx context.Context, req *connect.Request[bookingv1.ResolveBookingDisputeRequest]) (*connect.Response[bookingv1.ResolveBookingDisputeResponse], error) {
	bookingID, err := uuid.Parse(strings.TrimSpace(req.Msg.GetBookingId()))
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid booking_id"))
	}
	resolution, ok := disputeResolutionFromProto(req.Msg.GetResolution())
	if !ok {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("resolution must be REFUND_CLIENT or RELEASE_PRO"))
	}
	booking, err := h.bookings.ResolveDispute(ctx, bookingID, resolution, strings.TrimSpace(req.Msg.GetNote()))
	if err != nil {
		return nil, bookingError(err)
	}
	return connect.NewResponse(&bookingv1.ResolveBookingDisputeResponse{
		Booking: toProtoBooking(booking, uuid.Nil),
	}), nil
}

// CancelInFlightBookingsForStaff bulk-cancels all non-terminal bookings,
// optionally filtered by provider and/or client, refunding held escrow on each.
func (h *InternalBookingHandler) CancelInFlightBookingsForStaff(ctx context.Context, req *connect.Request[bookingv1.CancelInFlightBookingsForStaffRequest]) (*connect.Response[bookingv1.CancelInFlightBookingsForStaffResponse], error) {
	providerID, err := optionalUUID(req.Msg.GetProviderId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid provider_id"))
	}
	clientID, err := optionalUUID(req.Msg.GetClientId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid client_id"))
	}
	count, err := h.bookings.CancelInFlightForStaff(ctx, strings.TrimSpace(req.Msg.GetReason()), providerID, clientID)
	if err != nil {
		return nil, bookingError(err)
	}
	return connect.NewResponse(&bookingv1.CancelInFlightBookingsForStaffResponse{
		CancelledCount: int32(count),
	}), nil
}

// optionalUUID parses an optional uuid filter: empty string -> invalid NullUUID
// (no filter); a non-empty value must parse.
func optionalUUID(s string) (uuid.NullUUID, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return uuid.NullUUID{}, nil
	}
	id, err := uuid.Parse(s)
	if err != nil {
		return uuid.NullUUID{}, err
	}
	return uuid.NullUUID{UUID: id, Valid: true}, nil
}
