package handler

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"connectrpc.com/connect"
	bookingv1 "git.xsenth.com/neosenth/vihi-gen-go/booking/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/booking/v1/bookingv1connect"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/models"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/repository"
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
	catalog  *repository.CatalogRepository
}

func NewInternalBookingHandler(bookings *service.BookingService, catalog *repository.CatalogRepository) *InternalBookingHandler {
	return &InternalBookingHandler{bookings: bookings, catalog: catalog}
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

// ---- Staff catalog writes (service_categories) ----------------------------

// bookingStyleToDB maps the proto BookingStyle enum to its DB string value.
// Unspecified stores an empty string (treated as the default style on read).
func bookingStyleToDB(s bookingv1.BookingStyle) string {
	switch s {
	case bookingv1.BookingStyle_BOOKING_STYLE_INSTANT_SLOT:
		return "INSTANT_SLOT"
	default:
		return ""
	}
}

// categoryFromProto maps an inbound proto ServiceCategory to the repo model.
func categoryFromProto(c *bookingv1.ServiceCategory) models.ServiceCategory {
	out := models.ServiceCategory{
		ID:           strings.TrimSpace(c.GetId()),
		Name:         c.GetName(),
		Slug:         c.GetSlug(),
		Icon:         c.GetIcon(),
		ImageURL:     c.GetImageUrl(),
		Tagline:      c.GetTagline(),
		SortOrder:    c.GetSortOrder(),
		BookingStyle: bookingStyleToDB(c.GetBookingStyle()),
		Active:       c.GetActive(),
	}
	if parent := strings.TrimSpace(c.GetParentId()); parent != "" {
		out.ParentID = sql.NullString{String: parent, Valid: true}
	}
	return out
}

// StaffListServiceCategories returns the full taxonomy (active + inactive) for
// staff catalog management.
func (h *InternalBookingHandler) StaffListServiceCategories(ctx context.Context, _ *connect.Request[bookingv1.StaffListServiceCategoriesRequest]) (*connect.Response[bookingv1.StaffListServiceCategoriesResponse], error) {
	cats, err := h.catalog.ListAll(ctx)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	out := make([]*bookingv1.ServiceCategory, 0, len(cats))
	for _, c := range cats {
		out = append(out, toProtoCategory(c))
	}
	return connect.NewResponse(&bookingv1.StaffListServiceCategoriesResponse{Categories: out}), nil
}

// StaffUpsertServiceCategory creates (empty id) or updates (set id) a service
// category and returns the persisted row.
func (h *InternalBookingHandler) StaffUpsertServiceCategory(ctx context.Context, req *connect.Request[bookingv1.StaffUpsertServiceCategoryRequest]) (*connect.Response[bookingv1.StaffUpsertServiceCategoryResponse], error) {
	cat := req.Msg.GetCategory()
	if cat == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("category is required"))
	}
	if strings.TrimSpace(cat.GetName()) == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("category name is required"))
	}
	if strings.TrimSpace(cat.GetSlug()) == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("category slug is required"))
	}
	saved, err := h.catalog.Upsert(ctx, categoryFromProto(cat))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, connect.NewError(connect.CodeNotFound, errors.New("category not found"))
		}
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&bookingv1.StaffUpsertServiceCategoryResponse{
		Category: toProtoCategory(*saved),
	}), nil
}

// StaffDeactivateServiceCategory soft-deletes a category (active=false) and
// returns the updated row.
func (h *InternalBookingHandler) StaffDeactivateServiceCategory(ctx context.Context, req *connect.Request[bookingv1.StaffDeactivateServiceCategoryRequest]) (*connect.Response[bookingv1.StaffDeactivateServiceCategoryResponse], error) {
	id := strings.TrimSpace(req.Msg.GetCategoryId())
	if id == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("category_id is required"))
	}
	cat, err := h.catalog.Deactivate(ctx, id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, connect.NewError(connect.CodeNotFound, errors.New("category not found"))
		}
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&bookingv1.StaffDeactivateServiceCategoryResponse{
		Category: toProtoCategory(*cat),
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
