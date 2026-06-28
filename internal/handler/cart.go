package handler

import (
	"context"
	"errors"
	"strings"
	"time"

	"connectrpc.com/connect"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/middleware"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/models"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/repository"
	bookingv1 "git.xsenth.com/neosenth/vihi-gen-go/booking/v1"
	"github.com/google/uuid"
)

// ---- Cart (server-authoritative, per-user) --------------------------------
//
// All five RPCs are protected (the auth interceptor requires X-User-ID), so a
// guest can never reach them — the client login wall fires at add-to-cart. Each
// mutation returns the FULL fresh cart so the client adopts server state (and,
// for an idempotent add, the authoritative cart_line_id).

func (h *BookingHandler) GetCart(ctx context.Context, req *connect.Request[bookingv1.GetCartRequest]) (*connect.Response[bookingv1.GetCartResponse], error) {
	uid := middleware.MustGetUserID(ctx)
	if uid == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	resp, err := h.cartResponse(ctx, uid, req.Msg.GetValidate())
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (h *BookingHandler) AddCartItem(ctx context.Context, req *connect.Request[bookingv1.AddCartItemRequest]) (*connect.Response[bookingv1.GetCartResponse], error) {
	uid := middleware.MustGetUserID(ctx)
	if uid == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	m := req.Msg
	providerID := strings.TrimSpace(m.GetProviderId())
	packageID := strings.TrimSpace(m.GetPackageId())
	if providerID == "" || packageID == "" || m.GetScheduledStart() <= 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("provider_id, package_id and scheduled_start are required"))
	}
	// The client supplies cart_line_id so its local lineId == the server identity;
	// fall back to a server-minted id if absent.
	lineID := uuid.Nil
	if s := strings.TrimSpace(m.GetCartLineId()); s != "" {
		parsed, err := uuid.Parse(s)
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid cart_line_id"))
		}
		lineID = parsed
	}
	it := &models.CartItem{
		CartLineID:        lineID,
		UserID:            uid,
		ProviderID:        providerID,
		ProviderName:      m.GetProviderName(),
		ProviderAvatarURL: m.GetProviderAvatarUrl(),
		PackageID:         packageID,
		SubcategoryID:     m.GetSubcategoryId(),
		Title:             m.GetTitle(),
		PriceMinor:        m.GetPriceMinor(),
		DurationMinutes:   m.GetDurationMinutes(),
		ScheduledStart:    m.GetScheduledStart(),
		SlotLabel:         m.GetSlotLabel(),
	}
	if err := h.cart.Add(ctx, it); err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	resp, err := h.cartResponse(ctx, uid, false)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (h *BookingHandler) RemoveCartItem(ctx context.Context, req *connect.Request[bookingv1.RemoveCartItemRequest]) (*connect.Response[bookingv1.GetCartResponse], error) {
	uid := middleware.MustGetUserID(ctx)
	if uid == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	lineID, err := uuid.Parse(strings.TrimSpace(req.Msg.GetCartLineId()))
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid cart_line_id"))
	}
	if err := h.cart.Remove(ctx, uid, lineID); err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	resp, err := h.cartResponse(ctx, uid, false)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (h *BookingHandler) UpdateCartItemSlot(ctx context.Context, req *connect.Request[bookingv1.UpdateCartItemSlotRequest]) (*connect.Response[bookingv1.GetCartResponse], error) {
	uid := middleware.MustGetUserID(ctx)
	if uid == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	lineID, err := uuid.Parse(strings.TrimSpace(req.Msg.GetCartLineId()))
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid cart_line_id"))
	}
	if req.Msg.GetScheduledStart() <= 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("scheduled_start is required"))
	}
	err = h.cart.UpdateSlot(ctx, uid, lineID, req.Msg.GetScheduledStart(), req.Msg.GetSlotLabel())
	switch {
	case errors.Is(err, repository.ErrCartLineNotFound):
		return nil, connect.NewError(connect.CodeNotFound, err)
	case errors.Is(err, repository.ErrCartSlotConflict):
		return nil, connect.NewError(connect.CodeAlreadyExists, err)
	case err != nil:
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	resp, err := h.cartResponse(ctx, uid, false)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (h *BookingHandler) ClearCart(ctx context.Context, req *connect.Request[bookingv1.ClearCartRequest]) (*connect.Response[bookingv1.GetCartResponse], error) {
	uid := middleware.MustGetUserID(ctx)
	if uid == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	if err := h.cart.Clear(ctx, uid, strings.TrimSpace(req.Msg.GetProviderId())); err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	resp, err := h.cartResponse(ctx, uid, false)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

// cartResponse loads the caller's cart and maps it to proto, computing each
// line's status. A line is PAST when its slot start is now in the past; when
// validate is set we additionally flag TAKEN lines whose slot now overlaps a
// live booking/hold (busy intervals batched per provider over that provider's
// cart-slot span — O(providers), no N+1).
func (h *BookingHandler) cartResponse(ctx context.Context, uid uuid.UUID, validate bool) (*bookingv1.GetCartResponse, error) {
	items, err := h.cart.List(ctx, uid)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	nowMs := time.Now().UnixMilli()

	busyByProvider := map[string][]models.BusyInterval{}
	if validate {
		for pid, lines := range groupByProvider(items) {
			pu, perr := uuid.Parse(pid)
			if perr != nil {
				continue
			}
			minStart, maxEnd := slotSpan(lines)
			busy, berr := h.bookingRepo.ListBusyIntervals(ctx, pu, minStart, maxEnd)
			if berr != nil {
				// Best-effort: a validate hiccup must not fail the whole cart read.
				continue
			}
			busyByProvider[pid] = busy
		}
	}

	out := make([]*bookingv1.CartLine, 0, len(items))
	for _, it := range items {
		out = append(out, &bookingv1.CartLine{
			CartLineId:        it.CartLineID.String(),
			ProviderId:        it.ProviderID,
			ProviderName:      it.ProviderName,
			ProviderAvatarUrl: it.ProviderAvatarURL,
			PackageId:         it.PackageID,
			SubcategoryId:     it.SubcategoryID,
			Title:             it.Title,
			PriceMinor:        it.PriceMinor,
			DurationMinutes:   it.DurationMinutes,
			ScheduledStart:    it.ScheduledStart,
			SlotLabel:         it.SlotLabel,
			Status:            cartLineStatus(it.ScheduledStart, it.DurationMinutes, nowMs, validate, busyByProvider[it.ProviderID]),
			CreatedAt:         it.CreatedAt.UnixMilli(),
			UpdatedAt:         it.UpdatedAt.UnixMilli(),
		})
	}
	return &bookingv1.GetCartResponse{Items: out}, nil
}

func groupByProvider(items []*models.CartItem) map[string][]*models.CartItem {
	m := map[string][]*models.CartItem{}
	for _, it := range items {
		m[it.ProviderID] = append(m[it.ProviderID], it)
	}
	return m
}

// slotSpan is the [minStart, maxEnd) epoch-millis window covering all of lines'
// slots (used to bound a single busy-interval query per provider).
func slotSpan(lines []*models.CartItem) (minStart, maxEnd int64) {
	minStart = -1
	for _, l := range lines {
		if minStart < 0 || l.ScheduledStart < minStart {
			minStart = l.ScheduledStart
		}
		if end := l.ScheduledStart + int64(l.DurationMinutes)*60000; end > maxEnd {
			maxEnd = end
		}
	}
	return minStart, maxEnd
}

// cartLineStatus is the pure status rule: PAST wins when the slot start is in
// the past; otherwise, only when validating, TAKEN if the [start,end) slot
// overlaps any busy interval; else OK.
func cartLineStatus(scheduledStart int64, durationMinutes int32, nowMs int64, validate bool, busy []models.BusyInterval) bookingv1.CartLineStatus {
	if scheduledStart <= nowMs {
		return bookingv1.CartLineStatus_CART_LINE_STATUS_PAST
	}
	if validate {
		end := scheduledStart + int64(durationMinutes)*60000
		for _, b := range busy {
			if scheduledStart < b.EndMs && b.StartMs < end {
				return bookingv1.CartLineStatus_CART_LINE_STATUS_TAKEN
			}
		}
	}
	return bookingv1.CartLineStatus_CART_LINE_STATUS_OK
}
