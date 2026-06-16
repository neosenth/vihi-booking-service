package handler

import (
	"context"

	"connectrpc.com/connect"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/gig/v1/gigv1connect"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/service"
	"git.xsenth.com/neosenth/vihi-gig-service/pkg/errutil"
	"github.com/google/uuid"
)

// InternalGigHandler implements InternalGigService RPC handlers.
// This mirrors the video-service split between public and internal handlers.
type InternalGigHandler struct {
	gigService *service.GigService
}

func NewInternalGigHandler(gigService *service.GigService) *InternalGigHandler {
	return &InternalGigHandler{gigService: gigService}
}

var _ gigv1connect.InternalGigServiceHandler = (*InternalGigHandler)(nil)

func (h *InternalGigHandler) GetGigByContentId(
	ctx context.Context,
	req *connect.Request[gigv1.GetGigByContentIdRequest],
) (*connect.Response[gigv1.GetGigByContentIdResponse], error) {
	contentID, err := uuid.Parse(req.Msg.GetContentId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	gig, err := h.gigService.GetGigByContentID(ctx, contentID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.GetGigByContentIdResponse{Gig: gigToProto(gig)}), nil
}

func (h *InternalGigHandler) BatchGetGigsByContentIds(
	ctx context.Context,
	req *connect.Request[gigv1.BatchGetGigsByContentIdsRequest],
) (*connect.Response[gigv1.BatchGetGigsByContentIdsResponse], error) {
	contentIDs := make([]uuid.UUID, 0, len(req.Msg.ContentIds))
	for _, cid := range req.Msg.ContentIds {
		id, err := uuid.Parse(cid)
		if err != nil {
			continue
		}
		contentIDs = append(contentIDs, id)
	}
	gigsMap, err := h.gigService.BatchGetGigsByContentIDs(ctx, contentIDs)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	result := make(map[string]*gigv1.Gig, len(gigsMap))
	for cid, j := range gigsMap {
		result[cid.String()] = gigToProto(j)
	}
	return connect.NewResponse(&gigv1.BatchGetGigsByContentIdsResponse{Gigs: result}), nil
}

func (h *InternalGigHandler) ListPriorityGigCandidates(
	ctx context.Context,
	req *connect.Request[gigv1.ListPriorityGigCandidatesRequest],
) (*connect.Response[gigv1.ListPriorityGigCandidatesResponse], error) {
	gigs, err := h.gigService.ListPriorityGigCandidates(
		ctx,
		req.Msg.GetViewerLat(),
		req.Msg.GetViewerLng(),
		req.Msg.GetRadiusKm(),
		int(req.Msg.GetLimit()),
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.ListPriorityGigCandidatesResponse{
		Gigs: gigsToProto(gigs),
	}), nil
}

func (h *InternalGigHandler) BatchGetQuoteStatesByQuoter(
	ctx context.Context,
	req *connect.Request[gigv1.BatchGetQuoteStatesByQuoterRequest],
) (*connect.Response[gigv1.BatchGetQuoteStatesByQuoterResponse], error) {
	quoterID, err := uuid.Parse(req.Msg.QuoterId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	gigIDs := make([]uuid.UUID, 0, len(req.Msg.GigIds))
	for _, jid := range req.Msg.GigIds {
		id, parseErr := uuid.Parse(jid)
		if parseErr != nil {
			continue
		}
		gigIDs = append(gigIDs, id)
	}
	m, err := h.gigService.BatchGetQuoteStatesByQuoter(ctx, gigIDs, quoterID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	out := make(map[string]*gigv1.QuoteStateByGig, len(m))
	for gigID, quoteID := range m {
		out[gigID.String()] = &gigv1.QuoteStateByGig{
			GigId:    gigID.String(),
			HasQuote: quoteID != uuid.Nil,
			QuoteId:  quoteID.String(),
		}
	}
	return connect.NewResponse(&gigv1.BatchGetQuoteStatesByQuoterResponse{
		QuoteStates: out,
	}), nil
}

func (h *InternalGigHandler) ValidateGigPostReservation(
	ctx context.Context,
	req *connect.Request[gigv1.ValidateGigPostReservationRequest],
) (*connect.Response[gigv1.ValidateGigPostReservationResponse], error) {
	if req.Msg.GetReservationId() == "" {
		return connect.NewResponse(&gigv1.ValidateGigPostReservationResponse{
			Valid: false,
		}), nil
	}

	reservation, valid, err := h.gigService.ValidateGigPostReservation(ctx, req.Msg.GetReservationId())
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	resp := &gigv1.ValidateGigPostReservationResponse{
		Valid: valid,
	}
	if reservation != nil {
		resp.UserId = reservation.UserID
		resp.ExpiresAt = reservation.ExpiresAt.Unix()
	}
	return connect.NewResponse(resp), nil
}

func (h *InternalGigHandler) ListMyPostedGigs(
	ctx context.Context,
	req *connect.Request[gigv1.ListMyPostedGigsInternalRequest],
) (*connect.Response[gigv1.ListMyPostedGigsResponse], error) {
	userID, err := uuid.Parse(req.Msg.GetUserId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	page, pageSize := extractPagination(req.Msg.GetPagination())
	statusFilter := ""
	if req.Msg.StatusFilter != nil {
		statusFilter = gigStatusFromProto(*req.Msg.StatusFilter)
	}
	gigs, total, err := h.gigService.ListMyPostedGigs(ctx, userID, statusFilter, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.ListMyPostedGigsResponse{
		Gigs:       gigsToProto(gigs),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

func (h *InternalGigHandler) ListCompletedGigsAsPro(
	ctx context.Context,
	req *connect.Request[gigv1.ListCompletedGigsAsProRequest],
) (*connect.Response[gigv1.ListCompletedGigsAsProResponse], error) {
	userID, err := uuid.Parse(req.Msg.GetUserId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	page, pageSize := extractPagination(req.Msg.GetPagination())
	gigs, total, err := h.gigService.ListCompletedGigsAsPro(ctx, userID, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.ListCompletedGigsAsProResponse{
		Gigs:       gigsToProto(gigs),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

func (h *InternalGigHandler) ListMyOrders(
	ctx context.Context,
	req *connect.Request[gigv1.ListMyOrdersInternalRequest],
) (*connect.Response[gigv1.ListMyOrdersResponse], error) {
	userID, err := uuid.Parse(req.Msg.GetUserId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	page, pageSize := extractPagination(req.Msg.GetPagination())
	status := ""
	if req.Msg.StatusFilter != nil {
		status = orderStatusFromProto(*req.Msg.StatusFilter)
	}
	orders, total, err := h.gigService.ListMyOrders(ctx, userID, status, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.ListMyOrdersResponse{
		Orders:     ordersToProto(orders),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

func (h *InternalGigHandler) BatchGetGigsByGigIds(
	ctx context.Context,
	req *connect.Request[gigv1.BatchGetGigsByGigIdsRequest],
) (*connect.Response[gigv1.BatchGetGigsByGigIdsResponse], error) {
	gigIDs := make([]uuid.UUID, 0, len(req.Msg.GigIds))
	for _, jid := range req.Msg.GigIds {
		id, err := uuid.Parse(jid)
		if err != nil {
			continue
		}
		gigIDs = append(gigIDs, id)
	}
	gigsMap, err := h.gigService.BatchGetGigsByGigIDs(ctx, gigIDs)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	result := make(map[string]*gigv1.Gig, len(gigsMap))
	for jid, j := range gigsMap {
		result[jid.String()] = gigToProto(j)
	}
	return connect.NewResponse(&gigv1.BatchGetGigsByGigIdsResponse{
		Gigs: result,
	}), nil
}

func (h *InternalGigHandler) CanArchiveContent(
	ctx context.Context,
	req *connect.Request[gigv1.CanArchiveContentRequest],
) (*connect.Response[gigv1.CanArchiveContentResponse], error) {
	contentID, err := uuid.Parse(req.Msg.GetContentId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	actorID, err := uuid.Parse(req.Msg.GetActorId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	allowed, reasonCode, message, err := h.gigService.CanArchiveContent(ctx, contentID, actorID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.CanArchiveContentResponse{
		Allowed:    allowed,
		ReasonCode: reasonCode,
		Message:    message,
	}), nil
}

func (h *InternalGigHandler) CanBlockUsers(
	ctx context.Context,
	req *connect.Request[gigv1.CanBlockUsersRequest],
) (*connect.Response[gigv1.CanBlockUsersResponse], error) {
	blockerID, err := uuid.Parse(req.Msg.GetBlockerId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	blockedID, err := uuid.Parse(req.Msg.GetBlockedId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	allowed, reasonCode, message, err := h.gigService.CanBlockUsers(ctx, blockerID, blockedID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.CanBlockUsersResponse{
		Allowed:    allowed,
		ReasonCode: reasonCode,
		Message:    message,
	}), nil
}

func (h *InternalGigHandler) ListGigsForReview(
	ctx context.Context,
	req *connect.Request[gigv1.ListGigsForReviewRequest],
) (*connect.Response[gigv1.ListGigsForReviewResponse], error) {
	var userID *uuid.UUID
	if req.Msg.GetUserId() != "" {
		parsed, err := uuid.Parse(req.Msg.GetUserId())
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
		}
		userID = &parsed
	}
	page, pageSize := extractPagination(req.Msg.GetPagination())
	status := ""
	if req.Msg.Status != nil {
		status = gigStatusFromProto(req.Msg.GetStatus())
	}
	gigs, total, err := h.gigService.ListGigsForReview(ctx, userID, status, req.Msg.GetQuery(), page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.ListGigsForReviewResponse{
		Gigs:       gigsForReviewToProto(gigs),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

func (h *InternalGigHandler) GetGigForReview(
	ctx context.Context,
	req *connect.Request[gigv1.GetGigForReviewRequest],
) (*connect.Response[gigv1.GetGigForReviewResponse], error) {
	gigID, err := uuid.Parse(req.Msg.GetGigId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	gig, err := h.gigService.GetGig(ctx, gigID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.GetGigForReviewResponse{Gig: gigForReviewToProto(gig)}), nil
}

func (h *InternalGigHandler) CancelGigForStaff(
	ctx context.Context,
	req *connect.Request[gigv1.CancelGigForStaffRequest],
) (*connect.Response[gigv1.CancelGigForStaffResponse], error) {
	gigID, err := uuid.Parse(req.Msg.GetGigId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	actorIDRaw := req.Msg.GetContext().GetActorStaffId()
	if actorIDRaw == "" {
		actorIDRaw = req.Msg.GetContext().GetActorUserId()
	}
	actorID, err := uuid.Parse(actorIDRaw)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	gig, err := h.gigService.CancelGigForStaff(ctx, gigID, actorID, req.Msg.GetContext().GetReason())
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.CancelGigForStaffResponse{Gig: gigForReviewToProto(gig)}), nil
}

func (h *InternalGigHandler) GetGigStatsForStaff(
	ctx context.Context,
	req *connect.Request[gigv1.GetGigStatsForStaffRequest],
) (*connect.Response[gigv1.GetGigStatsForStaffResponse], error) {
	count, err := h.gigService.GigStatsForStaff(ctx)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.GetGigStatsForStaffResponse{GigPosts_24H: count}), nil
}

// CancelInFlightGigsForStaff terminates all non-terminal workflows before the
// escrow cutover (§4.3). Invoked by admin-service; staff actor + reason are
// carried on the request context.
func (h *InternalGigHandler) CancelInFlightGigsForStaff(
	ctx context.Context,
	req *connect.Request[gigv1.CancelInFlightGigsForStaffRequest],
) (*connect.Response[gigv1.CancelInFlightGigsForStaffResponse], error) {
	reason := firstNonEmptyStaffReason(req.Msg.GetReason(), req.Msg.GetContext().GetReason(), req.Msg.GetReasonCode())
	count, err := h.gigService.CancelInFlightGigsForStaff(ctx, reason)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.CancelInFlightGigsForStaffResponse{CancelledCount: count}), nil
}

// ResolveDisputeForStaff resolves a dispute_raised workflow toward completion
// (release) or cancellation (refund). Invoked by admin-service.
func (h *InternalGigHandler) ResolveDisputeForStaff(
	ctx context.Context,
	req *connect.Request[gigv1.ResolveDisputeForStaffRequest],
) (*connect.Response[gigv1.ResolveDisputeForStaffResponse], error) {
	gigID, err := uuid.Parse(req.Msg.GetGigId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	workflowID, err := uuid.Parse(req.Msg.GetWorkflowInstanceId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	actorIDRaw := req.Msg.GetContext().GetActorStaffId()
	if actorIDRaw == "" {
		actorIDRaw = req.Msg.GetContext().GetActorUserId()
	}
	actorID, err := uuid.Parse(actorIDRaw)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	snapshot, order, err := h.gigService.ResolveDisputeForStaff(
		ctx,
		actorID,
		gigID,
		workflowID,
		req.Msg.GetResolveInFavorOfClient(),
		req.Msg.GetContext().GetReason(),
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	resp := &gigv1.ResolveDisputeForStaffResponse{Snapshot: snapshot}
	if order != nil {
		resp.Order = orderToProto(order)
	}
	return connect.NewResponse(resp), nil
}

func firstNonEmptyStaffReason(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}
