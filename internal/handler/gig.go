package handler

import (
	"context"
	"fmt"
	"log"
	"strings"

	"connectrpc.com/connect"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/gig/v1/gigv1connect"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/middleware"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/service"
	"git.xsenth.com/neosenth/vihi-gig-service/pkg/errutil"
	"github.com/google/uuid"
)

// Service names for gRPC reflection
const (
	GigServiceName         = gigv1connect.GigServiceName
	InternalGigServiceName = gigv1connect.InternalGigServiceName
)

// Handler constructors matching the generated connect handlers
var (
	NewGigServiceHandler         = gigv1connect.NewGigServiceHandler
	NewInternalGigServiceHandler = gigv1connect.NewInternalGigServiceHandler
)

// ================================================================
// GigHandler — implements GigServiceHandler
// ================================================================

type GigHandler struct {
	gigService *service.GigService
}

func NewGigHandler(gigService *service.GigService) *GigHandler {
	return &GigHandler{gigService: gigService}
}

var _ gigv1connect.GigServiceHandler = (*GigHandler)(nil)

// ================== GIG CRUD ==================

func (h *GigHandler) CreateGig(
	ctx context.Context,
	req *connect.Request[gigv1.CreateGigRequest],
) (*connect.Response[gigv1.CreateGigResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	if req.Msg.Title == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	if req.Msg.ContentId == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	if _, err := uuid.Parse(req.Msg.ContentId); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	model := createGigRequestToModel(req.Msg)
	created, err := h.gigService.CreateGig(ctx, userID, model, req.Msg.ReservationId)
	if err != nil {
		log.Printf(
			"[GigCreate] request failed user=%s content=%s reservation_present=%t err=%v",
			userID,
			req.Msg.ContentId,
			req.Msg.ReservationId != "",
			err,
		)
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.CreateGigResponse{
		Gig: gigToProto(created),
	}), nil
}

func (h *GigHandler) GetGig(
	ctx context.Context,
	req *connect.Request[gigv1.GetGigRequest],
) (*connect.Response[gigv1.GetGigResponse], error) {
	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	gig, err := h.gigService.GetGig(ctx, gigID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.GetGigResponse{
		Gig: gigToProto(gig),
	}), nil
}

func (h *GigHandler) UpdateGig(
	ctx context.Context,
	req *connect.Request[gigv1.UpdateGigRequest],
) (*connect.Response[gigv1.UpdateGigResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	// Get existing gig first for partial update merge
	existing, err := h.gigService.GetGig(ctx, gigID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	model := updateGigRequestToModel(req.Msg, existing)
	model.ID = gigID

	updated, err := h.gigService.UpdateGig(ctx, userID, model)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.UpdateGigResponse{
		Gig: gigToProto(updated),
	}), nil
}

func (h *GigHandler) CancelGig(
	ctx context.Context,
	req *connect.Request[gigv1.CancelGigRequest],
) (*connect.Response[gigv1.CancelGigResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	if err := h.gigService.CancelGig(ctx, userID, gigID); err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.CancelGigResponse{
		Success: true,
	}), nil
}

func (h *GigHandler) ListMyPostedGigs(
	ctx context.Context,
	req *connect.Request[gigv1.ListMyPostedGigsRequest],
) (*connect.Response[gigv1.ListMyPostedGigsResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	page, pageSize := extractPagination(req.Msg.Pagination)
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

// ================== QUOTING ==================

func (h *GigHandler) PlaceQuote(
	ctx context.Context,
	req *connect.Request[gigv1.PlaceQuoteRequest],
) (*connect.Response[gigv1.PlaceQuoteResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	if req.Msg.Amount <= 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	if _, err := uuid.Parse(req.Msg.GigId); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	model := placeQuoteRequestToModel(req.Msg)
	quote, quota, err := h.gigService.PlaceQuote(ctx, userID, model)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.PlaceQuoteResponse{
		Quote:   quoteToProto(quote),
		Quota: quotaToProto(quota),
	}), nil
}

func (h *GigHandler) WithdrawQuote(
	ctx context.Context,
	req *connect.Request[gigv1.WithdrawQuoteRequest],
) (*connect.Response[gigv1.WithdrawQuoteResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	quoteID, err := uuid.Parse(req.Msg.QuoteId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	quota, err := h.gigService.WithdrawQuote(ctx, userID, quoteID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.WithdrawQuoteResponse{
		Success: true,
		Quota:   quotaToProto(quota),
	}), nil
}

func (h *GigHandler) GetGigQuotes(
	ctx context.Context,
	req *connect.Request[gigv1.GetGigQuotesRequest],
) (*connect.Response[gigv1.GetGigQuotesResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	page, pageSize := extractPagination(req.Msg.Pagination)
	statusFilter := ""
	if req.Msg.StatusFilter != nil {
		statusFilter = quoteStatusFromProto(*req.Msg.StatusFilter)
	}

	quotes, total, err := h.gigService.GetGigQuotes(ctx, gigID, statusFilter, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.GetGigQuotesResponse{
		Quotes:       quotesToProto(quotes),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

func (h *GigHandler) GetMyQuotes(
	ctx context.Context,
	req *connect.Request[gigv1.GetMyQuotesRequest],
) (*connect.Response[gigv1.GetMyQuotesResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	page, pageSize := extractPagination(req.Msg.Pagination)
	statusFilter := ""
	if req.Msg.StatusFilter != nil {
		statusFilter = quoteStatusFromProto(*req.Msg.StatusFilter)
	}

	quotes, total, err := h.gigService.GetMyQuotes(ctx, userID, statusFilter, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.GetMyQuotesResponse{
		Quotes:       quotesToProto(quotes),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

func (h *GigHandler) AcceptQuote(
	ctx context.Context,
	req *connect.Request[gigv1.AcceptQuoteRequest],
) (*connect.Response[gigv1.AcceptQuoteResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	quoteID, err := uuid.Parse(req.Msg.QuoteId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	quote, err := h.gigService.AcceptQuote(ctx, userID, quoteID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	resp := &gigv1.AcceptQuoteResponse{
		Quote: quoteToProto(quote),
	}
	if quote.ConversationID.Valid {
		resp.ConversationId = quote.ConversationID.UUID.String()
	}

	return connect.NewResponse(resp), nil
}

func (h *GigHandler) RejectQuote(
	ctx context.Context,
	req *connect.Request[gigv1.RejectQuoteRequest],
) (*connect.Response[gigv1.RejectQuoteResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	quoteID, err := uuid.Parse(req.Msg.QuoteId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	if err := h.gigService.RejectQuote(ctx, userID, quoteID); err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.RejectQuoteResponse{
		Success: true,
	}), nil
}

// ================== QUOTE QUOTA ==================

func (h *GigHandler) GetMyQuoteQuota(
	ctx context.Context,
	req *connect.Request[gigv1.GetMyQuoteQuotaRequest],
) (*connect.Response[gigv1.GetMyQuoteQuotaResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	quota, err := h.gigService.GetMyQuoteQuota(ctx, userID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.GetMyQuoteQuotaResponse{
		Quota: quotaToProto(quota),
	}), nil
}

func (h *GigHandler) GetMyGigPostingQuota(
	ctx context.Context,
	req *connect.Request[gigv1.GetMyGigPostingQuotaRequest],
) (*connect.Response[gigv1.GetMyGigPostingQuotaResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	quota, err := h.gigService.GetMyGigPostingQuota(ctx, userID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.GetMyGigPostingQuotaResponse{
		Quota: gigPostingQuotaToProto(quota),
	}), nil
}

func (h *GigHandler) ReserveGigPostSlot(
	ctx context.Context,
	req *connect.Request[gigv1.ReserveGigPostSlotRequest],
) (*connect.Response[gigv1.ReserveGigPostSlotResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	reservation, quota, allowed, err := h.gigService.ReserveGigPostSlot(ctx, userID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	resp := &gigv1.ReserveGigPostSlotResponse{
		Allowed: allowed,
		Quota:   gigPostingQuotaToProto(quota),
	}
	if reservation != nil {
		resp.ReservationId = reservation.ID
		resp.ExpiresAt = reservation.ExpiresAt.Unix()
	}
	return connect.NewResponse(resp), nil
}

func (h *GigHandler) ReleaseGigPostSlot(
	ctx context.Context,
	req *connect.Request[gigv1.ReleaseGigPostSlotRequest],
) (*connect.Response[gigv1.ReleaseGigPostSlotResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	if req.Msg.GetReservationId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	success, err := h.gigService.ReleaseGigPostSlot(ctx, userID, req.Msg.GetReservationId())
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.ReleaseGigPostSlotResponse{Success: success}), nil
}

// ================== HIRING ==================

func (h *GigHandler) HireQuoter(
	ctx context.Context,
	req *connect.Request[gigv1.HireQuoterRequest],
) (*connect.Response[gigv1.HireQuoterResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	quoteID, err := uuid.Parse(req.Msg.QuoteId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	gig, quote, err := h.gigService.HireQuoter(ctx, userID, quoteID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	resp := &gigv1.HireQuoterResponse{
		Gig: gigToProto(gig),
		Quote: quoteToProto(quote),
	}
	if quote.ConversationID.Valid {
		resp.ConversationId = quote.ConversationID.UUID.String()
	}

	return connect.NewResponse(resp), nil
}

func (h *GigHandler) StartGig(
	ctx context.Context,
	req *connect.Request[gigv1.StartGigRequest],
) (*connect.Response[gigv1.StartGigResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	workflowID, err := uuid.Parse(req.Msg.WorkflowInstanceId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	snapshot, gig, order, err := h.gigService.StartGig(ctx, userID, workflowID, gigID, req.Msg.ExpectedVersion)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.StartGigResponse{
		Snapshot: snapshot,
		Gig:      gigToProto(gig),
		Order:    orderToProto(order),
	}), nil
}

func (h *GigHandler) RequestGigCompletion(
	ctx context.Context,
	req *connect.Request[gigv1.RequestGigCompletionRequest],
) (*connect.Response[gigv1.RequestGigCompletionResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	workflowID, err := uuid.Parse(req.Msg.WorkflowInstanceId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	snapshot, gig, order, err := h.gigService.RequestGigCompletion(ctx, userID, workflowID, gigID, req.Msg.Summary, req.Msg.ExpectedVersion)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.RequestGigCompletionResponse{
		Snapshot: snapshot,
		Gig:      gigToProto(gig),
		Order:    orderToProto(order),
	}), nil
}

func (h *GigHandler) RequestGigCancellation(
	ctx context.Context,
	req *connect.Request[gigv1.RequestGigCancellationRequest],
) (*connect.Response[gigv1.RequestGigCancellationResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	workflowID, err := uuid.Parse(req.Msg.WorkflowInstanceId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	snapshot, gig, order, err := h.gigService.RequestGigCancellation(ctx, userID, workflowID, gigID, req.Msg.Reason, req.Msg.ExpectedVersion)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.RequestGigCancellationResponse{
		Snapshot: snapshot,
		Gig:      gigToProto(gig),
		Order:    orderToProto(order),
	}), nil
}

func (h *GigHandler) ExecuteGigWorkflowAction(
	ctx context.Context,
	req *connect.Request[gigv1.ExecuteGigWorkflowActionRequest],
) (*connect.Response[gigv1.ExecuteGigWorkflowActionResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	workflowID, err := uuid.Parse(req.Msg.WorkflowInstanceId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	var quoteID uuid.UUID
	if strings.TrimSpace(req.Msg.QuoteId) != "" {
		quoteID, err = uuid.Parse(req.Msg.QuoteId)
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
		}
	}
	snapshot, gig, quote, order, reopened, err := h.gigService.ExecuteWorkflowAction(
		ctx,
		userID,
		workflowID,
		gigID,
		quoteID,
		req.Msg.ActionType,
		req.Msg.ExpectedVersion,
		req.Msg.HappyCode,
		req.Msg.Reason,
		req.Msg.ReopenGig,
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	resp := &gigv1.ExecuteGigWorkflowActionResponse{
		Snapshot: snapshot,
		Reopened: reopened,
	}
	if gig != nil {
		resp.Gig = gigToProto(gig)
	}
	if quote != nil {
		resp.Quote = quoteToProto(quote)
		if quote.ConversationID.Valid {
			resp.ConversationId = quote.ConversationID.UUID.String()
		}
	}
	if order != nil {
		resp.Order = orderToProto(order)
	}
	return connect.NewResponse(resp), nil
}

func (h *GigHandler) AcknowledgeHire(
	ctx context.Context,
	req *connect.Request[gigv1.AcknowledgeHireRequest],
) (*connect.Response[gigv1.AcknowledgeHireResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	gig, order, err := h.gigService.AcknowledgeHire(ctx, userID, gigID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.AcknowledgeHireResponse{
		Gig:   gigToProto(gig),
		Order: orderToProto(order),
	}), nil
}

func (h *GigHandler) IssueHappyCode(
	ctx context.Context,
	req *connect.Request[gigv1.IssueHappyCodeRequest],
) (*connect.Response[gigv1.IssueHappyCodeResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	code, gig, order, err := h.gigService.IssueHappyCode(ctx, userID, gigID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.IssueHappyCodeResponse{
		HappyCode: code,
		Gig:       gigToProto(gig),
		Order:     orderToProto(order),
	}), nil
}

func (h *GigHandler) GetHappyCodeForPoster(
	ctx context.Context,
	req *connect.Request[gigv1.GetHappyCodeForPosterRequest],
) (*connect.Response[gigv1.GetHappyCodeForPosterResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	code, gig, order, err := h.gigService.GetHappyCodeForPoster(ctx, userID, gigID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.GetHappyCodeForPosterResponse{
		HappyCode: code,
		Gig:       gigToProto(gig),
		Order:     orderToProto(order),
	}), nil
}

func (h *GigHandler) ResendHappyCode(
	ctx context.Context,
	req *connect.Request[gigv1.ResendHappyCodeRequest],
) (*connect.Response[gigv1.ResendHappyCodeResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	gig, order, err := h.gigService.ResendHappyCode(ctx, userID, gigID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.ResendHappyCodeResponse{
		Success: true,
		Gig:     gigToProto(gig),
		Order:   orderToProto(order),
	}), nil
}

func (h *GigHandler) RegenerateHappyCode(
	ctx context.Context,
	req *connect.Request[gigv1.RegenerateHappyCodeRequest],
) (*connect.Response[gigv1.RegenerateHappyCodeResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	code, gig, order, err := h.gigService.RegenerateHappyCode(ctx, userID, gigID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.RegenerateHappyCodeResponse{
		HappyCode: code,
		Gig:       gigToProto(gig),
		Order:     orderToProto(order),
	}), nil
}

func (h *GigHandler) CompleteGig(
	ctx context.Context,
	req *connect.Request[gigv1.CompleteGigRequest],
) (*connect.Response[gigv1.CompleteGigResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	gig, err := h.gigService.CompleteGig(ctx, userID, gigID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.CompleteGigResponse{
		Gig: gigToProto(gig),
	}), nil
}

func (h *GigHandler) CompleteGigWithHappyCode(
	ctx context.Context,
	req *connect.Request[gigv1.CompleteGigWithHappyCodeRequest],
) (*connect.Response[gigv1.CompleteGigWithHappyCodeResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	gig, err := h.gigService.CompleteGigWithHappyCode(ctx, userID, gigID, req.Msg.HappyCode)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.CompleteGigWithHappyCodeResponse{
		Gig: gigToProto(gig),
	}), nil
}

func (h *GigHandler) CancelHiring(
	ctx context.Context,
	req *connect.Request[gigv1.CancelHiringRequest],
) (*connect.Response[gigv1.CancelHiringResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	gig, reopened, err := h.gigService.CancelHiring(ctx, userID, gigID, req.Msg.Reason, req.Msg.ReopenGig)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.CancelHiringResponse{
		Gig:      gigToProto(gig),
		Reopened: reopened,
	}), nil
}

func (h *GigHandler) WorkerCancelAfterHire(
	ctx context.Context,
	req *connect.Request[gigv1.WorkerCancelAfterHireRequest],
) (*connect.Response[gigv1.WorkerCancelAfterHireResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	gig, err := h.gigService.WorkerCancelAfterHire(ctx, userID, gigID, req.Msg.Reason)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.WorkerCancelAfterHireResponse{
		Gig: gigToProto(gig),
	}), nil
}

func (h *GigHandler) GetGigOrder(
	ctx context.Context,
	req *connect.Request[gigv1.GetGigOrderRequest],
) (*connect.Response[gigv1.GetGigOrderResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	order, err := h.gigService.GetGigOrderForUser(ctx, userID, gigID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.GetGigOrderResponse{
		Order: orderToProto(order),
	}), nil
}

func (h *GigHandler) ListMyOrders(
	ctx context.Context,
	req *connect.Request[gigv1.ListMyOrdersRequest],
) (*connect.Response[gigv1.ListMyOrdersResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	page, pageSize := extractPagination(req.Msg.Pagination)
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

func (h *GigHandler) ListActiveGigsForConversation(
	ctx context.Context,
	req *connect.Request[gigv1.ListActiveGigsForConversationRequest],
) (*connect.Response[gigv1.ListActiveGigsForConversationResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	conversationID, err := uuid.Parse(req.Msg.ConversationId)
	if err != nil || req.Msg.ConversationId == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid conversation_id"))
	}
	entries, err := h.gigService.ListActiveGigsForConversation(ctx, userID, conversationID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	workflowItems, err := h.gigService.ListWorkflowItemsForConversation(ctx, userID, conversationID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	items := make([]*gigv1.ChatGigRibbonItem, 0, len(entries))
	for _, e := range entries {
		items = append(items, chatGigRibbonEntryToProto(e))
	}
	return connect.NewResponse(&gigv1.ListActiveGigsForConversationResponse{
		Items:         items,
		WorkflowItems: workflowItems,
	}), nil
}

// ================== RATINGS ==================

func (h *GigHandler) InitiateReviewMediaUpload(
	ctx context.Context,
	req *connect.Request[gigv1.InitiateReviewMediaUploadRequest],
) (*connect.Response[gigv1.InitiateReviewMediaUploadResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errutil.ErrUnauthorized)
	}
	kind := ""
	switch req.Msg.MediaKind {
	case gigv1.ReviewMediaKind_REVIEW_MEDIA_KIND_IMAGE:
		kind = "image"
	case gigv1.ReviewMediaKind_REVIEW_MEDIA_KIND_VIDEO:
		kind = "video"
	default:
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid media_kind"))
	}

	uploadID, uploadURL, headers, expiresAt, err := h.gigService.InitiateReviewMediaUpload(
		ctx,
		userID,
		req.Msg.Filename,
		req.Msg.FileSize,
		req.Msg.ContentType,
		kind,
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.InitiateReviewMediaUploadResponse{
		UploadId:  uploadID,
		UploadUrl: uploadURL,
		Headers:   headers,
		ExpiresAt: expiresAt,
	}), nil
}

func (h *GigHandler) ConfirmReviewMediaUpload(
	ctx context.Context,
	req *connect.Request[gigv1.ConfirmReviewMediaUploadRequest],
) (*connect.Response[gigv1.ConfirmReviewMediaUploadResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errutil.ErrUnauthorized)
	}
	mediaURL, thumbnailURL, err := h.gigService.ConfirmReviewMediaUpload(
		ctx,
		userID,
		req.Msg.UploadId,
		req.Msg.Etag,
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.ConfirmReviewMediaUploadResponse{
		MediaUrl:     mediaURL,
		ThumbnailUrl: thumbnailURL,
	}), nil
}

func (h *GigHandler) SubmitRating(
	ctx context.Context,
	req *connect.Request[gigv1.SubmitRatingRequest],
) (*connect.Response[gigv1.SubmitRatingResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errutil.ErrUnauthorized)
	}

	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid gig_id"))
	}

	rating, err := h.gigService.SubmitRating(
		ctx, userID, gigID,
		int(req.Msg.Score), req.Msg.ReviewText,
		req.Msg.PhotoUrls, req.Msg.VideoUrls,
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.SubmitRatingResponse{
		Rating: ratingToProto(rating),
	}), nil
}

func (h *GigHandler) GetGigRatings(
	ctx context.Context,
	req *connect.Request[gigv1.GetGigRatingsRequest],
) (*connect.Response[gigv1.GetGigRatingsResponse], error) {
	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid gig_id"))
	}

	page, pageSize := extractPagination(req.Msg.Pagination)
	ratings, total, err := h.gigService.GetGigRatingsPaginated(ctx, gigID, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.GetGigRatingsResponse{
		Ratings:    ratingsToProto(ratings),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

func (h *GigHandler) GetRatingById(
	ctx context.Context,
	req *connect.Request[gigv1.GetRatingByIdRequest],
) (*connect.Response[gigv1.GetRatingByIdResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errutil.ErrUnauthorized)
	}
	ratingID, err := uuid.Parse(req.Msg.RatingId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	rating, err := h.gigService.GetRatingByID(ctx, userID, ratingID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.GetRatingByIdResponse{
		Rating: ratingToProto(rating),
	}), nil
}

func (h *GigHandler) GetUserRatings(
	ctx context.Context,
	req *connect.Request[gigv1.GetUserRatingsRequest],
) (*connect.Response[gigv1.GetUserRatingsResponse], error) {
	targetUserID, err := uuid.Parse(req.Msg.UserId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid user_id"))
	}
	page, pageSize := extractPagination(req.Msg.Pagination)
	ratings, total, err := h.gigService.GetUserRatings(ctx, targetUserID, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.GetUserRatingsResponse{
		Ratings:    ratingsToProto(ratings),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

func (h *GigHandler) GetUserRatingSummary(
	ctx context.Context,
	req *connect.Request[gigv1.GetUserRatingSummaryRequest],
) (*connect.Response[gigv1.GetUserRatingSummaryResponse], error) {
	targetUserID, err := uuid.Parse(req.Msg.UserId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid user_id"))
	}

	summary, err := h.gigService.GetUserRatingSummary(ctx, targetUserID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.GetUserRatingSummaryResponse{
		Summary: userRatingSummaryToProto(summary),
	}), nil
}

// ================== DISCOVERY ==================

func (h *GigHandler) SearchGigs(
	ctx context.Context,
	req *connect.Request[gigv1.SearchGigsRequest],
) (*connect.Response[gigv1.SearchGigsResponse], error) {
	page, pageSize := extractPagination(req.Msg.Pagination)

	gigTypeStr := ""
	if req.Msg.GigType != nil {
		gigTypeStr = gigTypeFromProto(*req.Msg.GigType)
	}
	urgencyStr := ""
	if req.Msg.Urgency != nil {
		urgencyStr = gigUrgencyFromProto(*req.Msg.Urgency)
	}

	var estimatedPriceMin, estimatedPriceMax int64
	if req.Msg.EstimatedPriceMin != nil {
		estimatedPriceMin = *req.Msg.EstimatedPriceMin
	}
	if req.Msg.EstimatedPriceMax != nil {
		estimatedPriceMax = *req.Msg.EstimatedPriceMax
	}

	gigs, total, err := h.gigService.SearchGigs(ctx, req.Msg.Query, req.Msg.Tags, gigTypeStr, urgencyStr, estimatedPriceMin, estimatedPriceMax, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.SearchGigsResponse{
		Gigs:       gigsToProto(gigs),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

func (h *GigHandler) GetNearbyGigs(
	ctx context.Context,
	req *connect.Request[gigv1.GetNearbyGigsRequest],
) (*connect.Response[gigv1.GetNearbyGigsResponse], error) {
	page, pageSize := extractPagination(req.Msg.Pagination)

	radiusKm := req.Msg.RadiusKm
	if radiusKm <= 0 {
		radiusKm = 50.0 // default
	}

	gigs, total, err := h.gigService.GetNearbyGigs(ctx, req.Msg.Latitude, req.Msg.Longitude, radiusKm, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.GetNearbyGigsResponse{
		Gigs:       gigsToProto(gigs),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

// ================== HELPER FUNCTIONS ==================

func extractPagination(p *commonv1.PaginationRequest) (int, int) {
	if p == nil {
		return 1, 20
	}
	page := int(p.Page)
	pageSize := int(p.PageSize)
	if page < 1 {
		page = 1
	}
	if pageSize < 1 {
		pageSize = 20
	}
	if pageSize > 50 {
		pageSize = 50
	}
	return page, pageSize
}

func createPaginationResponse(page, pageSize int, total int64) *commonv1.PaginationResponse {
	totalPages := int32(1)
	if pageSize > 0 && total > 0 {
		totalPages = int32((total + int64(pageSize) - 1) / int64(pageSize))
	}
	return &commonv1.PaginationResponse{
		Page:        int32(page),
		PageSize:    int32(pageSize),
		TotalPages:  totalPages,
		TotalItems:  total,
		HasNext:     int32(page) < totalPages,
		HasPrevious: page > 1,
	}
}

func quoteStatusFromProto(s gigv1.QuoteStatus) string {
	switch s {
	case gigv1.QuoteStatus_QUOTE_STATUS_PENDING:
		return "pending"
	case gigv1.QuoteStatus_QUOTE_STATUS_ACCEPTED:
		return "accepted"
	case gigv1.QuoteStatus_QUOTE_STATUS_REJECTED:
		return "rejected"
	case gigv1.QuoteStatus_QUOTE_STATUS_WITHDRAWN:
		return "withdrawn"
	case gigv1.QuoteStatus_QUOTE_STATUS_HIRED:
		return "hired"
	default:
		return ""
	}
}
