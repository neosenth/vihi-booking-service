package handler

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"strings"

	"connectrpc.com/connect"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/gig/v1/gigv1connect"
	gigclient "git.xsenth.com/neosenth/vihi-gig-service/internal/client"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/middleware"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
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
	gigService         *service.GigService
	localizationClient *gigclient.LocalizationClient
}

func NewGigHandler(gigService *service.GigService, localizationClient *gigclient.LocalizationClient) *GigHandler {
	return &GigHandler{gigService: gigService, localizationClient: localizationClient}
}

var _ gigv1connect.GigServiceHandler = (*GigHandler)(nil)

func (h *GigHandler) setMediaTokenCookie(resp interface{ Header() http.Header }) {
	token, err := h.gigService.GenerateMediaToken()
	if err != nil || token == "" {
		return
	}
	cookie := fmt.Sprintf("vihi_media_token=%s; Path=/; Max-Age=21600; Secure; HttpOnly; SameSite=None", token)
	resp.Header().Add("Set-Cookie", cookie)
}

func (h *GigHandler) localizeGigProto(ctx context.Context, locale string, gig *gigv1.Gig) *gigv1.Gig {
	if gig == nil {
		return nil
	}
	localized := h.localizeGigProtos(ctx, locale, []*gigv1.Gig{gig})
	if len(localized) == 0 {
		return gig
	}
	return localized[0]
}

func (h *GigHandler) localizeGigProtos(ctx context.Context, locale string, gigs []*gigv1.Gig) []*gigv1.Gig {
	locale = strings.TrimSpace(locale)
	if h.localizationClient == nil || locale == "" || len(gigs) == 0 {
		return gigs
	}
	keys := make([]gigclient.LocalizationResourceKey, 0, len(gigs)*2)
	for _, gig := range gigs {
		if gig == nil || strings.TrimSpace(gig.GetId()) == "" {
			continue
		}
		keys = append(keys, gigclient.LocalizationResourceKey{
			ResourceType: "gig",
			ResourceID:   gig.GetId(),
			FieldName:    "title",
		})
		if gig.GetDescription() != nil && strings.TrimSpace(gig.GetDescription().GetSourceText()) != "" {
			keys = append(keys, gigclient.LocalizationResourceKey{
				ResourceType: "gig",
				ResourceID:   gig.GetId(),
				FieldName:    "description",
			})
		}
	}
	resolved, err := h.localizationClient.BatchResolveText(ctx, locale, keys)
	if err != nil {
		log.Printf("[gig-localization] resolve locale=%s keys=%d: %v", locale, len(keys), err)
		return gigs
	}
	for _, gig := range gigs {
		if gig == nil || strings.TrimSpace(gig.GetId()) == "" {
			continue
		}
		if title := resolved[gigclient.LocalizationResourceKey{
			ResourceType: "gig",
			ResourceID:   gig.GetId(),
			FieldName:    "title",
		}]; title != nil {
			gig.Title = title
		}
		if description := resolved[gigclient.LocalizationResourceKey{
			ResourceType: "gig",
			ResourceID:   gig.GetId(),
			FieldName:    "description",
		}]; description != nil {
			gig.Description = description
		}
	}
	return gigs
}

// localizeReceivedQuoteGigSummaries resolves translated gig titles for the
// quotes-hub received list, overwriting GigTitleLocalized in the target locale.
func (h *GigHandler) localizeReceivedQuoteGigSummaries(
	ctx context.Context,
	locale string,
	summaries []*gigv1.ReceivedQuoteGigSummary,
) []*gigv1.ReceivedQuoteGigSummary {
	locale = strings.TrimSpace(locale)
	if h.localizationClient == nil || locale == "" || len(summaries) == 0 {
		return summaries
	}
	keys := make([]gigclient.LocalizationResourceKey, 0, len(summaries))
	for _, summary := range summaries {
		if summary == nil || strings.TrimSpace(summary.GetGigId()) == "" {
			continue
		}
		keys = append(keys, gigclient.LocalizationResourceKey{
			ResourceType: "gig",
			ResourceID:   summary.GetGigId(),
			FieldName:    "title",
		})
	}
	resolved, err := h.localizationClient.BatchResolveText(ctx, locale, keys)
	if err != nil {
		log.Printf("[quote-hub-localization] resolve locale=%s keys=%d: %v", locale, len(keys), err)
		return summaries
	}
	for _, summary := range summaries {
		if summary == nil || strings.TrimSpace(summary.GetGigId()) == "" {
			continue
		}
		if title := resolved[gigclient.LocalizationResourceKey{
			ResourceType: "gig",
			ResourceID:   summary.GetGigId(),
			FieldName:    "title",
		}]; title != nil {
			summary.GigTitleLocalized = title
		}
	}
	return summaries
}

// localizeQuoteDetailView resolves translated title/description for the quote
// detail view, overwriting the localized fields in the target locale.
func (h *GigHandler) localizeQuoteDetailView(
	ctx context.Context,
	locale string,
	view *gigv1.QuoteDetailView,
) *gigv1.QuoteDetailView {
	locale = strings.TrimSpace(locale)
	if view == nil || h.localizationClient == nil || locale == "" || strings.TrimSpace(view.GetGigId()) == "" {
		return view
	}
	keys := []gigclient.LocalizationResourceKey{
		{ResourceType: "gig", ResourceID: view.GetGigId(), FieldName: "title"},
	}
	if view.GetGigDescriptionLocalized() != nil &&
		strings.TrimSpace(view.GetGigDescriptionLocalized().GetSourceText()) != "" {
		keys = append(keys, gigclient.LocalizationResourceKey{
			ResourceType: "gig",
			ResourceID:   view.GetGigId(),
			FieldName:    "description",
		})
	}
	resolved, err := h.localizationClient.BatchResolveText(ctx, locale, keys)
	if err != nil {
		log.Printf("[quote-detail-localization] resolve locale=%s gig=%s: %v", locale, view.GetGigId(), err)
		return view
	}
	if title := resolved[gigclient.LocalizationResourceKey{
		ResourceType: "gig",
		ResourceID:   view.GetGigId(),
		FieldName:    "title",
	}]; title != nil {
		view.GigTitleLocalized = title
	}
	if description := resolved[gigclient.LocalizationResourceKey{
		ResourceType: "gig",
		ResourceID:   view.GetGigId(),
		FieldName:    "description",
	}]; description != nil {
		view.GigDescriptionLocalized = description
	}
	return view
}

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

	resp := &gigv1.GetGigResponse{
		Gig: h.localizeGigProto(ctx, req.Msg.GetLocaleContext().GetLocale(), gigToProto(gig)),
	}
	// Quote eligibility is viewer-specific and best-effort: an evaluation failure
	// (e.g. verification service down) must not fail the gig read. Default stays
	// can_quote=false / UNSPECIFIED so the client falls back to a safe state.
	if userID, ok := middleware.GetUserID(ctx); ok && userID != uuid.Nil {
		reason, evalErr := h.gigService.EvaluateQuoteBlock(ctx, gig, userID)
		if evalErr != nil {
			log.Printf("[GetGig] quote eligibility eval failed (user=%s gig=%s): %v", userID, gigID, evalErr)
		} else {
			resp.QuoteBlockReason = quoteBlockReasonToProto(reason)
			resp.CanQuote = reason == service.QuoteBlockNone
		}
	}
	return connect.NewResponse(resp), nil
}

func quoteBlockReasonToProto(r service.QuoteBlockReason) gigv1.QuoteBlockReason {
	switch r {
	case service.QuoteBlockUserIsClient:
		return gigv1.QuoteBlockReason_QUOTE_BLOCK_REASON_USER_IS_CLIENT
	case service.QuoteBlockGigClosed:
		return gigv1.QuoteBlockReason_QUOTE_BLOCK_REASON_GIG_CLOSED
	case service.QuoteBlockAlreadyQuoted:
		return gigv1.QuoteBlockReason_QUOTE_BLOCK_REASON_ALREADY_QUOTED
	case service.QuoteBlockSelfieRequired:
		return gigv1.QuoteBlockReason_QUOTE_BLOCK_REASON_SELFIE_VERIFICATION_REQUIRED
	case service.QuoteBlockGovernmentIDRequired:
		return gigv1.QuoteBlockReason_QUOTE_BLOCK_REASON_GOVERNMENT_ID_VERIFICATION_REQUIRED
	case service.QuoteBlockQuotaExhausted:
		return gigv1.QuoteBlockReason_QUOTE_BLOCK_REASON_QUOTA_EXHAUSTED
	default:
		return gigv1.QuoteBlockReason_QUOTE_BLOCK_REASON_UNSPECIFIED
	}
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

	gigProtos := h.localizeGigProtos(ctx, req.Msg.GetLocaleContext().GetLocale(), gigsToProto(gigs))
	return connect.NewResponse(&gigv1.ListMyPostedGigsResponse{
		Gigs:       gigProtos,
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
		Quote: quoteToProto(quote),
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

	quotes, total, err := h.gigService.GetGigQuoteViews(
		ctx,
		gigID,
		statusFilter,
		page,
		pageSize,
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.GetGigQuotesResponse{
		Quotes:     quotes,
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
		Quotes:     quotesToProto(quotes),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

func (h *GigHandler) ListMyReceivedQuoteGigs(
	ctx context.Context,
	req *connect.Request[gigv1.ListMyReceivedQuoteGigsRequest],
) (*connect.Response[gigv1.ListMyReceivedQuoteGigsResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	page, pageSize := extractPagination(req.Msg.Pagination)
	stateFilter := ""
	if req.Msg.StateFilter != nil {
		stateFilter = service.LoadReceivedQuoteGigStateFilter(*req.Msg.StateFilter)
	}

	gigs, total, totalGigCount, pendingGigCount, err := h.gigService.ListMyReceivedQuoteGigs(
		ctx,
		userID,
		stateFilter,
		page,
		pageSize,
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.ListMyReceivedQuoteGigsResponse{
		Gigs: h.localizeReceivedQuoteGigSummaries(
			ctx,
			req.Msg.GetLocaleContext().GetLocale(),
			gigs,
		),
		Pagination:      createPaginationResponse(page, pageSize, total),
		PendingGigCount: int32(pendingGigCount),
		TotalGigCount:   totalGigCount,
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

func (h *GigHandler) BatchGetQuoteNotificationViews(
	ctx context.Context,
	req *connect.Request[gigv1.BatchGetQuoteNotificationViewsRequest],
) (*connect.Response[gigv1.BatchGetQuoteNotificationViewsResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	views, err := h.gigService.BatchGetQuoteNotificationViews(ctx, userID, req.Msg.GetQuoteIds())
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.BatchGetQuoteNotificationViewsResponse{
		Views: views,
	}), nil
}

func (h *GigHandler) GetQuoteDetailView(
	ctx context.Context,
	req *connect.Request[gigv1.GetQuoteDetailViewRequest],
) (*connect.Response[gigv1.GetQuoteDetailViewResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	quoteID, err := uuid.Parse(req.Msg.GetQuoteId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	view, err := h.gigService.GetQuoteDetailView(ctx, userID, quoteID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.GetQuoteDetailViewResponse{
		View: h.localizeQuoteDetailView(
			ctx,
			req.Msg.GetLocaleContext().GetLocale(),
			view,
		),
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
		Gig:   gigToProto(gig),
		Quote: quoteToProto(quote),
	}
	if quote.ConversationID.Valid {
		resp.ConversationId = quote.ConversationID.UUID.String()
	}

	return connect.NewResponse(resp), nil
}

func (h *GigHandler) GetWorkflowSnapshot(
	ctx context.Context,
	req *connect.Request[gigv1.GetWorkflowSnapshotRequest],
) (*connect.Response[gigv1.GetWorkflowSnapshotResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	workflowID, err := uuid.Parse(req.Msg.WorkflowInstanceId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	snapshot, gig, quote, order, err := h.gigService.GetWorkflowSnapshot(ctx, userID, workflowID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	resp := &gigv1.GetWorkflowSnapshotResponse{
		Snapshot: snapshot,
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

func (h *GigHandler) ExecuteWorkflowAction(
	ctx context.Context,
	req *connect.Request[gigv1.ExecuteWorkflowActionRequest],
) (*connect.Response[gigv1.ExecuteWorkflowActionResponse], error) {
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
	snapshot, gig, quote, order, reopened, payment, err := h.gigService.ExecuteWorkflowAction(
		ctx,
		userID,
		workflowID,
		gigID,
		quoteID,
		req.Msg.ActionType,
		req.Msg.ExpectedVersion,
		req.Msg.Reason,
		req.Msg.ReopenGig,
		req.Msg.GetCompletionOtp(),
		req.Msg.GetCompletionProofUrls(),
		req.Msg.GetProposedPrice(),
		req.Msg.GetPaymentMethod(),
		req.Msg.GetCheckoutReturnToken(),
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	resp := &gigv1.ExecuteWorkflowActionResponse{
		Snapshot: snapshot,
		Reopened: reopened,
	}
	if payment != nil {
		resp.CheckoutHandle = payment.CheckoutHandle
		resp.PaymentIntentId = payment.PaymentIntentID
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

	sourceTarget, thumbnailTarget, err := h.gigService.InitiateReviewMediaUpload(
		ctx,
		userID,
		serviceReviewUploadSpec(req.Msg.SourceSpec),
		serviceReviewUploadSpec(req.Msg.ThumbnailSpec),
		kind,
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.InitiateReviewMediaUploadResponse{
		SourceUpload: &gigv1.ReviewUploadTarget{
			UploadId:  sourceTarget.UploadID,
			UploadUrl: sourceTarget.UploadURL,
			Headers:   sourceTarget.Headers,
			ExpiresAt: sourceTarget.ExpiresAt.Unix(),
		},
		ThumbnailUpload: &gigv1.ReviewUploadTarget{
			UploadId:  thumbnailTarget.UploadID,
			UploadUrl: thumbnailTarget.UploadURL,
			Headers:   thumbnailTarget.Headers,
			ExpiresAt: thumbnailTarget.ExpiresAt.Unix(),
		},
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
	kind := reviewMediaKindFromProto(req.Msg.MediaKind)
	if kind == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid media_kind"))
	}
	confirmed, err := h.gigService.ConfirmReviewMediaUpload(
		ctx,
		userID,
		kind,
		req.Msg.SourceUploadId,
		req.Msg.SourceEtag,
		req.Msg.ThumbnailUploadId,
		req.Msg.ThumbnailEtag,
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	resp := connect.NewResponse(&gigv1.ConfirmReviewMediaUploadResponse{
		ConfirmedUploadId: confirmed.ConfirmedUploadID.String(),
		Media: &gigv1.ReviewMedia{
			Id:           confirmed.ConfirmedUploadID.String(),
			Kind:         req.Msg.MediaKind,
			SourceUrl:    confirmed.SourceURL,
			ThumbnailUrl: confirmed.ThumbnailURL,
			MimeType:     confirmed.MimeType,
			Width:        int32(confirmed.Width),
			Height:       int32(confirmed.Height),
			DurationMs:   confirmed.DurationMs,
			SortOrder:    0,
		},
	})
	h.setMediaTokenCookie(resp)
	return resp, nil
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
		req.Msg.ConfirmedUploadIds,
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	resp := connect.NewResponse(&gigv1.SubmitRatingResponse{
		Rating: ratingToProto(rating),
	})
	h.setMediaTokenCookie(resp)
	return resp, nil
}

func (h *GigHandler) UpdateRating(
	ctx context.Context,
	req *connect.Request[gigv1.UpdateRatingRequest],
) (*connect.Response[gigv1.UpdateRatingResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errutil.ErrUnauthorized)
	}

	ratingID, err := uuid.Parse(req.Msg.RatingId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid rating_id"))
	}
	rating, err := h.gigService.UpdateRating(
		ctx,
		userID,
		ratingID,
		int(req.Msg.Score),
		req.Msg.ReviewText,
		req.Msg.ConfirmedUploadIds,
		req.Msg.ConfirmedUploadIds != nil,
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	resp := connect.NewResponse(&gigv1.UpdateRatingResponse{Rating: ratingToProto(rating)})
	h.setMediaTokenCookie(resp)
	return resp, nil
}

func (h *GigHandler) DeleteRating(
	ctx context.Context,
	req *connect.Request[gigv1.DeleteRatingRequest],
) (*connect.Response[gigv1.DeleteRatingResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errutil.ErrUnauthorized)
	}
	ratingID, err := uuid.Parse(req.Msg.RatingId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid rating_id"))
	}
	if err := h.gigService.DeleteRating(ctx, userID, ratingID); err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.DeleteRatingResponse{Success: true}), nil
}

func (h *GigHandler) SetRatingFeedback(
	ctx context.Context,
	req *connect.Request[gigv1.SetRatingFeedbackRequest],
) (*connect.Response[gigv1.SetRatingFeedbackResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errutil.ErrUnauthorized)
	}
	ratingID, err := uuid.Parse(req.Msg.RatingId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid rating_id"))
	}
	feedback, err := h.gigService.SetRatingFeedback(
		ctx,
		userID,
		ratingID,
		ratingFeedbackVoteFromProto(req.Msg.Vote),
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&gigv1.SetRatingFeedbackResponse{
		Feedback: &gigv1.RatingFeedbackSummary{
			HelpfulCount:    int32(feedback.HelpfulCount),
			NotHelpfulCount: int32(feedback.NotHelpfulCount),
			ViewerVote:      ratingFeedbackVoteToProto(feedback.ViewerVote),
		},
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
	viewerID, _ := middleware.GetUserID(ctx)
	ratings, total, err := h.gigService.GetGigRatingsPaginated(ctx, viewerID, gigID, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	resp := connect.NewResponse(&gigv1.GetGigRatingsResponse{
		Ratings:    ratingsToProto(ratings),
		Pagination: createPaginationResponse(page, pageSize, total),
	})
	h.setMediaTokenCookie(resp)
	return resp, nil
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
	resp := connect.NewResponse(&gigv1.GetRatingByIdResponse{
		Rating: ratingToProto(rating),
	})
	h.setMediaTokenCookie(resp)
	return resp, nil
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
	viewerID, _ := middleware.GetUserID(ctx)
	ratings, total, err := h.gigService.GetUserRatings(
		ctx,
		viewerID,
		targetUserID,
		page,
		pageSize,
		req.Msg.ReviewsOnly,
		ratingSortOrderFromProto(req.Msg.SortOrder),
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	resp := connect.NewResponse(&gigv1.GetUserRatingsResponse{
		Ratings:    ratingsToProto(ratings),
		Pagination: createPaginationResponse(page, pageSize, total),
	})
	h.setMediaTokenCookie(resp)
	return resp, nil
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

func (h *GigHandler) GetUserGigSummary(
	ctx context.Context,
	req *connect.Request[gigv1.GetUserGigSummaryRequest],
) (*connect.Response[gigv1.GetUserGigSummaryResponse], error) {
	targetUserID, err := uuid.Parse(req.Msg.UserId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid user_id"))
	}

	summary, err := h.gigService.GetUserGigSummary(ctx, targetUserID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&gigv1.GetUserGigSummaryResponse{
		Summary: userGigSummaryToProto(summary),
	}), nil
}

func (h *GigHandler) GetMyReviewForGig(
	ctx context.Context,
	req *connect.Request[gigv1.GetMyReviewForGigRequest],
) (*connect.Response[gigv1.GetMyReviewForGigResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errutil.ErrUnauthorized)
	}
	gigID, err := uuid.Parse(req.Msg.GigId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid gig_id"))
	}
	rating, err := h.gigService.GetMyReviewForGig(ctx, userID, gigID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	resp := connect.NewResponse(&gigv1.GetMyReviewForGigResponse{
		Found:  rating != nil,
		Rating: ratingToProto(rating),
	})
	h.setMediaTokenCookie(resp)
	return resp, nil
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

	gigs, total, err := h.gigService.SearchGigs(ctx, req.Msg.Query, gigTypeStr, urgencyStr, estimatedPriceMin, estimatedPriceMax, page, pageSize)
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

func ratingSortOrderFromProto(order gigv1.RatingSortOrder) string {
	switch order {
	case gigv1.RatingSortOrder_RATING_SORT_ORDER_OLDEST:
		return models.RatingSortOrderOldest
	default:
		return models.RatingSortOrderNewest
	}
}

func reviewMediaKindFromProto(kind gigv1.ReviewMediaKind) string {
	switch kind {
	case gigv1.ReviewMediaKind_REVIEW_MEDIA_KIND_IMAGE:
		return models.ReviewMediaKindImage
	case gigv1.ReviewMediaKind_REVIEW_MEDIA_KIND_VIDEO:
		return models.ReviewMediaKindVideo
	default:
		return ""
	}
}

func ratingFeedbackVoteFromProto(vote gigv1.RatingFeedbackVote) string {
	switch vote {
	case gigv1.RatingFeedbackVote_RATING_FEEDBACK_VOTE_HELPFUL:
		return models.RatingFeedbackVoteHelpful
	case gigv1.RatingFeedbackVote_RATING_FEEDBACK_VOTE_NOT_HELPFUL:
		return models.RatingFeedbackVoteNotHelpful
	default:
		return ""
	}
}

func serviceReviewUploadSpec(spec *gigv1.ReviewUploadAssetSpec) service.ReviewUploadAssetSpec {
	if spec == nil {
		return service.ReviewUploadAssetSpec{}
	}
	return service.ReviewUploadAssetSpec{
		Filename:    spec.Filename,
		FileSize:    spec.FileSize,
		ContentType: spec.ContentType,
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
