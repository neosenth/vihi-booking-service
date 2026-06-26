package handler

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"connectrpc.com/connect"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/models"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/service"
	"git.xsenth.com/neosenth/vihi-booking-service/pkg/s3"
	bookingv1 "git.xsenth.com/neosenth/vihi-gen-go/booking/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/booking/v1/bookingv1connect"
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
	bookings       *service.BookingService
	catalog        *repository.CatalogRepository
	catalogItems   *repository.CatalogItemRepository
	banners        *repository.HomeBannerRepository
	ratings        *repository.RatingRepository
	bookingRepo    *repository.BookingRepository
	s3             *s3.Client
	mediaCDNDomain string
}

func NewInternalBookingHandler(
	bookings *service.BookingService,
	catalog *repository.CatalogRepository,
	catalogItems *repository.CatalogItemRepository,
	banners *repository.HomeBannerRepository,
	ratings *repository.RatingRepository,
	bookingRepo *repository.BookingRepository,
	s3Client *s3.Client,
	mediaCDNDomain string,
) *InternalBookingHandler {
	return &InternalBookingHandler{
		bookings:       bookings,
		catalog:        catalog,
		catalogItems:   catalogItems,
		banners:        banners,
		ratings:        ratings,
		bookingRepo:    bookingRepo,
		s3:             s3Client,
		mediaCDNDomain: mediaCDNDomain,
	}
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

// ---- Staff catalog-item management (catalog_items + combos) ----------------

// StaffListCatalogItems lists every item (active + inactive), optionally scoped
// to a subcategory (empty = all).
func (h *InternalBookingHandler) StaffListCatalogItems(ctx context.Context, req *connect.Request[bookingv1.StaffListCatalogItemsRequest]) (*connect.Response[bookingv1.StaffListCatalogItemsResponse], error) {
	items, err := h.catalogItems.ListAll(ctx, strings.TrimSpace(req.Msg.GetSubcategoryId()))
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	out := make([]*bookingv1.CatalogItem, 0, len(items))
	for _, it := range items {
		out = append(out, toProtoCatalogItem(it))
	}
	return connect.NewResponse(&bookingv1.StaffListCatalogItemsResponse{Items: out}), nil
}

// StaffUpsertCatalogItem creates (empty id) or updates (set id) a catalog item.
func (h *InternalBookingHandler) StaffUpsertCatalogItem(ctx context.Context, req *connect.Request[bookingv1.StaffUpsertCatalogItemRequest]) (*connect.Response[bookingv1.StaffUpsertCatalogItemResponse], error) {
	in := req.Msg.GetItem()
	if in == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("item is required"))
	}
	if strings.TrimSpace(in.GetName()) == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("item name is required"))
	}
	if strings.TrimSpace(in.GetSubcategoryId()) == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("subcategory_id is required"))
	}
	kind := strings.TrimSpace(in.GetKind())
	if kind != "" && kind != "service" && kind != "combo" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New(`kind must be "service" or "combo"`))
	}
	if in.GetMinPriceMinor() < 0 || in.GetMaxPriceMinor() < 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("price caps must be non-negative"))
	}
	if in.GetMaxPriceMinor() > 0 && in.GetMinPriceMinor() > in.GetMaxPriceMinor() {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("min_price_minor cannot exceed max_price_minor"))
	}
	saved, err := h.catalogItems.Upsert(ctx, catalogItemFromProto(in))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, connect.NewError(connect.CodeNotFound, errors.New("catalog item not found"))
		}
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&bookingv1.StaffUpsertCatalogItemResponse{Item: toProtoCatalogItem(*saved)}), nil
}

// StaffDeactivateCatalogItem soft-deletes an item (active=false).
func (h *InternalBookingHandler) StaffDeactivateCatalogItem(ctx context.Context, req *connect.Request[bookingv1.StaffDeactivateCatalogItemRequest]) (*connect.Response[bookingv1.StaffDeactivateCatalogItemResponse], error) {
	id := strings.TrimSpace(req.Msg.GetId())
	if id == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("id is required"))
	}
	item, err := h.catalogItems.Deactivate(ctx, id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, connect.NewError(connect.CodeNotFound, errors.New("catalog item not found"))
		}
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&bookingv1.StaffDeactivateCatalogItemResponse{Item: toProtoCatalogItem(*item)}), nil
}

// GetCatalogItems resolves items by id (active + inactive) for cross-service
// price-cap validation (user-service calls this on provider package upsert).
func (h *InternalBookingHandler) GetCatalogItems(ctx context.Context, req *connect.Request[bookingv1.GetCatalogItemsRequest]) (*connect.Response[bookingv1.GetCatalogItemsResponse], error) {
	items, err := h.catalogItems.GetByIDs(ctx, req.Msg.GetIds())
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	out := make([]*bookingv1.CatalogItem, 0, len(items))
	for _, it := range items {
		out = append(out, toProtoCatalogItem(it))
	}
	return connect.NewResponse(&bookingv1.GetCatalogItemsResponse{Items: out}), nil
}

// GetProviderStats returns authoritative rating + completed-booking stats for a
// set of providers (admin console truth-in-data). Batched: one rating-summary
// query + one completed-count query, merged by provider id.
func (h *InternalBookingHandler) GetProviderStats(ctx context.Context, req *connect.Request[bookingv1.GetProviderStatsRequest]) (*connect.Response[bookingv1.GetProviderStatsResponse], error) {
	rawIDs := req.Msg.GetProviderIds()
	ids := make([]uuid.UUID, 0, len(rawIDs))
	idStrs := make([]string, 0, len(rawIDs))
	for _, s := range rawIDs {
		id, err := uuid.Parse(strings.TrimSpace(s))
		if err != nil {
			continue // skip malformed ids rather than failing the whole batch
		}
		ids = append(ids, id)
		idStrs = append(idStrs, id.String())
	}
	if len(ids) == 0 {
		return connect.NewResponse(&bookingv1.GetProviderStatsResponse{}), nil
	}

	summaries, err := h.ratings.GetUserRatingSummaries(ctx, ids)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	completed, err := h.bookingRepo.CountCompletedByProviders(ctx, idStrs)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}

	stats := make([]*bookingv1.ProviderStats, 0, len(idStrs))
	for _, id := range idStrs {
		ps := &bookingv1.ProviderStats{ProviderId: id, CompletedBookings: completed[id]}
		if s := summaries[id]; s != nil {
			ps.AvgRating = float32(s.AvgRating)
			ps.TotalReviews = int32(s.TotalReviews)
		}
		stats = append(stats, ps)
	}
	return connect.NewResponse(&bookingv1.GetProviderStatsResponse{Stats: stats}), nil
}

// ---- Staff home-banner management (home_banners) --------------------------

// toProtoStaffBanner maps a banner row to the staff shape (public banner +
// curation-only active/schedule fields).
func toProtoStaffBanner(b models.HomeBanner) *bookingv1.StaffHomeBanner {
	out := &bookingv1.StaffHomeBanner{
		Banner: toProtoHomeBanner(b),
		Active: b.Active,
	}
	if b.StartsAt != nil {
		out.StartsAt = b.StartsAt.Unix()
	}
	if b.EndsAt != nil {
		out.EndsAt = b.EndsAt.Unix()
	}
	return out
}

// staffBannerFromProto maps an inbound staff banner to the repo model. unix=0
// means "no bound" (NULL).
func staffBannerFromProto(sb *bookingv1.StaffHomeBanner) models.HomeBanner {
	b := sb.GetBanner()
	out := models.HomeBanner{
		ID:          strings.TrimSpace(b.GetId()),
		Placement:   strings.ToUpper(strings.TrimSpace(b.GetPlacement())),
		Title:       b.GetTitle(),
		Subtitle:    b.GetSubtitle(),
		Badge:       b.GetBadge(),
		ImageURL:    b.GetImageUrl(),
		CTALabel:    b.GetCtaLabel(),
		CTADeeplink: b.GetCtaDeeplink(),
		PriceHint:   b.GetPriceHint(),
		SortOrder:   b.GetSortOrder(),
		Active:      sb.GetActive(),
	}
	if ts := sb.GetStartsAt(); ts > 0 {
		t := time.Unix(ts, 0).UTC()
		out.StartsAt = &t
	}
	if ts := sb.GetEndsAt(); ts > 0 {
		t := time.Unix(ts, 0).UTC()
		out.EndsAt = &t
	}
	return out
}

// StaffListHomeBanners returns every banner (active + inactive) for staff CMS.
func (h *InternalBookingHandler) StaffListHomeBanners(ctx context.Context, _ *connect.Request[bookingv1.StaffListHomeBannersRequest]) (*connect.Response[bookingv1.StaffListHomeBannersResponse], error) {
	rows, err := h.banners.ListAll(ctx)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	out := make([]*bookingv1.StaffHomeBanner, 0, len(rows))
	for _, b := range rows {
		out = append(out, toProtoStaffBanner(b))
	}
	return connect.NewResponse(&bookingv1.StaffListHomeBannersResponse{Banners: out}), nil
}

// StaffUpsertHomeBanner creates (empty id) or updates (set id) a banner.
func (h *InternalBookingHandler) StaffUpsertHomeBanner(ctx context.Context, req *connect.Request[bookingv1.StaffUpsertHomeBannerRequest]) (*connect.Response[bookingv1.StaffUpsertHomeBannerResponse], error) {
	sb := req.Msg.GetBanner()
	if sb == nil || sb.GetBanner() == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("banner is required"))
	}
	if strings.TrimSpace(sb.GetBanner().GetPlacement()) == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("placement is required"))
	}
	saved, err := h.banners.Upsert(ctx, staffBannerFromProto(sb))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, connect.NewError(connect.CodeNotFound, errors.New("banner not found"))
		}
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&bookingv1.StaffUpsertHomeBannerResponse{
		Banner: toProtoStaffBanner(*saved),
	}), nil
}

// StaffDeactivateHomeBanner soft-deletes a banner (active=false).
func (h *InternalBookingHandler) StaffDeactivateHomeBanner(ctx context.Context, req *connect.Request[bookingv1.StaffDeactivateHomeBannerRequest]) (*connect.Response[bookingv1.StaffDeactivateHomeBannerResponse], error) {
	id := strings.TrimSpace(req.Msg.GetBannerId())
	if id == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("banner_id is required"))
	}
	b, err := h.banners.Deactivate(ctx, id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, connect.NewError(connect.CodeNotFound, errors.New("banner not found"))
		}
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&bookingv1.StaffDeactivateHomeBannerResponse{
		Banner: toProtoStaffBanner(*b),
	}), nil
}

// ---- Staff catalog/banner image upload (presigned PUT to R2) ---------------

// allowedCatalogImageTypes gates curated image uploads to web-friendly formats.
var allowedCatalogImageTypes = map[string]bool{
	"image/jpeg": true,
	"image/png":  true,
	"image/webp": true,
}

const maxCatalogImageBytes = 8 << 20 // 8 MiB

// buildCDNURL turns a stored object key into its public CDN URL (no token; the
// client appends its own media token / proxies via admin-service /cdn).
func (h *InternalBookingHandler) buildCDNURL(key string) string {
	return fmt.Sprintf("https://%s/%s", strings.TrimSuffix(h.mediaCDNDomain, "/"), strings.TrimPrefix(key, "/"))
}

// StaffInitiateCatalogMediaUpload mints a presigned PUT URL for a curated
// catalog/banner image.
func (h *InternalBookingHandler) StaffInitiateCatalogMediaUpload(ctx context.Context, req *connect.Request[bookingv1.StaffInitiateCatalogMediaUploadRequest]) (*connect.Response[bookingv1.StaffInitiateCatalogMediaUploadResponse], error) {
	if h.s3 == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("media upload not configured"))
	}
	ct := strings.ToLower(strings.TrimSpace(req.Msg.GetContentType()))
	if !allowedCatalogImageTypes[ct] {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("content_type must be image/jpeg, image/png, or image/webp"))
	}
	if sz := req.Msg.GetFileSize(); sz > maxCatalogImageBytes {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("file exceeds %d bytes", maxCatalogImageBytes))
	}
	purpose := strings.ToLower(strings.TrimSpace(req.Msg.GetPurpose()))
	res, err := h.s3.GenerateCatalogMediaUploadURL(ctx, purpose, req.Msg.GetFilename(), ct)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	return connect.NewResponse(&bookingv1.StaffInitiateCatalogMediaUploadResponse{
		UploadUrl: res.UploadURL,
		Headers:   res.Headers,
		UploadId:  res.S3Key, // the object key; echoed back to Confirm
		ExpiresAt: res.ExpiresAt.Unix(),
	}), nil
}

// StaffConfirmCatalogMediaUpload verifies the object landed in R2 and returns
// the CDN URL to persist on the category/banner.
func (h *InternalBookingHandler) StaffConfirmCatalogMediaUpload(ctx context.Context, req *connect.Request[bookingv1.StaffConfirmCatalogMediaUploadRequest]) (*connect.Response[bookingv1.StaffConfirmCatalogMediaUploadResponse], error) {
	if h.s3 == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("media upload not configured"))
	}
	key := strings.TrimSpace(req.Msg.GetUploadId())
	if key == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("upload_id is required"))
	}
	if !strings.HasPrefix(key, "catalog/categories/") && !strings.HasPrefix(key, "catalog/banners/") && !strings.HasPrefix(key, "catalog/cities/") {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("upload_id is not a catalog media key"))
	}
	if _, err := h.s3.HeadObject(ctx, h.s3.GetMediaBucket(), key); err != nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("uploaded object not found"))
	}
	return connect.NewResponse(&bookingv1.StaffConfirmCatalogMediaUploadResponse{
		ImageUrl: h.buildCDNURL(key),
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
