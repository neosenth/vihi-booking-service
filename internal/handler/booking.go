package handler

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"time"

	"connectrpc.com/connect"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/client"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/middleware"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/models"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-booking-service/internal/service"
	bookingv1 "git.xsenth.com/neosenth/vihi-gen-go/booking/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/booking/v1/bookingv1connect"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	userv1 "git.xsenth.com/neosenth/vihi-gen-go/user/v1"
	"github.com/google/uuid"
)

// Service name + handler constructor for booking.v1.
const BookingServiceName = bookingv1connect.BookingServiceName

var NewBookingServiceHandler = bookingv1connect.NewBookingServiceHandler

const (
	defaultOpenMinute  = 540  // 09:00
	defaultCloseMinute = 1140 // 19:00
	slotGranularityMin = 30
	defaultDurationMin = 60 // TODO(phase2-C): replace with the chosen ServicePackage.duration_minutes

	topProsDefaultLimit = 10 // Home "Top pros near you" rail size
	topProsMaxLimit     = 30
)

// providerLocation is the assumed provider-local timezone for slot math until
// per-provider timezones exist. TODO(phase2-C): store/resolve provider tz.
var providerLocation = func() *time.Location {
	if loc, err := time.LoadLocation("Asia/Kolkata"); err == nil {
		return loc
	}
	return time.UTC
}()

// BookingHandler implements booking.v1.BookingService. Increment A: catalog
// browse + scheduling are live; lifecycle/pros/ratings are stubbed.
type BookingHandler struct {
	catalog      *repository.CatalogRepository
	catalogItems *repository.CatalogItemRepository
	hours        *repository.WorkingHoursRepository
	users        *client.UserClient
	ratings      *repository.RatingRepository
	bookings     *service.BookingService
	bookingRepo  *repository.BookingRepository
	cart         *repository.CartRepository
	banners      *repository.HomeBannerRepository
	searchHints  []string
	defaultCity  string
}

func NewBookingHandler(
	catalog *repository.CatalogRepository,
	catalogItems *repository.CatalogItemRepository,
	hours *repository.WorkingHoursRepository,
	users *client.UserClient,
	ratings *repository.RatingRepository,
	bookings *service.BookingService,
	bookingRepo *repository.BookingRepository,
	cart *repository.CartRepository,
	banners *repository.HomeBannerRepository,
	searchHints []string,
	defaultCity string,
) *BookingHandler {
	return &BookingHandler{
		catalog:      catalog,
		catalogItems: catalogItems,
		hours:        hours,
		users:        users,
		ratings:      ratings,
		bookings:     bookings,
		bookingRepo:  bookingRepo,
		cart:         cart,
		banners:      banners,
		searchHints:  searchHints,
		defaultCity:  defaultCity,
	}
}

var _ bookingv1connect.BookingServiceHandler = (*BookingHandler)(nil)

func bookingStyleFromDB(s string) bookingv1.BookingStyle {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "INSTANT_SLOT":
		return bookingv1.BookingStyle_BOOKING_STYLE_INSTANT_SLOT
	default:
		return bookingv1.BookingStyle_BOOKING_STYLE_UNSPECIFIED
	}
}

func toProtoCategory(c models.ServiceCategory) *bookingv1.ServiceCategory {
	parent := ""
	if c.ParentID.Valid {
		parent = c.ParentID.String
	}
	return &bookingv1.ServiceCategory{
		Id:           c.ID,
		ParentId:     parent,
		Name:         c.Name,
		Slug:         c.Slug,
		Icon:         c.Icon,
		ImageUrl:     c.ImageURL,
		Tagline:      c.Tagline,
		SortOrder:    c.SortOrder,
		BookingStyle: bookingStyleFromDB(c.BookingStyle),
		Active:       c.Active,
	}
}

// ---- Catalog (browse) -----------------------------------------------------

func (h *BookingHandler) ListServiceCategories(ctx context.Context, _ *connect.Request[bookingv1.ListServiceCategoriesRequest]) (*connect.Response[bookingv1.ListServiceCategoriesResponse], error) {
	cats, err := h.catalog.ListAll(ctx)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	out := make([]*bookingv1.ServiceCategory, 0, len(cats))
	for _, c := range cats {
		out = append(out, toProtoCategory(c))
	}
	return connect.NewResponse(&bookingv1.ListServiceCategoriesResponse{Categories: out}), nil
}

func (h *BookingHandler) ListServicesInCategory(ctx context.Context, req *connect.Request[bookingv1.ListServicesInCategoryRequest]) (*connect.Response[bookingv1.ListServicesInCategoryResponse], error) {
	catID := strings.TrimSpace(req.Msg.GetCategoryId())
	if catID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("category_id is required"))
	}
	cat, err := h.catalog.GetByID(ctx, catID)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	if cat == nil {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("category not found"))
	}
	subs, err := h.catalog.ListByParent(ctx, catID)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	out := make([]*bookingv1.ServiceCategory, 0, len(subs))
	for _, s := range subs {
		out = append(out, toProtoCategory(s))
	}
	return connect.NewResponse(&bookingv1.ListServicesInCategoryResponse{
		Category:      toProtoCategory(*cat),
		Subcategories: out,
	}), nil
}

func toProtoCatalogItem(it models.CatalogItem) *bookingv1.CatalogItem {
	members := make([]*bookingv1.CatalogComboMember, 0, len(it.Members))
	for _, m := range it.Members {
		members = append(members, &bookingv1.CatalogComboMember{
			MemberSubcategoryId: m.MemberSubcategoryID,
			SortOrder:           m.SortOrder,
		})
	}
	return &bookingv1.CatalogItem{
		Id:                     it.ID,
		SubcategoryId:          it.SubcategoryID,
		Kind:                   it.Kind,
		Name:                   it.Name,
		Description:            it.Description,
		DefaultDurationMinutes: it.DefaultDurationMinutes,
		SuggestedPriceMinor:    it.SuggestedPriceMinor,
		MinPriceMinor:          it.MinPriceMinor,
		MaxPriceMinor:          it.MaxPriceMinor,
		CompareAtMinor:         it.CompareAtMinor,
		Perks:                  append([]string(nil), it.Perks...),
		ImageUrl:               it.ImageURL,
		SortOrder:              it.SortOrder,
		Active:                 it.Active,
		Members:                members,
	}
}

// catalogItemFromProto maps the wire item to the storage model (combo members
// included; the repo only persists them for kind="combo").
func catalogItemFromProto(in *bookingv1.CatalogItem) models.CatalogItem {
	members := make([]models.CatalogComboMember, 0, len(in.GetMembers()))
	for _, m := range in.GetMembers() {
		members = append(members, models.CatalogComboMember{
			MemberSubcategoryID: strings.TrimSpace(m.GetMemberSubcategoryId()),
			SortOrder:           m.GetSortOrder(),
		})
	}
	kind := strings.TrimSpace(in.GetKind())
	if kind == "" {
		kind = "service"
	}
	return models.CatalogItem{
		ID:                     strings.TrimSpace(in.GetId()),
		SubcategoryID:          strings.TrimSpace(in.GetSubcategoryId()),
		Kind:                   kind,
		Name:                   strings.TrimSpace(in.GetName()),
		Description:            in.GetDescription(),
		DefaultDurationMinutes: in.GetDefaultDurationMinutes(),
		SuggestedPriceMinor:    in.GetSuggestedPriceMinor(),
		MinPriceMinor:          in.GetMinPriceMinor(),
		MaxPriceMinor:          in.GetMaxPriceMinor(),
		CompareAtMinor:         in.GetCompareAtMinor(),
		Perks:                  in.GetPerks(),
		ImageURL:               strings.TrimSpace(in.GetImageUrl()),
		SortOrder:              in.GetSortOrder(),
		Active:                 in.GetActive(),
		Members:                members,
	}
}

// ListCatalogItems returns the active standardized package-types + combos under a
// subcategory (public browse + provider attach).
func (h *BookingHandler) ListCatalogItems(ctx context.Context, req *connect.Request[bookingv1.ListCatalogItemsRequest]) (*connect.Response[bookingv1.ListCatalogItemsResponse], error) {
	subID := strings.TrimSpace(req.Msg.GetSubcategoryId())
	if subID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("subcategory_id is required"))
	}
	items, err := h.catalogItems.ListActiveBySubcategory(ctx, subID)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	out := make([]*bookingv1.CatalogItem, 0, len(items))
	for _, it := range items {
		out = append(out, toProtoCatalogItem(it))
	}
	return connect.NewResponse(&bookingv1.ListCatalogItemsResponse{Items: out}), nil
}

// ---- Home content ---------------------------------------------------------

// toProtoHomeBanner maps a banner row to the public (client-facing) shape. The
// curation-only fields (active + schedule) are intentionally dropped.
func toProtoHomeBanner(b models.HomeBanner) *bookingv1.HomeBanner {
	return &bookingv1.HomeBanner{
		Id:          b.ID,
		Placement:   b.Placement,
		Title:       b.Title,
		Subtitle:    b.Subtitle,
		Badge:       b.Badge,
		ImageUrl:    b.ImageURL,
		CtaLabel:    b.CTALabel,
		CtaDeeplink: b.CTADeeplink,
		PriceHint:   b.PriceHint,
		SortOrder:   b.SortOrder,
	}
}

// ListHomeBanners returns the active, in-window home banners plus the dynamic
// home config (search hints + fallback city) so the app hydrates the whole
// dynamic home surface in one round trip. Unauthenticated (browse before login).
func (h *BookingHandler) ListHomeBanners(ctx context.Context, _ *connect.Request[bookingv1.ListHomeBannersRequest]) (*connect.Response[bookingv1.ListHomeBannersResponse], error) {
	rows, err := h.banners.ListActive(ctx)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	out := make([]*bookingv1.HomeBanner, 0, len(rows))
	for _, b := range rows {
		out = append(out, toProtoHomeBanner(b))
	}
	return connect.NewResponse(&bookingv1.ListHomeBannersResponse{
		Banners: out,
		Config: &bookingv1.HomeConfig{
			SearchHints: h.searchHints,
			DefaultCity: h.defaultCity,
		},
	}), nil
}

// ---- Scheduling / availability --------------------------------------------

func workingHoursProto(rows []models.ProviderWorkingHours) *bookingv1.WorkingHours {
	byDay := make(map[int16]models.ProviderWorkingHours, len(rows))
	for _, r := range rows {
		byDay[r.Weekday] = r
	}
	days := make([]*bookingv1.WorkingHoursDay, 0, 7)
	for wd := int16(0); wd < 7; wd++ {
		if r, ok := byDay[wd]; ok {
			days = append(days, &bookingv1.WorkingHoursDay{
				Weekday:     int32(wd),
				Open:        r.IsOpen,
				OpenMinute:  r.OpenMinute,
				CloseMinute: r.CloseMinute,
			})
		} else {
			days = append(days, &bookingv1.WorkingHoursDay{
				Weekday:     int32(wd),
				Open:        true,
				OpenMinute:  defaultOpenMinute,
				CloseMinute: defaultCloseMinute,
			})
		}
	}
	return &bookingv1.WorkingHours{Days: days}
}

func (h *BookingHandler) GetMyWorkingHours(ctx context.Context, _ *connect.Request[bookingv1.GetMyWorkingHoursRequest]) (*connect.Response[bookingv1.GetMyWorkingHoursResponse], error) {
	uid := middleware.MustGetUserID(ctx)
	if uid == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	rows, err := h.hours.GetForProvider(ctx, uid.String())
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&bookingv1.GetMyWorkingHoursResponse{WorkingHours: workingHoursProto(rows)}), nil
}

func (h *BookingHandler) SetMyWorkingHours(ctx context.Context, req *connect.Request[bookingv1.SetMyWorkingHoursRequest]) (*connect.Response[bookingv1.SetMyWorkingHoursResponse], error) {
	uid := middleware.MustGetUserID(ctx)
	if uid == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	wh := req.Msg.GetWorkingHours()
	if wh == nil || len(wh.GetDays()) == 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("working_hours.days is required"))
	}
	days := make([]models.ProviderWorkingHours, 0, len(wh.GetDays()))
	for _, d := range wh.GetDays() {
		wd := d.GetWeekday()
		if wd < 0 || wd > 6 {
			return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid weekday %d", wd))
		}
		om, cm := d.GetOpenMinute(), d.GetCloseMinute()
		if d.GetOpen() && (om < 0 || cm > 1440 || om >= cm) {
			return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid open/close minutes for weekday %d", wd))
		}
		days = append(days, models.ProviderWorkingHours{
			ProviderID:  uid.String(),
			Weekday:     int16(wd),
			IsOpen:      d.GetOpen(),
			OpenMinute:  om,
			CloseMinute: cm,
		})
	}
	if err := h.hours.Upsert(ctx, uid.String(), days); err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	rows, err := h.hours.GetForProvider(ctx, uid.String())
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&bookingv1.SetMyWorkingHoursResponse{WorkingHours: workingHoursProto(rows)}), nil
}

func (h *BookingHandler) GetProAvailability(ctx context.Context, req *connect.Request[bookingv1.GetProAvailabilityRequest]) (*connect.Response[bookingv1.GetProAvailabilityResponse], error) {
	providerID := strings.TrimSpace(req.Msg.GetProviderId())
	if providerID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("provider_id is required"))
	}
	from, err := time.ParseInLocation("2006-01-02", req.Msg.GetDateFrom(), providerLocation)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("date_from must be YYYY-MM-DD"))
	}
	to, err := time.ParseInLocation("2006-01-02", req.Msg.GetDateTo(), providerLocation)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("date_to must be YYYY-MM-DD"))
	}
	if to.Before(from) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("date_to is before date_from"))
	}
	if to.Sub(from) > 31*24*time.Hour {
		to = from.AddDate(0, 0, 31)
	}

	rows, err := h.hours.GetForProvider(ctx, providerID)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	byWeekday := make(map[int32]*bookingv1.WorkingHoursDay, 7)
	for _, d := range workingHoursProto(rows).GetDays() {
		byWeekday[d.GetWeekday()] = d
	}

	// Resolve the real service duration from the requested package (owned by
	// user-service); fall back to the default if unknown. TODO(buffer): once a
	// per-service/provider buffer field exists, pad busy intervals + the slot
	// end by it — deferred per product decision.
	durationMin := int32(defaultDurationMin)
	if pkgID := strings.TrimSpace(req.Msg.GetPackageId()); pkgID != "" {
		if sf, sErr := h.users.GetProviderStorefront(ctx, providerID); sErr == nil {
			for _, p := range sf.GetPackages() {
				if p.GetId() == pkgID && p.GetDurationMinutes() > 0 {
					durationMin = p.GetDurationMinutes()
					break
				}
			}
		}
	}

	// Subtract already-booked time: any candidate slot that overlaps an active
	// booking is dropped so booked times disappear from availability.
	var busy []models.BusyInterval
	if providerUUID, pErr := uuid.Parse(providerID); pErr == nil && h.bookingRepo != nil {
		windowFrom := time.Date(from.Year(), from.Month(), from.Day(), 0, 0, 0, 0, providerLocation).UnixMilli()
		windowTo := time.Date(to.Year(), to.Month(), to.Day(), 0, 0, 0, 0, providerLocation).AddDate(0, 0, 1).UnixMilli()
		if intervals, bErr := h.bookingRepo.ListBusyIntervals(ctx, providerUUID, windowFrom, windowTo); bErr == nil {
			busy = intervals
		}
	}

	var out []*bookingv1.DayAvailability
	for d := from; !d.After(to); d = d.AddDate(0, 0, 1) {
		// time.Weekday: Sunday=0..Saturday=6, matching the proto convention.
		wd := byWeekday[int32(d.Weekday())]
		day := &bookingv1.DayAvailability{
			Date: d.Format("2006-01-02"),
			Open: wd != nil && wd.GetOpen(),
		}
		if day.Open {
			midnight := time.Date(d.Year(), d.Month(), d.Day(), 0, 0, 0, 0, providerLocation)
			for m := wd.GetOpenMinute(); m+durationMin <= wd.GetCloseMinute(); m += slotGranularityMin {
				start := midnight.Add(time.Duration(m) * time.Minute)
				end := start.Add(time.Duration(durationMin) * time.Minute)
				startMs, endMs := start.UnixMilli(), end.UnixMilli()
				if overlapsBusy(startMs, endMs, busy) {
					continue
				}
				day.Slots = append(day.Slots, &bookingv1.TimeSlot{
					Start: startMs,
					End:   endMs,
				})
			}
		}
		out = append(out, day)
	}
	return connect.NewResponse(&bookingv1.GetProAvailabilityResponse{Days: out}), nil
}

// overlapsBusy reports whether the half-open [startMs, endMs) candidate slot
// intersects any busy interval.
func overlapsBusy(startMs, endMs int64, busy []models.BusyInterval) bool {
	for _, b := range busy {
		if startMs < b.EndMs && b.StartMs < endMs {
			return true
		}
	}
	return false
}

// ---- Stubs: filled in later Phase-2 increments ----------------------------

func unimplemented(name string) error {
	return connect.NewError(connect.CodeUnimplemented, fmt.Errorf("%s: implemented in a later Phase-2 increment", name))
}

const (
	prosFetchCap        = 200
	prosFetchMaxPages   = 5 // safety bound on paging user-service to reach prosFetchCap
	defaultProsPageSize = 20
	maxProsPageSize     = 50
)

// ListProsForService lists LIVE pros offering the subcategory (provider + package
// from user-service), layering booking-service ratings and applying ProSort. The
// candidate set is fetched (capped) then sorted + paginated here so the sort is
// global, not per-page.
func (h *BookingHandler) ListProsForService(ctx context.Context, req *connect.Request[bookingv1.ListProsForServiceRequest]) (*connect.Response[bookingv1.ListProsForServiceResponse], error) {
	subcategoryID := strings.TrimSpace(req.Msg.GetSubcategoryId())
	if subcategoryID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("subcategory_id is required"))
	}
	page, pageSize := normalizeProsPage(req.Msg.GetPagination())

	// Fetch up to prosFetchCap candidates so the global ProSort below is correct.
	// user-service clamps page size to its own max, so page through until we reach
	// the cap or run out of results.
	var ios []*userv1.InternalProviderOffer
	var total int64
	for fetchPage := int32(1); int32(len(ios)) < prosFetchCap && fetchPage <= prosFetchMaxPages; fetchPage++ {
		resp, err := h.users.ListProvidersForService(ctx, subcategoryID, req.Msg.GetLat(), req.Msg.GetLng(), req.Msg.GetRadiusKm(), fetchPage, prosFetchCap)
		if err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
		if fetchPage == 1 {
			total = resp.GetPagination().GetTotalItems()
		}
		ios = append(ios, resp.GetOffers()...)
		if len(resp.GetOffers()) == 0 || !resp.GetPagination().GetHasNext() {
			break
		}
	}
	if int32(len(ios)) >= prosFetchCap {
		log.Printf("[ListProsForService] candidate set hit fetch cap %d for subcategory=%s; global sort limited to top candidates", prosFetchCap, subcategoryID)
	}

	// Batch the rating summaries in ONE query instead of one per provider (N+1).
	provIDs := make([]uuid.UUID, 0, len(ios))
	for _, io := range ios {
		if p := io.GetProvider(); p != nil {
			if id, pErr := uuid.Parse(p.GetId()); pErr == nil {
				provIDs = append(provIDs, id)
			}
		}
	}
	summaries := map[string]*models.UserRatingSummary{}
	if h.ratings != nil && len(provIDs) > 0 {
		if m, sErr := h.ratings.GetUserRatingSummaries(ctx, provIDs); sErr == nil {
			summaries = m
		}
	}

	all := make([]*bookingv1.ProServiceOffer, 0, len(ios))
	for _, io := range ios {
		provider := io.GetProvider()
		offer := &bookingv1.ProServiceOffer{
			Provider:   provider,
			Package:    io.GetPackage(),
			DistanceKm: io.GetDistanceKm(),
		}
		if provider != nil {
			if sum := summaries[provider.GetId()]; sum != nil {
				offer.AvgRating = float32(sum.AvgRating)
				offer.TotalReviews = int32(sum.TotalReviews)
			}
			offer.CompletedBookings = int32(provider.GetProviderProfile().GetCompletedBookingsCount())
		}
		all = append(all, offer)
	}
	sortProServiceOffers(all, req.Msg.GetSort())

	if total == 0 {
		total = int64(len(all))
	}
	offset := int((page - 1) * pageSize)
	pageItems := paginateOffers(all, offset, int(pageSize))
	var totalPages int32
	if pageSize > 0 {
		totalPages = int32((total + int64(pageSize) - 1) / int64(pageSize))
	}
	return connect.NewResponse(&bookingv1.ListProsForServiceResponse{
		Offers: pageItems,
		Pagination: &commonv1.PaginationResponse{
			Page:        page,
			PageSize:    pageSize,
			TotalItems:  total,
			TotalPages:  totalPages,
			HasNext:     page < totalPages,
			HasPrevious: page > 1,
		},
	}), nil
}

// ListTopPros powers the Home "Top pros near you" rail. It blends user-service
// geo/services (ListNearbyProviders) with booking-owned ratings (GetUserRatingSummaries)
// + authoritative completed jobs (CountCompletedByProviders), resolves subcategory
// ids to display names, and ranks by rating then jobs.
func (h *BookingHandler) ListTopPros(ctx context.Context, req *connect.Request[bookingv1.ListTopProsRequest]) (*connect.Response[bookingv1.ListTopProsResponse], error) {
	limit := req.Msg.GetLimit()
	if limit <= 0 || limit > topProsMaxLimit {
		limit = topProsDefaultLimit
	}
	// Over-fetch so the rating/jobs re-rank below picks the genuine best, not just
	// the nearest. user-service already applied the radius/city coverage filter.
	fetch := limit * 3
	if fetch > topProsMaxLimit*3 {
		fetch = topProsMaxLimit * 3
	}
	resp, err := h.users.ListNearbyProviders(ctx, req.Msg.GetLat(), req.Msg.GetLng(), req.Msg.GetRadiusKm(), fetch)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	nearby := resp.GetProviders()
	if len(nearby) == 0 {
		return connect.NewResponse(&bookingv1.ListTopProsResponse{}), nil
	}

	provIDs := make([]uuid.UUID, 0, len(nearby))
	provIDStrings := make([]string, 0, len(nearby))
	for _, n := range nearby {
		if p := n.GetProvider(); p != nil {
			provIDStrings = append(provIDStrings, p.GetId())
			if id, pErr := uuid.Parse(p.GetId()); pErr == nil {
				provIDs = append(provIDs, id)
			}
		}
	}

	// Ratings (avg + reviews) — booking-owned.
	summaries := map[string]*models.UserRatingSummary{}
	if h.ratings != nil && len(provIDs) > 0 {
		if m, sErr := h.ratings.GetUserRatingSummaries(ctx, provIDs); sErr == nil {
			summaries = m
		}
	}
	// Authoritative completed-job counts — booking-owned.
	completed := map[string]int64{}
	if h.bookingRepo != nil && len(provIDStrings) > 0 {
		if m, cErr := h.bookingRepo.CountCompletedByProviders(ctx, provIDStrings); cErr == nil {
			completed = m
		}
	}
	// subcategory_id → display name (booking owns the taxonomy).
	nameByID := map[string]string{}
	if cats, cErr := h.catalog.ListAll(ctx); cErr == nil {
		for _, c := range cats {
			nameByID[c.ID] = c.Name
		}
	}

	cards := make([]*bookingv1.HomeProCard, 0, len(nearby))
	for _, n := range nearby {
		provider := n.GetProvider()
		if provider == nil {
			continue
		}
		card := &bookingv1.HomeProCard{
			Provider:    provider,
			DistanceKm:  n.GetDistanceKm(),
			TopServices: resolveTopServices(n, nameByID),
		}
		if sum := summaries[provider.GetId()]; sum != nil {
			card.AvgRating = float32(sum.AvgRating)
			card.TotalReviews = int32(sum.TotalReviews)
		}
		if c, ok := completed[provider.GetId()]; ok {
			card.CompletedJobs = int32(c)
		} else {
			// Fall back to the denormalized profile counter when there are no
			// booking-service rows yet (e.g. freshly seeded pros).
			card.CompletedJobs = int32(provider.GetProviderProfile().GetCompletedBookingsCount())
		}
		cards = append(cards, card)
	}

	// Rank: highest rating, then most jobs, then nearest. Take the top `limit`.
	sort.SliceStable(cards, func(i, j int) bool {
		if cards[i].GetAvgRating() != cards[j].GetAvgRating() {
			return cards[i].GetAvgRating() > cards[j].GetAvgRating()
		}
		if cards[i].GetCompletedJobs() != cards[j].GetCompletedJobs() {
			return cards[i].GetCompletedJobs() > cards[j].GetCompletedJobs()
		}
		return cards[i].GetDistanceKm() < cards[j].GetDistanceKm()
	})
	if int32(len(cards)) > limit {
		cards = cards[:limit]
	}
	return connect.NewResponse(&bookingv1.ListTopProsResponse{Pros: cards}), nil
}

// resolveTopServices prefers booking-owned subcategory display names, falling
// back to the provider's package titles when an id can't be resolved.
func resolveTopServices(n *userv1.NearbyProvider, nameByID map[string]string) []string {
	out := make([]string, 0, len(n.GetTopSubcategoryIds()))
	for _, id := range n.GetTopSubcategoryIds() {
		if name := strings.TrimSpace(nameByID[id]); name != "" {
			out = append(out, name)
		}
	}
	if len(out) > 0 {
		return out
	}
	return n.GetTopServiceNames()
}

// GetProStorefront returns the pro's public profile + active packages
// (user-service) plus the booking-service rating summary + recent reviews.
func (h *BookingHandler) GetProStorefront(ctx context.Context, req *connect.Request[bookingv1.GetProStorefrontRequest]) (*connect.Response[bookingv1.GetProStorefrontResponse], error) {
	providerID := strings.TrimSpace(req.Msg.GetProviderId())
	if providerID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("provider_id is required"))
	}
	resp, err := h.users.GetProviderStorefront(ctx, providerID)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	out := &bookingv1.GetProStorefrontResponse{
		Provider: resp.GetProvider(),
		Packages: resp.GetPackages(),
	}
	if sum, sErr := h.ratingSummary(ctx, providerID); sErr == nil {
		out.RatingSummary = sum
	}
	if id, pErr := uuid.Parse(providerID); pErr == nil && h.ratings != nil {
		ratings, _, rErr := h.ratings.GetByRatedUserIDPaginated(ctx, id, 1, 10, true, models.RatingSortOrderNewest)
		if rErr == nil {
			for _, r := range ratings {
				out.RecentReviews = append(out.RecentReviews, bookingRatingToProto(r))
			}
		}
	}
	return connect.NewResponse(out), nil
}

// ratingSummary maps the booking-service rating summary for a user into proto
// (nil when ratings storage is unavailable or the id is invalid).
func (h *BookingHandler) ratingSummary(ctx context.Context, userID string) (*bookingv1.UserRatingSummary, error) {
	if h.ratings == nil {
		return nil, nil
	}
	id, err := uuid.Parse(userID)
	if err != nil {
		return nil, err
	}
	s, err := h.ratings.GetUserRatingSummary(ctx, id)
	if err != nil {
		return nil, err
	}
	if s == nil {
		return nil, nil
	}
	return &bookingv1.UserRatingSummary{
		UserId:       userID,
		AvgRating:    float32(s.AvgRating),
		TotalRatings: int32(s.TotalRatings),
		TotalReviews: int32(s.TotalReviews),
		Distribution: &bookingv1.RatingDistribution{
			FiveStar:  int32(s.FiveStarCount),
			FourStar:  int32(s.FourStarCount),
			ThreeStar: int32(s.ThreeStarCount),
			TwoStar:   int32(s.TwoStarCount),
			OneStar:   int32(s.OneStarCount),
		},
	}, nil
}

func bookingRatingToProto(r *models.Rating) *bookingv1.Rating {
	if r == nil {
		return nil
	}
	out := &bookingv1.Rating{
		Id:          r.ID.String(),
		RaterId:     r.RaterID.String(),
		RatedUserId: r.RatedUserID.String(),
		RaterRole:   r.RaterRole,
		Score:       int32(r.Score),
		ReviewText:  r.ReviewText.String,
		CreatedAt:   r.CreatedAt.UnixMilli(),
	}
	if r.BookingID.Valid {
		out.BookingId = r.BookingID.UUID.String()
	}
	if r.Rater != nil {
		out.Rater = &userv1.UserSummary{
			Id:          r.Rater.UserID.String(),
			Username:    r.Rater.Username,
			DisplayName: r.Rater.DisplayName,
			AvatarUrl:   r.Rater.AvatarURL,
		}
	}
	return out
}

func normalizeProsPage(p *commonv1.PaginationRequest) (int32, int32) {
	page := int32(1)
	pageSize := int32(defaultProsPageSize)
	if p != nil {
		if p.GetPage() > 0 {
			page = p.GetPage()
		}
		if p.GetPageSize() > 0 {
			pageSize = p.GetPageSize()
		}
	}
	if pageSize > maxProsPageSize {
		pageSize = maxProsPageSize
	}
	return page, pageSize
}

func paginateOffers(offers []*bookingv1.ProServiceOffer, offset, limit int) []*bookingv1.ProServiceOffer {
	if offset < 0 {
		offset = 0
	}
	if offset >= len(offers) {
		return nil
	}
	end := len(offers)
	if limit > 0 && offset+limit < end {
		end = offset + limit
	}
	return offers[offset:end]
}

func sortProServiceOffers(offers []*bookingv1.ProServiceOffer, s bookingv1.ProSort) {
	switch s {
	case bookingv1.ProSort_PRO_SORT_NEAREST:
		sort.SliceStable(offers, func(i, j int) bool { return offers[i].GetDistanceKm() < offers[j].GetDistanceKm() })
	case bookingv1.ProSort_PRO_SORT_TOP_RATED:
		sort.SliceStable(offers, func(i, j int) bool { return offers[i].GetAvgRating() > offers[j].GetAvgRating() })
	case bookingv1.ProSort_PRO_SORT_PRICE_LOW_HIGH:
		sort.SliceStable(offers, func(i, j int) bool {
			return offers[i].GetPackage().GetPriceMinor() < offers[j].GetPackage().GetPriceMinor()
		})
	default: // RECOMMENDED / UNSPECIFIED → most completed bookings first
		sort.SliceStable(offers, func(i, j int) bool { return offers[i].GetCompletedBookings() > offers[j].GetCompletedBookings() })
	}
}

// ---- Booking lifecycle (escrow-backed; no chat coupling) ------------------

func bookingStatusToProto(s string) bookingv1.BookingStatus {
	switch s {
	case models.BookingStatusPendingPayment:
		return bookingv1.BookingStatus_BOOKING_STATUS_PENDING_PAYMENT
	case models.BookingStatusConfirmed:
		return bookingv1.BookingStatus_BOOKING_STATUS_CONFIRMED
	case models.BookingStatusProEnroute:
		return bookingv1.BookingStatus_BOOKING_STATUS_PRO_ENROUTE
	case models.BookingStatusInProgress:
		return bookingv1.BookingStatus_BOOKING_STATUS_IN_PROGRESS
	case models.BookingStatusCompleted:
		return bookingv1.BookingStatus_BOOKING_STATUS_COMPLETED
	case models.BookingStatusReleased:
		return bookingv1.BookingStatus_BOOKING_STATUS_RELEASED
	case models.BookingStatusCancelledByClient:
		return bookingv1.BookingStatus_BOOKING_STATUS_CANCELLED_BY_CLIENT
	case models.BookingStatusCancelledByPro:
		return bookingv1.BookingStatus_BOOKING_STATUS_CANCELLED_BY_PRO
	case models.BookingStatusNoShow:
		return bookingv1.BookingStatus_BOOKING_STATUS_NO_SHOW
	case models.BookingStatusDisputed:
		return bookingv1.BookingStatus_BOOKING_STATUS_DISPUTED
	case models.BookingStatusRefunded:
		return bookingv1.BookingStatus_BOOKING_STATUS_REFUNDED
	default:
		return bookingv1.BookingStatus_BOOKING_STATUS_UNSPECIFIED
	}
}

func bookingPaymentStateToProto(s string) bookingv1.BookingPaymentState {
	switch s {
	case models.BookingPaymentStatePending:
		return bookingv1.BookingPaymentState_BOOKING_PAYMENT_STATE_PENDING
	case models.BookingPaymentStateHeld:
		return bookingv1.BookingPaymentState_BOOKING_PAYMENT_STATE_HELD
	case models.BookingPaymentStateReleased:
		return bookingv1.BookingPaymentState_BOOKING_PAYMENT_STATE_RELEASED
	case models.BookingPaymentStateRefunded:
		return bookingv1.BookingPaymentState_BOOKING_PAYMENT_STATE_REFUNDED
	case models.BookingPaymentStateFailed:
		return bookingv1.BookingPaymentState_BOOKING_PAYMENT_STATE_FAILED
	default:
		return bookingv1.BookingPaymentState_BOOKING_PAYMENT_STATE_UNSPECIFIED
	}
}

// toProtoBooking maps a stored booking to proto. The completion code is shown
// ONLY to the client (who reads it to the pro at "I'm finished") and only while
// the visit is live — the pro's view never carries it.
func toProtoBooking(b *models.Booking, viewerID uuid.UUID) *bookingv1.Booking {
	pb := &bookingv1.Booking{
		Id:                b.ID.String(),
		ClientId:          b.ClientID.String(),
		ProviderId:        b.ProviderID.String(),
		CategoryId:        b.CategoryID,
		SubcategoryId:     b.SubcategoryID,
		PackageId:         b.PackageID,
		ServiceTitle:      b.ServiceTitle,
		Status:            bookingStatusToProto(b.Status),
		BookingStyle:      bookingStyleFromDB(b.BookingStyle),
		ScheduledStart:    b.ScheduledStart,
		DurationMinutes:   b.DurationMinutes,
		AddressLabel:      b.AddressLabel,
		AddressLine:       b.AddressLine,
		AddressLat:        b.AddressLat,
		AddressLng:        b.AddressLng,
		Currency:          b.Currency,
		ServicePriceMinor: b.ServicePriceMinor,
		AddonsTotalMinor:  b.AddonsTotalMinor,
		VisitFeeMinor:     b.VisitFeeMinor,
		DiscountMinor:     b.DiscountMinor,
		CouponCode:        b.CouponCode,
		TotalMinor:        b.TotalMinor,
		PaymentState:      bookingPaymentStateToProto(b.PaymentState),
		PaymentIntentId:   b.PaymentIntentID,
		PayoutId:          b.PayoutID,
		CreatedAt:         b.CreatedAt.UnixMilli(),
		UpdatedAt:         b.UpdatedAt.UnixMilli(),
	}
	if viewerID == b.ClientID {
		switch b.Status {
		case models.BookingStatusConfirmed, models.BookingStatusProEnroute, models.BookingStatusInProgress:
			pb.CompletionCode = b.CompletionCode
		}
	}
	return pb
}

func clientBookingStatuses(f bookingv1.BookingListFilter) []string {
	switch f {
	case bookingv1.BookingListFilter_BOOKING_LIST_FILTER_UPCOMING:
		return []string{
			models.BookingStatusPendingPayment, models.BookingStatusConfirmed,
			models.BookingStatusProEnroute, models.BookingStatusInProgress,
		}
	case bookingv1.BookingListFilter_BOOKING_LIST_FILTER_PAST:
		return []string{
			models.BookingStatusCompleted, models.BookingStatusReleased,
			models.BookingStatusCancelledByClient, models.BookingStatusCancelledByPro,
			models.BookingStatusNoShow, models.BookingStatusDisputed, models.BookingStatusRefunded,
		}
	default:
		return nil
	}
}

func jobStatuses(f bookingv1.JobListFilter) []string {
	switch f {
	case bookingv1.JobListFilter_JOB_LIST_FILTER_REQUESTS:
		return []string{models.BookingStatusConfirmed}
	case bookingv1.JobListFilter_JOB_LIST_FILTER_SCHEDULED:
		return []string{models.BookingStatusConfirmed, models.BookingStatusProEnroute, models.BookingStatusInProgress}
	case bookingv1.JobListFilter_JOB_LIST_FILTER_COMPLETED:
		return []string{models.BookingStatusCompleted, models.BookingStatusReleased}
	default:
		return nil
	}
}

func bookingError(err error) error {
	switch {
	case errors.Is(err, service.ErrBookingNotFound):
		return connect.NewError(connect.CodeNotFound, err)
	case errors.Is(err, service.ErrBookingForbidden):
		return connect.NewError(connect.CodePermissionDenied, err)
	case errors.Is(err, service.ErrBookingInvalidState), errors.Is(err, service.ErrRescheduleWindow):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, repository.ErrSlotTaken):
		return connect.NewError(connect.CodeAlreadyExists, err)
	case errors.Is(err, service.ErrCompletionCodeInvalid):
		return connect.NewError(connect.CodeInvalidArgument, err)
	case errors.Is(err, service.ErrCompletionCodeCooldown):
		return connect.NewError(connect.CodeResourceExhausted, err)
	case errors.Is(err, service.ErrRatingExists):
		return connect.NewError(connect.CodeAlreadyExists, err)
	default:
		return connect.NewError(connect.CodeInternal, err)
	}
}

func bookingListPage(p *commonv1.PaginationRequest, total int) *commonv1.PaginationResponse {
	page, pageSize := normalizeProsPage(p)
	var totalPages int32
	if pageSize > 0 {
		totalPages = int32((int64(total) + int64(pageSize) - 1) / int64(pageSize))
	}
	return &commonv1.PaginationResponse{
		Page:        page,
		PageSize:    pageSize,
		TotalItems:  int64(total),
		TotalPages:  totalPages,
		HasNext:     page < totalPages,
		HasPrevious: page > 1,
	}
}

// CreateBooking validates the pro+package (via user-service), prices the booking
// and opens the full-amount escrow advance, returning the hosted-checkout handle.
func (h *BookingHandler) CreateBooking(ctx context.Context, req *connect.Request[bookingv1.CreateBookingRequest]) (*connect.Response[bookingv1.CreateBookingResponse], error) {
	uid := middleware.MustGetUserID(ctx)
	if uid == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	providerID := strings.TrimSpace(req.Msg.GetProviderId())
	packageID := strings.TrimSpace(req.Msg.GetPackageId())
	if providerID == "" || packageID == "" || req.Msg.GetScheduledStart() <= 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("provider_id, package_id and scheduled_start are required"))
	}
	providerUUID, err := uuid.Parse(providerID)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid provider_id"))
	}

	storefront, err := h.users.GetProviderStorefront(ctx, providerID)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	if pp := storefront.GetProvider().GetProviderProfile(); pp == nil || !pp.GetAcceptingBookings() {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("provider is not accepting bookings"))
	}
	var pkg *userv1.ServicePackage
	for _, p := range storefront.GetPackages() {
		if p.GetId() == packageID && p.GetActive() {
			pkg = p
			break
		}
	}
	if pkg == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("package not found or inactive for this provider"))
	}

	// Enforce serviceability server-side: resolve the client's saved address and
	// reject out-of-coverage bookings (locked decision #6); the resolved address
	// also seeds the booking's address snapshot.
	addressID := strings.TrimSpace(req.Msg.GetAddressId())
	if addressID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("address_id is required"))
	}
	// Pass providerID so the check ALSO enforces this provider's own service
	// radius (hard per-provider gate), not just the city served-area.
	addrCheck, err := h.users.CheckBookingAddress(ctx, uid.String(), addressID, providerID)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	if !addrCheck.GetServiced() {
		msg := addrCheck.GetMessage()
		if msg == "" {
			msg = "this address is outside our service area"
		}
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New(msg))
	}
	addr := addrCheck.GetAddress()

	booking, checkoutHandle, err := h.bookings.Create(ctx, service.CreateBookingParams{
		ClientID:          uid,
		ProviderID:        providerUUID,
		CategoryID:        pkg.GetCategoryId(),
		SubcategoryID:     pkg.GetSubcategoryId(),
		PackageID:         pkg.GetId(),
		ServiceTitle:      pkg.GetTitle(),
		ScheduledStart:    req.Msg.GetScheduledStart(),
		DurationMinutes:   pkg.GetDurationMinutes(),
		ServicePriceMinor: pkg.GetPriceMinor(),
		AddressID:         addressID,
		AddressLabel:      addr.GetLabel(),
		AddressLine:       addr.GetLine1(),
		AddressLat:        addr.GetLat(),
		AddressLng:        addr.GetLng(),
	})
	if err != nil {
		return nil, bookingError(err)
	}
	return connect.NewResponse(&bookingv1.CreateBookingResponse{
		Booking:         toProtoBooking(booking, uid),
		CheckoutHandle:  checkoutHandle,
		PaymentIntentId: booking.PaymentIntentID,
	}), nil
}

func (h *BookingHandler) ConfirmBookingPayment(ctx context.Context, req *connect.Request[bookingv1.ConfirmBookingPaymentRequest]) (*connect.Response[bookingv1.ConfirmBookingPaymentResponse], error) {
	uid := middleware.MustGetUserID(ctx)
	id, err := uuid.Parse(strings.TrimSpace(req.Msg.GetBookingId()))
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid booking_id"))
	}
	booking, err := h.bookings.ConfirmPayment(ctx, id, uid, req.Msg.GetCheckoutReturnToken())
	if err != nil {
		return nil, bookingError(err)
	}
	return connect.NewResponse(&bookingv1.ConfirmBookingPaymentResponse{Booking: toProtoBooking(booking, uid)}), nil
}

func (h *BookingHandler) GetBooking(ctx context.Context, req *connect.Request[bookingv1.GetBookingRequest]) (*connect.Response[bookingv1.GetBookingResponse], error) {
	uid := middleware.MustGetUserID(ctx)
	id, err := uuid.Parse(strings.TrimSpace(req.Msg.GetBookingId()))
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid booking_id"))
	}
	booking, err := h.bookings.Get(ctx, id, uid)
	if err != nil {
		return nil, bookingError(err)
	}
	pb := toProtoBooking(booking, uid)
	if sf, sErr := h.users.GetProviderStorefront(ctx, booking.ProviderID.String()); sErr == nil {
		pb.Provider = sf.GetProvider()
	}
	h.hydrateJobClients(ctx, uid, []*bookingv1.Booking{pb})
	return connect.NewResponse(&bookingv1.GetBookingResponse{Booking: pb}), nil
}

func (h *BookingHandler) ListMyBookings(ctx context.Context, req *connect.Request[bookingv1.ListMyBookingsRequest]) (*connect.Response[bookingv1.ListMyBookingsResponse], error) {
	uid := middleware.MustGetUserID(ctx)
	if uid == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	page, pageSize := normalizeProsPage(req.Msg.GetPagination())
	items, total, err := h.bookings.ListMine(ctx, uid, clientBookingStatuses(req.Msg.GetFilter()), int(pageSize), int((page-1)*pageSize))
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	out := make([]*bookingv1.Booking, 0, len(items))
	for _, b := range items {
		out = append(out, toProtoBooking(b, uid))
	}
	// Hydrate each booking's provider (name/avatar/verified) so the client's
	// bookings list shows the real pro, not a "Your pro" placeholder. Mirrors
	// GetBooking, deduped per distinct provider; best-effort (a failed lookup
	// leaves provider nil and the app falls back gracefully).
	h.hydrateBookingProviders(ctx, out)
	return connect.NewResponse(&bookingv1.ListMyBookingsResponse{Bookings: out, Pagination: bookingListPage(req.Msg.GetPagination(), total)}), nil
}

// hydrateBookingProviders fills in `Provider` (PublicUser: name/avatar/verified)
// on each booking via the user-service storefront, deduped per distinct provider
// so a list with N bookings across M pros costs M cross-calls, not N. Best-effort
// per provider: a failed lookup is cached as nil and left unset (the client falls
// back to a generic label) rather than failing the whole list.
func (h *BookingHandler) hydrateBookingProviders(ctx context.Context, bookings []*bookingv1.Booking) {
	hydrateProvidersWith(bookings, func(providerID string) *userv1.PublicUser {
		if sf, err := h.users.GetProviderStorefront(ctx, providerID); err == nil {
			return sf.GetProvider()
		}
		return nil
	})
}

// hydrateProvidersWith is the pure dedup/assign core of hydrateBookingProviders,
// split out so the caching behaviour is unit-testable without a live user client.
// `fetch` is invoked at most once per distinct provider id (nil results are
// cached too, so a failed lookup is not retried within the batch).
func hydrateProvidersWith(bookings []*bookingv1.Booking, fetch func(providerID string) *userv1.PublicUser) {
	cache := make(map[string]*userv1.PublicUser)
	for _, pb := range bookings {
		pid := strings.TrimSpace(pb.GetProviderId())
		if pid == "" {
			continue
		}
		prov, seen := cache[pid]
		if !seen {
			prov = fetch(pid)
			cache[pid] = prov
		}
		if prov != nil {
			pb.Provider = prov
		}
	}
}

func (h *BookingHandler) ListMyJobs(ctx context.Context, req *connect.Request[bookingv1.ListMyJobsRequest]) (*connect.Response[bookingv1.ListMyJobsResponse], error) {
	uid := middleware.MustGetUserID(ctx)
	if uid == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	page, pageSize := normalizeProsPage(req.Msg.GetPagination())
	items, total, err := h.bookings.ListJobs(ctx, uid, jobStatuses(req.Msg.GetFilter()), int(pageSize), int((page-1)*pageSize))
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	out := make([]*bookingv1.Booking, 0, len(items))
	for _, b := range items {
		out = append(out, toProtoBooking(b, uid))
	}
	// The pro's job list shows WHO the client is: hydrate name/avatar (and the
	// phone, on active jobs only) the same batched best-effort way the client's
	// bookings list hydrates providers.
	h.hydrateJobClients(ctx, uid, out)
	return connect.NewResponse(&bookingv1.ListMyJobsResponse{Jobs: out, Pagination: bookingListPage(req.Msg.GetPagination(), total)}), nil
}

// hydrateJobClients fills Client (UserSummary) on bookings whose PROVIDER is
// the viewer, via one batched user-service lookup, and sets ClientPhone only
// while the job is active (confirmed / en-route / in-progress) — the pro needs
// to reach the client on the way, not retain their number afterwards.
// Best-effort: a failed batch leaves the fallback labels in place.
func (h *BookingHandler) hydrateJobClients(ctx context.Context, viewerID uuid.UUID, bookings []*bookingv1.Booking) {
	hydrateJobClientsWith(viewerID, bookings, func(ids []uuid.UUID) map[uuid.UUID]*client.UserSummary {
		users, err := h.users.BatchGetUsers(ctx, ids)
		if err != nil {
			log.Printf("hydrateJobClients: batch get users: %v", err)
			return nil
		}
		return users
	})
}

// clientPhoneStatuses are the booking states in which the provider may see the
// client's phone number (mirrors the completion-code visibility window).
func clientPhoneVisible(s bookingv1.BookingStatus) bool {
	switch s {
	case bookingv1.BookingStatus_BOOKING_STATUS_CONFIRMED,
		bookingv1.BookingStatus_BOOKING_STATUS_PRO_ENROUTE,
		bookingv1.BookingStatus_BOOKING_STATUS_IN_PROGRESS:
		return true
	default:
		return false
	}
}

// hydrateJobClientsWith is the pure core of hydrateJobClients, split out so the
// viewer/status gating is unit-testable without a live user client. `fetch` is
// called once with the distinct client ids of the viewer's own jobs (never for
// bookings where the viewer is not the provider).
func hydrateJobClientsWith(viewerID uuid.UUID, bookings []*bookingv1.Booking, fetch func([]uuid.UUID) map[uuid.UUID]*client.UserSummary) {
	var ids []uuid.UUID
	seen := make(map[uuid.UUID]bool)
	for _, pb := range bookings {
		if pb.GetProviderId() != viewerID.String() {
			continue
		}
		cid, err := uuid.Parse(pb.GetClientId())
		if err != nil || seen[cid] {
			continue
		}
		seen[cid] = true
		ids = append(ids, cid)
	}
	if len(ids) == 0 {
		return
	}
	users := fetch(ids)
	if users == nil {
		return
	}
	for _, pb := range bookings {
		if pb.GetProviderId() != viewerID.String() {
			continue
		}
		cid, err := uuid.Parse(pb.GetClientId())
		if err != nil {
			continue
		}
		u := users[cid]
		if u == nil {
			continue
		}
		pb.Client = &userv1.UserSummary{
			Id:          u.ID.String(),
			Username:    u.Username,
			DisplayName: u.DisplayName,
			AvatarUrl:   u.AvatarURL,
		}
		if clientPhoneVisible(pb.GetStatus()) {
			pb.ClientPhone = u.Phone
		}
	}
}

func (h *BookingHandler) CancelBooking(ctx context.Context, req *connect.Request[bookingv1.CancelBookingRequest]) (*connect.Response[bookingv1.CancelBookingResponse], error) {
	uid := middleware.MustGetUserID(ctx)
	id, err := uuid.Parse(strings.TrimSpace(req.Msg.GetBookingId()))
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid booking_id"))
	}
	booking, err := h.bookings.Cancel(ctx, id, uid, req.Msg.GetReason())
	if err != nil {
		return nil, bookingError(err)
	}
	return connect.NewResponse(&bookingv1.CancelBookingResponse{Booking: toProtoBooking(booking, uid)}), nil
}

func (h *BookingHandler) RescheduleBooking(ctx context.Context, req *connect.Request[bookingv1.RescheduleBookingRequest]) (*connect.Response[bookingv1.RescheduleBookingResponse], error) {
	uid := middleware.MustGetUserID(ctx)
	id, err := uuid.Parse(strings.TrimSpace(req.Msg.GetBookingId()))
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid booking_id"))
	}
	if req.Msg.GetNewScheduledStart() <= 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("new_scheduled_start is required"))
	}
	booking, err := h.bookings.Reschedule(ctx, id, uid, req.Msg.GetNewScheduledStart())
	if err != nil {
		return nil, bookingError(err)
	}
	return connect.NewResponse(&bookingv1.RescheduleBookingResponse{Booking: toProtoBooking(booking, uid)}), nil
}

func (h *BookingHandler) StartBooking(ctx context.Context, req *connect.Request[bookingv1.StartBookingRequest]) (*connect.Response[bookingv1.StartBookingResponse], error) {
	uid := middleware.MustGetUserID(ctx)
	id, err := uuid.Parse(strings.TrimSpace(req.Msg.GetBookingId()))
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid booking_id"))
	}
	booking, err := h.bookings.Start(ctx, id, uid, req.Msg.GetEnroute())
	if err != nil {
		return nil, bookingError(err)
	}
	pb := toProtoBooking(booking, uid)
	h.hydrateJobClients(ctx, uid, []*bookingv1.Booking{pb})
	return connect.NewResponse(&bookingv1.StartBookingResponse{Booking: pb}), nil
}

func (h *BookingHandler) ConfirmCompletion(ctx context.Context, req *connect.Request[bookingv1.ConfirmCompletionRequest]) (*connect.Response[bookingv1.ConfirmCompletionResponse], error) {
	uid := middleware.MustGetUserID(ctx)
	id, err := uuid.Parse(strings.TrimSpace(req.Msg.GetBookingId()))
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid booking_id"))
	}
	booking, err := h.bookings.ConfirmCompletion(ctx, id, uid, strings.TrimSpace(req.Msg.GetCompletionCode()))
	if err != nil {
		return nil, bookingError(err)
	}
	pb := toProtoBooking(booking, uid)
	h.hydrateJobClients(ctx, uid, []*bookingv1.Booking{pb})
	return connect.NewResponse(&bookingv1.ConfirmCompletionResponse{Booking: pb}), nil
}

// SubmitRating records a rating against a completed booking. The caller must be
// a participant (client or pro); the rating targets the other party. One rating
// per rater per booking. Reuses the weighted-rating store (keyed by booking_id).
func (h *BookingHandler) SubmitRating(ctx context.Context, req *connect.Request[bookingv1.SubmitRatingRequest]) (*connect.Response[bookingv1.SubmitRatingResponse], error) {
	if h.bookings == nil {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("ratings unavailable"))
	}
	uid := middleware.MustGetUserID(ctx)
	bookingID, err := uuid.Parse(strings.TrimSpace(req.Msg.GetBookingId()))
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid booking_id"))
	}
	score := req.Msg.GetScore()
	if score < 1 || score > 5 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("score must be 1..5"))
	}
	created, err := h.bookings.SubmitRating(ctx, bookingID, uid, int(score), strings.TrimSpace(req.Msg.GetReviewText()))
	if err != nil {
		return nil, bookingError(err)
	}
	return connect.NewResponse(&bookingv1.SubmitRatingResponse{Rating: bookingRatingToProto(created)}), nil
}

func (h *BookingHandler) GetProRatings(ctx context.Context, req *connect.Request[bookingv1.GetProRatingsRequest]) (*connect.Response[bookingv1.GetProRatingsResponse], error) {
	if h.ratings == nil {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("ratings unavailable"))
	}
	providerID, err := uuid.Parse(strings.TrimSpace(req.Msg.GetProviderId()))
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid provider_id"))
	}
	page, pageSize := normalizeProsPage(req.Msg.GetPagination())
	ratings, total, err := h.ratings.GetByRatedUserIDPaginated(ctx, providerID, int(page), int(pageSize), false, models.RatingSortOrderNewest)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	out := &bookingv1.GetProRatingsResponse{
		Pagination: bookingListPage(req.Msg.GetPagination(), int(total)),
	}
	for _, r := range ratings {
		out.Ratings = append(out.Ratings, bookingRatingToProto(r))
	}
	if sum, sErr := h.ratingSummary(ctx, req.Msg.GetProviderId()); sErr == nil {
		out.Summary = sum
	}
	return connect.NewResponse(out), nil
}

func (h *BookingHandler) GetUserRatingSummary(ctx context.Context, req *connect.Request[bookingv1.GetUserRatingSummaryRequest]) (*connect.Response[bookingv1.GetUserRatingSummaryResponse], error) {
	userID := strings.TrimSpace(req.Msg.GetUserId())
	if _, err := uuid.Parse(userID); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid user_id"))
	}
	sum, err := h.ratingSummary(ctx, userID)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	if sum == nil {
		sum = &bookingv1.UserRatingSummary{UserId: userID}
	}
	return connect.NewResponse(&bookingv1.GetUserRatingSummaryResponse{Summary: sum}), nil
}

// ---- Earnings (pro Earnings tab) -------------------------------------------

// GetMyEarnings returns the signed-in pro's presentation-only earnings
// aggregate: today / rolling-week / month-to-date totals, a 7-day chart series
// and a paginated per-job transaction list — all derived from this service's
// served bookings (service_price_minor = the pro's net). Actual payout truth
// stays in payment.v1. Non-providers simply get zeros.
func (h *BookingHandler) GetMyEarnings(ctx context.Context, req *connect.Request[bookingv1.GetMyEarningsRequest]) (*connect.Response[bookingv1.GetMyEarningsResponse], error) {
	uid := middleware.MustGetUserID(ctx)
	if uid == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	now := time.Now().In(providerLocation)
	daily, err := h.bookingRepo.EarningsDaily(ctx, uid, providerLocation.String(), earningsSince(now))
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	resp := buildEarningsAggregates(daily, now)

	page, pageSize := normalizeProsPage(req.Msg.GetTransactionsPagination())
	rows, total, err := h.bookingRepo.ListEarningsTransactions(ctx, uid, int(pageSize), int((page-1)*pageSize))
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	// One batched lookup hydrates the client display fields; best-effort — a
	// failure leaves the names blank and the app falls back to the service title.
	var clientIDs []uuid.UUID
	seen := make(map[uuid.UUID]bool)
	for _, r := range rows {
		if !seen[r.ClientID] {
			seen[r.ClientID] = true
			clientIDs = append(clientIDs, r.ClientID)
		}
	}
	var users map[uuid.UUID]*client.UserSummary
	if len(clientIDs) > 0 {
		if users, err = h.users.BatchGetUsers(ctx, clientIDs); err != nil {
			log.Printf("GetMyEarnings: batch get users: %v", err)
			users = nil
		}
	}
	for _, r := range rows {
		tx := &bookingv1.EarningsTransaction{
			BookingId:    r.ID.String(),
			ServiceTitle: r.ServiceTitle,
			AmountMinor:  r.ServicePriceMinor,
		}
		if r.CompletedAt.Valid {
			tx.CompletedAt = r.CompletedAt.Time.UnixMilli()
		}
		if u := users[r.ClientID]; u != nil {
			tx.ClientDisplayName = u.DisplayName
			tx.ClientAvatarUrl = u.AvatarURL
		}
		if r.Currency != "" {
			resp.Currency = r.Currency
		}
		resp.Transactions = append(resp.Transactions, tx)
	}
	resp.TransactionsPagination = bookingListPage(req.Msg.GetTransactionsPagination(), total)
	return connect.NewResponse(resp), nil
}

// earningsSince is the query lower bound covering both windows the aggregate
// needs: the rolling 7-day week and the calendar month-to-date.
func earningsSince(now time.Time) time.Time {
	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	weekStart := today.AddDate(0, 0, -6)
	monthStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, now.Location())
	if weekStart.Before(monthStart) {
		return weekStart
	}
	return monthStart
}

// buildEarningsAggregates folds per-day rows into the GetMyEarnings totals and
// the 7-entry week series (oldest first, today last). Pure — unit-tested
// without a database. Days absent from `daily` render as zero bars.
func buildEarningsAggregates(daily []repository.EarningsDayRow, now time.Time) *bookingv1.GetMyEarningsResponse {
	byDay := make(map[string]repository.EarningsDayRow, len(daily))
	for _, d := range daily {
		byDay[d.Day] = d
	}
	const dayFmt = "2006-01-02"
	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	weekStart := today.AddDate(0, 0, -6)
	resp := &bookingv1.GetMyEarningsResponse{Currency: "INR"}
	for i := 0; i < 7; i++ {
		key := weekStart.AddDate(0, 0, i).Format(dayFmt)
		row := byDay[key]
		resp.WeekSeries = append(resp.WeekSeries, &bookingv1.EarningsDay{
			Date: key, TotalMinor: row.TotalMinor, Jobs: row.Jobs,
		})
		resp.WeekMinor += row.TotalMinor
		resp.JobsWeek += row.Jobs
	}
	todayRow := byDay[today.Format(dayFmt)]
	resp.TodayMinor = todayRow.TotalMinor
	resp.JobsToday = todayRow.Jobs
	monthPrefix := now.Format("2006-01")
	for key, row := range byDay {
		if strings.HasPrefix(key, monthPrefix) {
			resp.MonthMinor += row.TotalMinor
			resp.JobsMonth += row.Jobs
		}
	}
	if resp.JobsMonth > 0 {
		resp.AvgPerJobMinor = resp.MonthMinor / int64(resp.JobsMonth)
	}
	return resp
}
