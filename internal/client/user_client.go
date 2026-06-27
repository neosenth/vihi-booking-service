package client

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	userv1 "git.xsenth.com/neosenth/vihi-gen-go/user/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/user/v1/userv1connect"
)

const serviceNameHeader = "X-Service-Name"
const serviceName = "booking-service"

// UserSummary holds minimal user info resolved from user service.
type UserSummary struct {
	ID          uuid.UUID
	Username    string
	DisplayName string
	AvatarURL   string
	Phone       string
	Email       string
}

// UserClient calls InternalUserService (service-to-service) for user resolution.
type UserClient struct {
	client  userv1connect.InternalUserServiceClient
	timeout time.Duration
}

// NewUserClient creates a client for InternalUserService at baseURL.
func NewUserClient(baseURL string, timeout time.Duration) *UserClient {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}
	client := userv1connect.NewInternalUserServiceClient(httpClient, baseURL, connect.WithGRPC())
	return &UserClient{client: client, timeout: timeout}
}

// GetUser fetches a single user by ID. Returns full user details including phone.
func (c *UserClient) GetUser(ctx context.Context, userID uuid.UUID) (*UserSummary, error) {
	req := connect.NewRequest(&userv1.GetUserRequest{Id: userID.String()})
	req.Header().Set(serviceNameHeader, serviceName)

	resp, err := c.client.GetUser(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("user service GetUser: %w", err)
	}
	if resp.Msg.User == nil {
		return nil, fmt.Errorf("user service GetUser: user not found")
	}

	return userToSummary(resp.Msg.User), nil
}

// GetUserPhone fetches the phone number for a user by ID.
// Used for quote quota tracking (phone-tied quotas).
func (c *UserClient) GetUserPhone(ctx context.Context, userID uuid.UUID) (string, error) {
	summary, err := c.GetUser(ctx, userID)
	if err != nil {
		return "", err
	}
	return summary.Phone, nil
}

// GetQuotaIdentity resolves a stable quota identity key for a user.
// Priority: phone -> email. Returns keys as "p:<phone>" or "e:<email>".
func (c *UserClient) GetQuotaIdentity(ctx context.Context, userID uuid.UUID) (string, error) {
	summary, err := c.GetUser(ctx, userID)
	if err != nil {
		return "", err
	}
	return QuotaIdentityFromUser(summary)
}

// BatchGetUsers fetches multiple users by IDs. Missing/invalid IDs are skipped.
func (c *UserClient) BatchGetUsers(ctx context.Context, userIDs []uuid.UUID) (map[uuid.UUID]*UserSummary, error) {
	if len(userIDs) == 0 {
		return nil, nil
	}

	ids := make([]string, 0, len(userIDs))
	seen := make(map[string]bool)
	for _, id := range userIDs {
		s := id.String()
		if !seen[s] {
			seen[s] = true
			ids = append(ids, s)
		}
	}

	req := connect.NewRequest(&userv1.GetUsersBatchRequest{Ids: ids})
	req.Header().Set(serviceNameHeader, serviceName)

	resp, err := c.client.GetUsersBatch(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("user service GetUsersBatch: %w", err)
	}

	result := make(map[uuid.UUID]*UserSummary, len(resp.Msg.Users))
	for _, u := range resp.Msg.Users {
		if u == nil || u.Id == "" {
			continue
		}
		id, err := uuid.Parse(u.Id)
		if err != nil {
			continue
		}
		result[id] = userToSummary(u)
	}
	return result, nil
}

// ListProvidersForService returns LIVE, booking-accepting providers offering an
// active package for the subcategory (beauty-pivot catalog). Returns the raw
// proto so the caller keeps the PublicUser + ServicePackage facets.
func (c *UserClient) ListProvidersForService(ctx context.Context, subcategoryID string, lat, lng float64, radiusKm, page, pageSize int32) (*userv1.ListProvidersForServiceResponse, error) {
	req := connect.NewRequest(&userv1.ListProvidersForServiceRequest{
		SubcategoryId: subcategoryID,
		Lat:           lat,
		Lng:           lng,
		RadiusKm:      radiusKm,
		Pagination:    &commonv1.PaginationRequest{Page: page, PageSize: pageSize},
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.ListProvidersForService(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("user service ListProvidersForService: %w", err)
	}
	return resp.Msg, nil
}

// ListNearbyProviders returns LIVE, booking-accepting providers near a point
// (service-agnostic) for the Home "Top pros near you" rail. Returns the raw
// proto so the caller keeps the PublicUser facet + service-name hints.
func (c *UserClient) ListNearbyProviders(ctx context.Context, lat, lng float64, radiusKm, limit int32) (*userv1.ListNearbyProvidersResponse, error) {
	req := connect.NewRequest(&userv1.ListNearbyProvidersRequest{
		Lat:      lat,
		Lng:      lng,
		RadiusKm: radiusKm,
		Limit:    limit,
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.ListNearbyProviders(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("user service ListNearbyProviders: %w", err)
	}
	return resp.Msg, nil
}

// GetProviderStorefront returns a provider's public profile + active packages.
func (c *UserClient) GetProviderStorefront(ctx context.Context, providerID string) (*userv1.GetProviderStorefrontResponse, error) {
	req := connect.NewRequest(&userv1.GetProviderStorefrontRequest{ProviderId: providerID})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.GetProviderStorefront(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("user service GetProviderStorefront: %w", err)
	}
	return resp.Msg, nil
}

// CheckBookingAddress resolves a client's saved address and reports whether it
// is serviceable, so CreateBooking can snapshot the address + enforce coverage.
func (c *UserClient) CheckBookingAddress(ctx context.Context, userID, addressID, providerID string) (*userv1.CheckBookingAddressResponse, error) {
	req := connect.NewRequest(&userv1.CheckBookingAddressRequest{UserId: userID, AddressId: addressID, ProviderId: providerID})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.CheckBookingAddress(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("user service CheckBookingAddress: %w", err)
	}
	return resp.Msg, nil
}

func userToSummary(u *userv1.InternalUser) *UserSummary {
	displayName := strings.TrimSpace(u.FirstName + " " + u.LastName)
	if displayName == "" {
		displayName = u.Username
	}
	id, _ := uuid.Parse(u.Id)
	return &UserSummary{
		ID:          id,
		Username:    u.Username,
		DisplayName: displayName,
		AvatarURL:   u.AvatarUrl,
		Phone:       u.Phone,
		Email:       u.Email,
	}
}

// QuotaIdentityFromUser converts user fields to a canonical quota key.
func QuotaIdentityFromUser(summary *UserSummary) (string, error) {
	if summary == nil {
		return "", fmt.Errorf("nil user summary")
	}

	phone := strings.TrimSpace(summary.Phone)
	if phone != "" {
		return "p:" + phone, nil
	}

	email := strings.ToLower(strings.TrimSpace(summary.Email))
	if email != "" {
		return "e:" + email, nil
	}

	return "", fmt.Errorf("user has neither phone nor email")
}
