package client

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"
	verificationv1 "git.xsenth.com/neosenth/vihi-gen-go/verification/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/verification/v1/verificationv1connect"
	"github.com/google/uuid"
)

const (
	verificationServiceNameHeader  = "X-Service-Name"
	verificationServiceTokenHeader = "X-Service-Token"
	verificationServiceCallerName  = "vihi-gig-service"
)

type QuoteEligibilityRequest struct {
	UserID                uuid.UUID
	CompletedProGigsCount int
	Action                string
}

type QuoteEligibilityDecision struct {
	UserID                uuid.UUID
	Allowed               bool
	RequiredVerification  string
	ReasonCode            string
	Message               string
	SelfieStatus          string
	GovernmentIDStatus    string
	CompletedProGigsCount int
	GovernmentIDRequired  bool
	BadgeState            string
}

type VerificationClient struct {
	token  string
	client verificationv1connect.InternalVerificationServiceClient
}

func NewVerificationClient(baseURL string, token string, timeout time.Duration) *VerificationClient {
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}
	return &VerificationClient{
		token:  token,
		client: verificationv1connect.NewInternalVerificationServiceClient(httpClient, strings.TrimRight(baseURL, "/")),
	}
}

func (c *VerificationClient) EvaluateQuoteEligibility(ctx context.Context, req QuoteEligibilityRequest) (*QuoteEligibilityDecision, error) {
	if c == nil {
		return nil, fmt.Errorf("verification client is nil")
	}
	connectReq := connect.NewRequest(&verificationv1.EvaluateQuoteEligibilityRequest{
		UserId:                  req.UserID.String(),
		CompletedGigsAsProCount: int32(req.CompletedProGigsCount),
		Action:                  quoteEligibilityActionToProto(req.Action),
	})
	connectReq.Header().Set(verificationServiceNameHeader, verificationServiceCallerName)
	connectReq.Header().Set(verificationServiceTokenHeader, c.token)

	resp, err := c.client.EvaluateQuoteEligibility(ctx, connectReq)
	if err != nil {
		return nil, fmt.Errorf("call verification service: %w", err)
	}
	decision := resp.Msg.GetDecision()
	if decision == nil {
		return nil, fmt.Errorf("verification service returned empty decision")
	}
	userID, err := uuid.Parse(strings.TrimSpace(decision.GetUserId()))
	if err != nil || userID == uuid.Nil {
		return nil, fmt.Errorf("verification service returned invalid user_id")
	}
	if req.UserID != uuid.Nil && userID != req.UserID {
		return nil, fmt.Errorf("verification service returned mismatched user_id")
	}
	requiredDetail := decision.GetRequiredDetail()
	summary := decision.GetSummary()
	return &QuoteEligibilityDecision{
		UserID:                userID,
		Allowed:               decision.GetAllowed(),
		RequiredVerification:  requiredVerificationToString(requiredDetail.GetRequiredVerificationType()),
		ReasonCode:            requiredDetail.GetReasonCode(),
		Message:               requiredDetail.GetMessage(),
		SelfieStatus:          verificationStatusToString(summary.GetSelfieStatus()),
		GovernmentIDStatus:    verificationStatusToString(summary.GetGovernmentIdStatus()),
		CompletedProGigsCount: int(summary.GetCompletedGigsAsProCount()),
		GovernmentIDRequired:  summary.GetGovernmentIdRequired(),
		BadgeState:            verificationBadgeStateToString(summary.GetBadgeState()),
	}, nil
}

func quoteEligibilityActionToProto(action string) verificationv1.QuoteEligibilityAction {
	switch strings.TrimSpace(action) {
	case "accept_quote":
		return verificationv1.QuoteEligibilityAction_QUOTE_ELIGIBILITY_ACTION_ACCEPT_QUOTE
	case "hire_quoter":
		return verificationv1.QuoteEligibilityAction_QUOTE_ELIGIBILITY_ACTION_HIRE_QUOTER
	default:
		return verificationv1.QuoteEligibilityAction_QUOTE_ELIGIBILITY_ACTION_PLACE_QUOTE
	}
}

func requiredVerificationToString(verificationType verificationv1.VerificationType) string {
	switch verificationType {
	case verificationv1.VerificationType_VERIFICATION_TYPE_SELFIE_LIVENESS:
		return "selfie_liveness"
	case verificationv1.VerificationType_VERIFICATION_TYPE_GOVERNMENT_ID:
		return "government_id"
	default:
		return "none"
	}
}

func verificationStatusToString(status verificationv1.VerificationStatus) string {
	switch status {
	case verificationv1.VerificationStatus_VERIFICATION_STATUS_PENDING,
		verificationv1.VerificationStatus_VERIFICATION_STATUS_PROCESSING,
		verificationv1.VerificationStatus_VERIFICATION_STATUS_MANUAL_REVIEW:
		return "pending"
	case verificationv1.VerificationStatus_VERIFICATION_STATUS_VERIFIED:
		return "verified"
	case verificationv1.VerificationStatus_VERIFICATION_STATUS_FAILED,
		verificationv1.VerificationStatus_VERIFICATION_STATUS_REVOKED:
		return "rejected"
	case verificationv1.VerificationStatus_VERIFICATION_STATUS_EXPIRED:
		return "expired"
	default:
		return "not_started"
	}
}

func verificationBadgeStateToString(state verificationv1.VerificationBadgeState) string {
	switch state {
	case verificationv1.VerificationBadgeState_VERIFICATION_BADGE_STATE_SELFIE_VERIFIED:
		return "selfie_verified"
	case verificationv1.VerificationBadgeState_VERIFICATION_BADGE_STATE_GOVERNMENT_ID_VERIFIED:
		return "government_id_verified"
	default:
		return "none"
	}
}
