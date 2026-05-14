package client

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	verificationv1 "git.xsenth.com/neosenth/vihi-gen-go/verification/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/verification/v1/verificationv1connect"
	"github.com/google/uuid"
)

func TestVerificationClientEvaluateQuoteEligibility(t *testing.T) {
	const token = "test-service-token"
	userID := uuid.New()

	path, handler := verificationv1connect.NewInternalVerificationServiceHandler(
		&fakeInternalVerificationHandler{t: t, token: token, userID: userID},
	)
	mux := http.NewServeMux()
	mux.Handle(path, handler)
	server := httptest.NewServer(mux)
	defer server.Close()

	client := NewVerificationClient(server.URL, token, time.Second)
	decision, err := client.EvaluateQuoteEligibility(t.Context(), QuoteEligibilityRequest{
		UserID:                userID,
		CompletedProGigsCount: 3,
		Action:                "place_quote",
	})
	if err != nil {
		t.Fatalf("EvaluateQuoteEligibility returned error: %v", err)
	}
	if decision.Allowed {
		t.Fatalf("decision.Allowed = true, want false")
	}
	if decision.RequiredVerification != "government_id" {
		t.Fatalf("RequiredVerification = %q, want government_id", decision.RequiredVerification)
	}
	if !decision.GovernmentIDRequired {
		t.Fatalf("GovernmentIDRequired = false, want true")
	}
}

type fakeInternalVerificationHandler struct {
	verificationv1connect.UnimplementedInternalVerificationServiceHandler
	t      *testing.T
	token  string
	userID uuid.UUID
}

func (h *fakeInternalVerificationHandler) EvaluateQuoteEligibility(
	ctx context.Context,
	req *connect.Request[verificationv1.EvaluateQuoteEligibilityRequest],
) (*connect.Response[verificationv1.EvaluateQuoteEligibilityResponse], error) {
	if got := req.Header().Get(verificationServiceNameHeader); got != verificationServiceCallerName {
		h.t.Fatalf("service name = %q, want %q", got, verificationServiceCallerName)
	}
	if got := req.Header().Get(verificationServiceTokenHeader); got != h.token {
		h.t.Fatalf("service token = %q, want %q", got, h.token)
	}
	if req.Msg.GetUserId() != h.userID.String() {
		h.t.Fatalf("user_id = %q, want %s", req.Msg.GetUserId(), h.userID)
	}
	if req.Msg.GetCompletedGigsAsProCount() != 3 {
		h.t.Fatalf("completed_gigs_as_pro_count = %d, want 3", req.Msg.GetCompletedGigsAsProCount())
	}
	if req.Msg.GetAction() != verificationv1.QuoteEligibilityAction_QUOTE_ELIGIBILITY_ACTION_PLACE_QUOTE {
		h.t.Fatalf("action = %v, want PLACE_QUOTE", req.Msg.GetAction())
	}
	return connect.NewResponse(&verificationv1.EvaluateQuoteEligibilityResponse{
		Decision: &verificationv1.QuoteEligibilityDecision{
			UserId:  h.userID.String(),
			Action:  req.Msg.GetAction(),
			Allowed: false,
			RequiredDetail: &verificationv1.VerificationRequiredDetail{
				RequiredVerificationType:      verificationv1.VerificationType_VERIFICATION_TYPE_GOVERNMENT_ID,
				RequiredGovernmentIdType:      verificationv1.GovernmentIdType_GOVERNMENT_ID_TYPE_AADHAAR,
				RequiredMethod:                verificationv1.VerificationMethod_VERIFICATION_METHOD_DIGILOCKER,
				CompletedGigsAsProCount:       3,
				GovernmentIdRequiredAfterGigs: 3,
				ReasonCode:                    "government_id_verification_required",
				Message:                       "government ID verification is required after three completed gigs",
			},
			Summary: &verificationv1.UserVerificationSummary{
				UserId:                  h.userID.String(),
				SelfieStatus:            verificationv1.VerificationStatus_VERIFICATION_STATUS_VERIFIED,
				GovernmentIdStatus:      verificationv1.VerificationStatus_VERIFICATION_STATUS_NOT_STARTED,
				CompletedGigsAsProCount: 3,
				GovernmentIdRequired:    true,
				BadgeState:              verificationv1.VerificationBadgeState_VERIFICATION_BADGE_STATE_SELFIE_VERIFIED,
			},
		},
	}), nil
}
