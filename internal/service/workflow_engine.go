package service

import (
	"context"
	cryptorand "crypto/rand"
	"database/sql"
	"fmt"
	"math/big"
	"strings"
	"time"

	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"git.xsenth.com/neosenth/vihi-gig-service/pkg/errutil"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// notPaidReportMinDelay is how long the pro must wait in completion_requested
// before the not-paid report becomes available.
const notPaidReportMinDelay = 24 * time.Hour

// completionCodeCooldownSeconds returns how long the pro must wait before the
// next completion-code entry after `attempts` consecutive wrong tries. The
// first couple of misses are free (fat-finger grace); beyond that the wait
// escalates to deter brute-forcing a 4-digit code, capped so a genuine pro is
// never permanently locked out — they can always retry once the wait elapses.
func completionCodeCooldownSeconds(attempts int) int {
	switch {
	case attempts <= 2:
		return 0
	case attempts == 3:
		return 30
	case attempts == 4:
		return 60
	case attempts == 5:
		return 300
	default:
		return 900
	}
}

// workflowNotPaidReportEligible reports whether the pro can flag a missing
// payment: completion was requested long enough ago and no report exists yet.
func workflowNotPaidReportEligible(workflow *models.GigWorkflowInstance, now time.Time) bool {
	if workflow == nil || workflow.State != models.WorkflowStateCompletionRequested {
		return false
	}
	if workflow.NotPaidReportedAt.Valid || !workflow.CompletionRequestedAt.Valid {
		return false
	}
	return now.Sub(workflow.CompletionRequestedAt.Time) >= notPaidReportMinDelay
}

// generateCompletionCode returns a crypto-random 4-digit code ("0000".."9999").
func generateCompletionCode() (string, error) {
	n, err := cryptorand.Int(cryptorand.Reader, big.NewInt(10000))
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%04d", n.Int64()), nil
}

// ensureCompletionCode generates the client's completion code if the workflow
// does not have one yet, resetting the attempt/cooldown counters. Called when
// work starts so the client can read the code to the pro at "I'm finished".
func ensureCompletionCode(wf *models.GigWorkflowInstance) error {
	if wf == nil || wf.CompletionCode.Valid {
		return nil
	}
	code, err := generateCompletionCode()
	if err != nil {
		return err
	}
	wf.CompletionCode = makeNullString(code)
	wf.CompletionCodeAttempts = 0
	wf.CompletionCodeCooldownUntil = sql.NullTime{}
	return nil
}

// paymentMethodToStorage / paymentMethodFromStorage map the proto PaymentMethod
// enum to/from the compact string persisted on the workflow and order.
func paymentMethodToStorage(m gigv1.PaymentMethod) string {
	switch m {
	case gigv1.PaymentMethod_PAYMENT_METHOD_ONLINE:
		return "online"
	case gigv1.PaymentMethod_PAYMENT_METHOD_CASH:
		return "cash"
	default:
		return ""
	}
}

func paymentMethodFromStorage(s string) gigv1.PaymentMethod {
	switch s {
	case "online":
		return gigv1.PaymentMethod_PAYMENT_METHOD_ONLINE
	case "cash":
		return gigv1.PaymentMethod_PAYMENT_METHOD_CASH
	default:
		return gigv1.PaymentMethod_PAYMENT_METHOD_UNSPECIFIED
	}
}

// workflowPaymentStatus maps the workflow state + escrow_status mirror to the
// display PaymentStatus enum surfaced on cards/ribbon. escrow_status is the
// authoritative-rail mirror; the state disambiguates "no escrow yet" vs
// "advance pending". A missing/unknown escrow_status falls through to a
// state-derived default so the chip is never blank for an in-escrow booking.
func workflowPaymentStatus(workflow *models.GigWorkflowInstance) gigv1.PaymentStatus {
	if workflow == nil {
		return gigv1.PaymentStatus_PAYMENT_STATUS_UNSPECIFIED
	}
	if workflow.EscrowStatus.Valid {
		switch workflow.EscrowStatus.String {
		case models.EscrowStatusPending:
			return gigv1.PaymentStatus_PAYMENT_STATUS_ADVANCE_PENDING
		case models.EscrowStatusHeld:
			return gigv1.PaymentStatus_PAYMENT_STATUS_ESCROW_HELD
		case models.EscrowStatusReleased:
			return gigv1.PaymentStatus_PAYMENT_STATUS_PAYOUT_PENDING
		case models.EscrowStatusPaidOut:
			return gigv1.PaymentStatus_PAYMENT_STATUS_PAID_OUT
		case models.EscrowStatusRefunded:
			return gigv1.PaymentStatus_PAYMENT_STATUS_REFUNDED
		case models.EscrowStatusFailed:
			return gigv1.PaymentStatus_PAYMENT_STATUS_FAILED
		}
	}
	if workflow.State == models.WorkflowStateAwaitingAdvancePayment {
		return gigv1.PaymentStatus_PAYMENT_STATUS_ADVANCE_PENDING
	}
	return gigv1.PaymentStatus_PAYMENT_STATUS_NONE
}

func workflowAdvancePaymentID(workflow *models.GigWorkflowInstance) string {
	if workflow == nil || !workflow.AdvancePaymentID.Valid {
		return ""
	}
	return workflow.AdvancePaymentID.UUID.String()
}

// platformFeeMinor computes the buyer-side platform fee on a provider service
// price (minor units), rounded down: fee = price * PAYMENT_PLATFORM_FEE_BPS /
// 10000. A zero/negative price yields zero fee.
func (s *GigService) platformFeeMinor(servicePrice int64) int64 {
	if servicePrice <= 0 {
		return 0
	}
	bps := int64(1000)
	if s != nil && s.cfg != nil && s.cfg.PaymentService.PlatformFeeBPS > 0 {
		bps = s.cfg.PaymentService.PlatformFeeBPS
	}
	return servicePrice * bps / 10000
}

// advanceTotalMinor returns the total the customer pays into escrow = service
// price + platform fee (full-in-escrow advance).
func (s *GigService) advanceTotalMinor(servicePrice int64) int64 {
	if servicePrice <= 0 {
		return 0
	}
	return servicePrice + s.platformFeeMinor(servicePrice)
}

func workflowStateToProto(state string) gigv1.GigWorkflowState {
	switch state {
	case models.WorkflowStateAwaitingHire:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_AWAITING_HIRE
	case models.WorkflowStateAwaitingAdvancePayment:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_AWAITING_ADVANCE_PAYMENT
	case models.WorkflowStateDisputeRaised:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_DISPUTE_RAISED
	case models.WorkflowStateAwaitingProStart:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_AWAITING_PRO_START
	case models.WorkflowStateAwaitingStartApproval:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_AWAITING_START_APPROVAL
	case models.WorkflowStateInProgress:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_IN_PROGRESS
	case models.WorkflowStateCompletionRequested:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_COMPLETION_REQUESTED
	case models.WorkflowStateCompleted:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_COMPLETED
	case models.WorkflowStateCancelledByClient:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_CANCELLED_BY_CLIENT
	case models.WorkflowStateCancelledByPro:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_CANCELLED_BY_PRO
	case models.WorkflowStateCancellationRequestedClient:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_CANCELLATION_REQUESTED_BY_CLIENT
	case models.WorkflowStateCancellationRequestedPro:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_CANCELLATION_REQUESTED_BY_PRO
	case models.WorkflowStateSuperseded:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_SUPERSEDED
	default:
		return gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_UNSPECIFIED
	}
}

func workflowViewerRole(workflow *models.GigWorkflowInstance, viewerID uuid.UUID) gigv1.GigWorkflowViewerRole {
	if workflow == nil {
		return gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_UNSPECIFIED
	}
	switch viewerID {
	case workflow.ClientID:
		return gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_CLIENT
	case workflow.ProID:
		return gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_PRO
	default:
		return gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_UNSPECIFIED
	}
}

func workflowAction(actionType gigv1.GigWorkflowActionType, label string, style gigv1.WorkflowActionStyle, confirmTitle, confirmBody string) *gigv1.WorkflowAction {
	out := &gigv1.WorkflowAction{
		ActionType: actionType,
		Label:      label,
		Style:      style,
	}
	if strings.TrimSpace(confirmTitle) != "" || strings.TrimSpace(confirmBody) != "" {
		out.RequiresConfirmation = true
		out.ConfirmationTitle = strings.TrimSpace(confirmTitle)
		out.ConfirmationBody = strings.TrimSpace(confirmBody)
	}
	return out
}

func workflowStateLabel(state string) string {
	switch state {
	case models.WorkflowStateAwaitingHire:
		return "Awaiting hire"
	case models.WorkflowStateAwaitingAdvancePayment:
		return "Awaiting advance payment"
	case models.WorkflowStateDisputeRaised:
		return "Dispute raised"
	case models.WorkflowStateAwaitingProStart:
		return "Awaiting pro start"
	case models.WorkflowStateAwaitingStartApproval:
		return "Awaiting start approval"
	case models.WorkflowStateInProgress:
		return "In progress"
	case models.WorkflowStateCompletionRequested:
		return "Work finished"
	case models.WorkflowStateCompleted:
		return "Completed"
	case models.WorkflowStateCancelledByClient:
		return "Cancelled by client"
	case models.WorkflowStateCancelledByPro:
		return "Cancelled by pro"
	case models.WorkflowStateCancellationRequestedClient:
		return "Client requested cancellation"
	case models.WorkflowStateCancellationRequestedPro:
		return "Pro requested cancellation"
	case models.WorkflowStateSuperseded:
		return "Position closed"
	default:
		return "Gig update"
	}
}

func workflowProjectionKey(workflowID uuid.UUID, viewerID uuid.UUID) string {
	return fmt.Sprintf("workflow:%s:viewer:%s:active", workflowID.String(), viewerID.String())
}

func workflowReviewPendingForViewer(workflow *models.GigWorkflowInstance, viewerID uuid.UUID) bool {
	if workflow == nil {
		return false
	}
	switch viewerID {
	case workflow.ClientID:
		return !workflow.ClientReviewSubmittedAt.Valid
	case workflow.ProID:
		return !workflow.ProReviewSubmittedAt.Valid
	default:
		return false
	}
}

func (s *GigService) workflowActionsForViewer(
	workflow *models.GigWorkflowInstance,
	viewerID uuid.UUID,
) (primary *gigv1.WorkflowAction, secondary []*gigv1.WorkflowAction, requiresAttention bool) {
	role := workflowViewerRole(workflow, viewerID)
	// A pending price proposal must be resolved before work advances: hide the
	// state-advancing action (Hire / Start / Approve start) until then.
	pricePending := workflow.ProposedPrice.Valid && workflow.ProposedPrice.Int64 > 0
	switch workflow.State {
	case models.WorkflowStateAwaitingHire:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_CLIENT {
			declineQuote := workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REJECT, "Decline quote", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_DESTRUCTIVE, "Decline this quote?", "This closes this quote.")
			if pricePending {
				return nil, []*gigv1.WorkflowAction{declineQuote}, true
			}
			return workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_HIRE, "Hire", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				[]*gigv1.WorkflowAction{declineQuote},
				true
		}
	case models.WorkflowStateAwaitingAdvancePayment:
		// Pivot (celebrations escrow): the client pays the advance into escrow
		// before the pro can start. PAY_ADVANCE returns a hosted-checkout handle;
		// the state advances only when the EscrowHeld event arrives (no sync
		// transition). No inline confirmation copy — the hosted checkout sheet is
		// the confirmation.
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_CLIENT {
			return workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_PAY_ADVANCE, "Pay advance", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				nil,
				true
		}
		// The pro waits for the client to pay the advance into escrow.
		return nil, nil, false
	case models.WorkflowStateDisputeRaised:
		// A raised dispute is resolved by staff via the admin path
		// (ResolveDisputeForStaff), not by a participant action. Surface it as
		// informational requiring attention so both sides see it is in review.
		return nil, nil, true
	case models.WorkflowStateAwaitingProStart:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_PRO {
			if pricePending {
				return nil, nil, false
			}
			return workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REQUEST_START, "Start work", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				nil,
				true
		}
	case models.WorkflowStateAwaitingStartApproval:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_CLIENT {
			if pricePending {
				return nil, nil, false
			}
			return workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_APPROVE_START, "Approve start", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				nil,
				true
		}
	case models.WorkflowStateInProgress:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_PRO {
			return workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REQUEST_COMPLETION, "I'm finished", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				nil,
				true
		}
	case models.WorkflowStateCompletionRequested:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_CLIENT {
			// No inline confirmation copy: the client picks a payment method in a
			// dedicated sheet, which doubles as the confirmation.
			return workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_ACCEPT_COMPLETION, "Pay", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""),
				nil,
				true
		}
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_PRO {
			// The pro already proved presence by entering the completion code at
			// "I'm finished"; they now wait for the client to pay. Surface the
			// not-paid report once the grace period has elapsed.
			if workflowNotPaidReportEligible(workflow, time.Now().UTC()) {
				return workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REPORT_NOT_PAID, "Report not paid", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_DESTRUCTIVE, "Report payment not received?", "Use this only if the work is done but the client has not paid. Support will review."),
					nil,
					false
			}
		}
	case models.WorkflowStateCompleted:
		if workflowReviewPendingForViewer(workflow, viewerID) {
			return workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_RATE_AND_REVIEW, "Leave review", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "", ""), nil, true
		}
	}
	return nil, nil, false
}

func (s *GigService) buildWorkflowCardForViewer(
	ctx context.Context,
	workflow *models.GigWorkflowInstance,
	gig *models.Gig,
	quote *models.Quote,
	viewerID uuid.UUID,
) *gigv1.WorkflowCard {
	thumbnailURL := s.gigContentThumbnailURL(ctx, gig.ContentID)
	return s.buildWorkflowCardForViewerWithThumbnail(ctx, workflow, gig, quote, viewerID, thumbnailURL)
}

func (s *GigService) buildWorkflowCardForViewerWithThumbnail(
	ctx context.Context,
	workflow *models.GigWorkflowInstance,
	gig *models.Gig,
	quote *models.Quote,
	viewerID uuid.UUID,
	thumbnailURL string,
) *gigv1.WorkflowCard {
	primary, secondary, requiresAttention := s.workflowActionsForViewer(workflow, viewerID)
	priceActions, priceAttention := workflowPriceActions(workflow, viewerID)
	requiresAttention = requiresAttention || priceAttention
	actions := make([]*gigv1.WorkflowAction, 0, 1+len(secondary)+len(priceActions))
	if primary != nil {
		actions = append(actions, primary)
	}
	// Price-change actions lead the secondaries so a pending proposal (accept /
	// decline / cancel) is the most prominent thing to respond to.
	actions = append(actions, priceActions...)
	actions = append(actions, secondary...)

	role := workflowViewerRole(workflow, viewerID)
	body := workflowStateLabel(workflow.State)
	switch workflow.State {
	case models.WorkflowStateAwaitingHire:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_CLIENT {
			body = "You accepted this quote. Hire the pro or decline this quote."
		} else {
			body = "Your quote was accepted. Waiting for the client to hire you."
		}
	case models.WorkflowStateAwaitingAdvancePayment:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_CLIENT {
			body = "You hired the pro. Pay the advance to secure the booking."
		} else {
			body = "You were hired. Waiting for the client to pay the advance."
		}
	case models.WorkflowStateDisputeRaised:
		body = "A dispute was raised. Our team is reviewing it."
	case models.WorkflowStateAwaitingProStart:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_PRO {
			body = "You were hired. Request start when you are ready."
		} else {
			body = "Waiting for the pro to request the start."
		}
	case models.WorkflowStateAwaitingStartApproval:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_CLIENT {
			body = "The pro is ready to start. Approve start when you are ready."
		} else {
			body = "Start requested. Waiting for the client to approve."
		}
	case models.WorkflowStateInProgress:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_PRO {
			body = "Work is in progress. Tap I'm finished when the work is ready to check."
		} else {
			body = "You approved the start. The pro will let you know when the work is finished."
		}
	case models.WorkflowStateCompletionRequested:
		if role == gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_CLIENT {
			body = "The pro says the work is finished. Check it, then pay to complete the gig."
		} else {
			body = "Waiting for the client to check the work and finish the gig."
		}
	case models.WorkflowStateCompleted:
		if workflowReviewPendingForViewer(workflow, viewerID) {
			body = "The gig is complete. Leave a review when you are ready."
		} else {
			body = "The gig is complete."
		}
	case models.WorkflowStateSuperseded:
		body = "Another pro was hired for this gig."
	case models.WorkflowStateCancelledByClient, models.WorkflowStateCancelledByPro:
		body = "This gig was cancelled."
	case models.WorkflowStateCancellationRequestedClient, models.WorkflowStateCancellationRequestedPro:
		body = "Cancellation was requested. Waiting for support resolution."
	}

	cardKind := gigv1.WorkflowCardKind_WORKFLOW_CARD_KIND_INFORMATIONAL
	if len(actions) > 0 {
		cardKind = gigv1.WorkflowCardKind_WORKFLOW_CARD_KIND_ACTIONABLE
	}
	if models.IsWorkflowTerminal(workflow.State) {
		cardKind = gigv1.WorkflowCardKind_WORKFLOW_CARD_KIND_INFORMATIONAL
	}
	servicePrice := workflowEffectivePrice(gig, quote)
	platformFee := s.platformFeeMinor(servicePrice)
	advanceTotal := s.advanceTotalMinor(servicePrice)
	return &gigv1.WorkflowCard{
		WorkflowInstanceId: workflow.ID.String(),
		GigId:              gig.ID.String(),
		QuoteId:            quote.ID.String(),
		ConversationId:     workflow.ConversationID.String(),
		ViewerRole:         role,
		WorkflowState:      workflowStateToProto(workflow.State),
		Version:            workflow.Version,
		CardKind:           cardKind,
		ProjectionKey:      workflowProjectionKey(workflow.ID, viewerID),
		Title:              gig.Title,
		Body:               body,
		GigTitle:           gig.Title,
		StateLabel:         workflowStateLabel(workflow.State),
		Price:              workflowEffectivePrice(gig, quote),
		Currency:           quote.Currency,
		MediaUrl:           thumbnailURL,
		ContentId:          gig.ContentID.String(),
		RequiresAttention:  requiresAttention,
		Actions:            actions,
		UpdatedAt:          workflow.UpdatedAt.UnixMilli(),
		IsTerminal:         models.IsWorkflowTerminal(workflow.State),
		CompletionCode:     workflowCompletionCodeForViewer(workflow, viewerID),
		NotPaidReportedAt:  workflowNotPaidReportedAtMillis(workflow),
		CompletionProofUrls: append([]string(nil), workflow.CompletionProofUrls...),
		ProposedPrice:      workflowPendingProposedPrice(workflow),
		ProposedByRole:     workflowProposedPriceByRole(workflow),
		PaymentMethod:      paymentMethodFromStorage(workflow.PaymentMethod.String),
		PaymentStatus:      workflowPaymentStatus(workflow),
		PaymentIntentId:    workflowAdvancePaymentID(workflow),
		AdvanceAmount:      advanceTotal,
		AmountDue:          advanceTotal,
		PlatformFee:        platformFee,
	}
}

func workflowPendingProposedPrice(workflow *models.GigWorkflowInstance) int64 {
	if workflow == nil || !workflow.ProposedPrice.Valid {
		return 0
	}
	return workflow.ProposedPrice.Int64
}

// workflowEffectivePrice prefers the (re)negotiated accepted price over the
// original quote amount so cards, Pay labels, and OTP confirms stay in sync.
func workflowEffectivePrice(gig *models.Gig, quote *models.Quote) int64 {
	if gig != nil && gig.AcceptedPrice.Valid && gig.AcceptedPrice.Int64 > 0 {
		return gig.AcceptedPrice.Int64
	}
	if quote == nil {
		return 0
	}
	return quote.Amount
}

// workflowPriceProposalEligible reports whether a new price proposal can be
// raised in the workflow's current state.
func workflowPriceProposalEligible(workflow *models.GigWorkflowInstance) bool {
	if workflow == nil {
		return false
	}
	switch workflow.State {
	case models.WorkflowStateAwaitingHire,
		models.WorkflowStateAwaitingProStart,
		models.WorkflowStateAwaitingStartApproval,
		models.WorkflowStateInProgress:
		return true
	case models.WorkflowStateAwaitingAdvancePayment,
		models.WorkflowStateDisputeRaised:
		// Once the price is locked in for escrow (advance pending/held) or a
		// dispute is open, the price is frozen — no new proposals.
		return false
	default:
		return false
	}
}

// workflowPriceActions appends price-change actions for the viewer. Only the pro
// may propose a new price; while their proposal is pending the pro may cancel it
// and the client may accept or decline it.
func workflowPriceActions(workflow *models.GigWorkflowInstance, viewerID uuid.UUID) (actions []*gigv1.WorkflowAction, requiresAttention bool) {
	if !workflowPriceProposalEligible(workflow) {
		return nil, false
	}
	isPro := viewerID == workflow.ProID
	isClient := viewerID == workflow.ClientID
	if workflow.ProposedPrice.Valid && workflow.ProposedPrice.Int64 > 0 {
		// A pending proposal is always the pro's (only the pro can propose).
		if isPro {
			return []*gigv1.WorkflowAction{
				workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_CANCEL_PRICE, "Cancel price change", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_SECONDARY, "Cancel the price change?", "The current price stays in place."),
			}, false
		}
		if isClient {
			return []*gigv1.WorkflowAction{
				workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_ACCEPT_PRICE, "Accept new price", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY, "Accept the new price?", "This updates the agreed price for this gig."),
				workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_DECLINE_PRICE, "Keep current price", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_SECONDARY, "", ""),
			}, true
		}
		return nil, false
	}
	// No pending proposal: only the pro may open one.
	if isPro {
		return []*gigv1.WorkflowAction{
			workflowAction(gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_PROPOSE_PRICE, "Propose new price", gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_SECONDARY, "", ""),
		}, false
	}
	return nil, false
}

func workflowProposedPriceByRole(workflow *models.GigWorkflowInstance) gigv1.GigWorkflowViewerRole {
	if workflow == nil || !workflow.ProposedPrice.Valid || !workflow.ProposedPriceBy.Valid {
		return gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_UNSPECIFIED
	}
	switch workflow.ProposedPriceBy.UUID {
	case workflow.ClientID:
		return gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_CLIENT
	case workflow.ProID:
		return gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_PRO
	default:
		return gigv1.GigWorkflowViewerRole_GIG_WORKFLOW_VIEWER_ROLE_UNSPECIFIED
	}
}

func workflowNotPaidReportedAtMillis(workflow *models.GigWorkflowInstance) int64 {
	if workflow == nil || !workflow.NotPaidReportedAt.Valid {
		return 0
	}
	return workflow.NotPaidReportedAt.Time.UnixMilli()
}

// workflowCompletionCodeForViewer reveals the completion code only to the
// client, from the moment work starts until the gig completes. The client reads
// it to the pro, who must enter it to mark the work finished.
func workflowCompletionCodeForViewer(workflow *models.GigWorkflowInstance, viewerID uuid.UUID) string {
	if workflow == nil || viewerID != workflow.ClientID {
		return ""
	}
	if workflow.State != models.WorkflowStateInProgress &&
		workflow.State != models.WorkflowStateCompletionRequested {
		return ""
	}
	if !workflow.CompletionCode.Valid {
		return ""
	}
	return workflow.CompletionCode.String
}

func (s *GigService) buildWorkflowRibbonItemForViewer(
	ctx context.Context,
	workflow *models.GigWorkflowInstance,
	gig *models.Gig,
	quote *models.Quote,
	viewerID uuid.UUID,
) *gigv1.WorkflowRibbonItem {
	card := s.buildWorkflowCardForViewer(ctx, workflow, gig, quote, viewerID)
	return s.buildWorkflowRibbonItemForViewerWithCard(workflow, gig, quote, viewerID, card)
}

func (s *GigService) buildWorkflowRibbonItemForViewerWithCard(
	workflow *models.GigWorkflowInstance,
	gig *models.Gig,
	quote *models.Quote,
	viewerID uuid.UUID,
	card *gigv1.WorkflowCard,
) *gigv1.WorkflowRibbonItem {
	if card == nil {
		return nil
	}
	var primary *gigv1.WorkflowAction
	var secondary []*gigv1.WorkflowAction
	if len(card.Actions) > 0 {
		primary = card.Actions[0]
	}
	if len(card.Actions) > 1 {
		secondary = card.Actions[1:]
	}
	description := strings.TrimSpace(gig.Description.String)
	truncated := description
	if len(truncated) > maxTruncatedDescLen {
		truncated = truncated[:maxTruncatedDescLen] + "..."
	}
	locationName := strings.TrimSpace(gig.LocationName.String)
	return &gigv1.WorkflowRibbonItem{
		WorkflowInstanceId:   workflow.ID.String(),
		GigId:                gig.ID.String(),
		QuoteId:              quote.ID.String(),
		ConversationId:       workflow.ConversationID.String(),
		ViewerRole:           workflowViewerRole(workflow, viewerID),
		WorkflowState:        workflowStateToProto(workflow.State),
		Version:              workflow.Version,
		Title:                gig.Title,
		Description:          description,
		TruncatedDescription: truncated,
		StateLabel:           workflowStateLabel(workflow.State),
		MediaUrl:             card.MediaUrl,
		ContentId:            gig.ContentID.String(),
		Urgency:              protoUrgencyFromStorage(gig.Urgency),
		LocationName:         locationName,
		Price:                workflowEffectivePrice(gig, quote),
		Currency:             quote.Currency,
		PrimaryAction:        primary,
		SecondaryActions:     secondary,
		RequiresAttention:    card.RequiresAttention,
		SortUpdatedAt:        workflow.UpdatedAt.UnixMilli(),
		IsTerminal:           card.IsTerminal,
		CompletionCode:       workflowCompletionCodeForViewer(workflow, viewerID),
		NotPaidReportedAt:    workflowNotPaidReportedAtMillis(workflow),
		ProposedPrice:        workflowPendingProposedPrice(workflow),
		ProposedByRole:       workflowProposedPriceByRole(workflow),
		PaymentStatus:        card.PaymentStatus,
		AdvanceAmount:        card.AdvanceAmount,
		CheckoutHandle:       card.CheckoutHandle,
		PaymentIntentId:      card.PaymentIntentId,
		PlatformFee:          card.PlatformFee,
	}
}

func (s *GigService) buildConversationWorkflowViewForViewerWithCard(
	workflow *models.GigWorkflowInstance,
	gig *models.Gig,
	quote *models.Quote,
	viewerID uuid.UUID,
	sourceEventID string,
	card *gigv1.WorkflowCard,
) *chatv1.ConversationWorkflowView {
	if workflow == nil || gig == nil || quote == nil || card == nil || viewerID == uuid.Nil {
		return nil
	}
	return &chatv1.ConversationWorkflowView{
		ConversationId:     workflow.ConversationID.String(),
		WorkflowInstanceId: workflow.ID.String(),
		GigId:              gig.ID.String(),
		QuoteId:            quote.ID.String(),
		ViewerId:           viewerID.String(),
		WorkflowVersion:    workflow.Version,
		SourceEventId:      strings.TrimSpace(sourceEventID),
		RibbonItem:         s.buildWorkflowRibbonItemForViewerWithCard(workflow, gig, quote, viewerID, card),
		DetailCard:         card,
		UpdatedAt:          workflow.UpdatedAt.UnixMilli(),
	}
}

func workflowMilestoneCard(workflow *models.GigWorkflowInstance, gig *models.Gig, quote *models.Quote, title, body string) *gigv1.WorkflowCard {
	if workflow == nil || gig == nil || quote == nil {
		return nil
	}
	return &gigv1.WorkflowCard{
		WorkflowInstanceId: workflow.ID.String(),
		GigId:              gig.ID.String(),
		QuoteId:            quote.ID.String(),
		ConversationId:     workflow.ConversationID.String(),
		WorkflowState:      workflowStateToProto(workflow.State),
		Version:            workflow.Version,
		CardKind:           gigv1.WorkflowCardKind_WORKFLOW_CARD_KIND_MILESTONE,
		ProjectionKey:      fmt.Sprintf("workflow:%s:milestone:%d", workflow.ID.String(), workflow.Version),
		Title:              title,
		Body:               body,
		GigTitle:           gig.Title,
		StateLabel:         workflowStateLabel(workflow.State),
		Price:              quote.Amount,
		Currency:           quote.Currency,
		UpdatedAt:          time.Now().UnixMilli(),
		IsTerminal:         models.IsWorkflowTerminal(workflow.State),
	}
}

func (s *GigService) workflowSnapshotForViewer(
	ctx context.Context,
	viewerID uuid.UUID,
	workflow *models.GigWorkflowInstance,
	gig *models.Gig,
	quote *models.Quote,
) *gigv1.WorkflowSnapshot {
	thumbnailURL := s.gigContentThumbnailURL(ctx, gig.ContentID)
	card := s.buildWorkflowCardForViewerWithThumbnail(ctx, workflow, gig, quote, viewerID, thumbnailURL)
	cards := make([]*gigv1.WorkflowCard, 0, 1)
	if card != nil {
		cards = append(cards, card)
	}
	return &gigv1.WorkflowSnapshot{
		RibbonItem: s.buildWorkflowRibbonItemForViewerWithCard(workflow, gig, quote, viewerID, card),
		Cards:      cards,
	}
}

func (s *GigService) ensureAcceptedWorkflow(ctx context.Context, gig *models.Gig, quote *models.Quote) (*models.GigWorkflowInstance, error) {
	if s.workflowRepo == nil {
		return nil, errutil.ErrUnavailable
	}
	existing, err := s.workflowRepo.GetLatestActiveByQuoteID(ctx, quote.ID)
	if err != nil {
		return nil, err
	}
	if existing != nil {
		return existing, nil
	}
	if !quote.ConversationID.Valid {
		return nil, errutil.WrapError(errutil.ErrInvalidInput, "accepted quote missing conversation")
	}
	return s.workflowRepo.Create(ctx, &models.GigWorkflowInstance{
		GigID:          gig.ID,
		QuoteID:        quote.ID,
		ConversationID: quote.ConversationID.UUID,
		ClientID:       gig.ClientID,
		ProID:          quote.QuoterID,
		State:          models.WorkflowStateAwaitingHire,
		Version:        1,
	})
}

func (s *GigService) ensureAcceptedWorkflowTx(ctx context.Context, tx *sqlx.Tx, gig *models.Gig, quote *models.Quote) (*models.GigWorkflowInstance, error) {
	if s.workflowRepo == nil {
		return nil, errutil.ErrUnavailable
	}
	existing, err := s.workflowRepo.GetLatestActiveByQuoteID(ctx, quote.ID)
	if err != nil {
		return nil, err
	}
	if existing != nil {
		return existing, nil
	}
	if !quote.ConversationID.Valid {
		return nil, errutil.WrapError(errutil.ErrInvalidInput, "accepted quote missing conversation")
	}
	return s.workflowRepo.CreateTx(ctx, tx, &models.GigWorkflowInstance{
		GigID:          gig.ID,
		QuoteID:        quote.ID,
		ConversationID: quote.ConversationID.UUID,
		ClientID:       gig.ClientID,
		ProID:          quote.QuoterID,
		State:          models.WorkflowStateAwaitingHire,
		Version:        1,
	})
}

func (s *GigService) loadWorkflowContext(ctx context.Context, workflowID uuid.UUID) (*models.GigWorkflowInstance, *models.Gig, *models.Quote, *models.GigOrder, error) {
	if s.workflowRepo == nil {
		return nil, nil, nil, nil, errutil.ErrUnavailable
	}
	workflow, err := s.workflowRepo.GetByID(ctx, workflowID)
	if err != nil {
		return nil, nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "get workflow")
	}
	if workflow == nil {
		return nil, nil, nil, nil, errutil.ErrNotFound
	}
	gig, err := s.gigRepo.GetByID(ctx, workflow.GigID)
	if err != nil {
		return nil, nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "get workflow gig")
	}
	if gig == nil {
		return nil, nil, nil, nil, errutil.ErrNotFound
	}
	quote, err := s.quoteRepo.GetByID(ctx, workflow.QuoteID)
	if err != nil {
		return nil, nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "get workflow quote")
	}
	if quote == nil {
		return nil, nil, nil, nil, errutil.ErrNotFound
	}
	order, err := s.orderRepo.GetByGigID(ctx, workflow.GigID)
	if err != nil {
		return nil, nil, nil, nil, errutil.WrapError(errutil.ErrInternal, "get workflow order")
	}
	return workflow, gig, quote, order, nil
}

func makeNullString(value string) sql.NullString {
	value = strings.TrimSpace(value)
	return sql.NullString{String: value, Valid: value != ""}
}

func makeNullTime(value time.Time) sql.NullTime {
	if value.IsZero() {
		return sql.NullTime{}
	}
	return sql.NullTime{Time: value, Valid: true}
}
