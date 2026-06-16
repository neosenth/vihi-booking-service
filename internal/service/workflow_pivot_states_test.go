package service

import (
	"testing"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"github.com/google/uuid"
)

// §2.9/§4: the two new pivot states must map to the correct proto enum, have a
// non-empty human label, and (for awaiting_advance_payment) expose PAY_ADVANCE as
// the client's primary action. A missing switch case = UNSPECIFIED proto state +
// a dead/blank ribbon, so these assertions guard against fallthrough.

func TestWorkflowStateToProto_PivotStates(t *testing.T) {
	cases := []struct {
		state string
		want  gigv1.GigWorkflowState
	}{
		{models.WorkflowStateAwaitingAdvancePayment, gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_AWAITING_ADVANCE_PAYMENT},
		{models.WorkflowStateDisputeRaised, gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_DISPUTE_RAISED},
		// Sanity: the post-payment target the EscrowHeld consumer advances to.
		{models.WorkflowStateAwaitingProStart, gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_AWAITING_PRO_START},
	}
	for _, tc := range cases {
		t.Run(tc.state, func(t *testing.T) {
			if got := workflowStateToProto(tc.state); got != tc.want {
				t.Fatalf("workflowStateToProto(%q) = %v, want %v", tc.state, got, tc.want)
			}
			if got := workflowStateToProto(tc.state); got == gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_UNSPECIFIED {
				t.Fatalf("workflowStateToProto(%q) fell through to UNSPECIFIED", tc.state)
			}
		})
	}
}

func TestWorkflowStateLabel_PivotStates(t *testing.T) {
	cases := []struct {
		state string
		want  string
	}{
		{models.WorkflowStateAwaitingAdvancePayment, "Awaiting advance payment"},
		{models.WorkflowStateDisputeRaised, "Dispute raised"},
	}
	for _, tc := range cases {
		t.Run(tc.state, func(t *testing.T) {
			got := workflowStateLabel(tc.state)
			if got != tc.want {
				t.Fatalf("workflowStateLabel(%q) = %q, want %q", tc.state, got, tc.want)
			}
			// The default fallthrough label is the generic "Gig update"; a real
			// state must not land there.
			if got == "Gig update" {
				t.Fatalf("workflowStateLabel(%q) fell through to the generic label", tc.state)
			}
		})
	}
}

// The pivot states must be non-terminal: an in-escrow or disputed booking is
// still an active, resolvable workflow (the cancel/dispute machinery + the
// active-hired IN-list depend on this).
func TestPivotStates_AreNonTerminal(t *testing.T) {
	for _, state := range []string{
		models.WorkflowStateAwaitingAdvancePayment,
		models.WorkflowStateDisputeRaised,
	} {
		if models.IsWorkflowTerminal(state) {
			t.Fatalf("state %q must be non-terminal", state)
		}
	}
}

func TestWorkflowActionsForViewer_AwaitingAdvancePayment_ClientPaysAdvance(t *testing.T) {
	svc := &GigService{}
	clientID := uuid.New()
	proID := uuid.New()
	workflow := &models.GigWorkflowInstance{
		ClientID: clientID,
		ProID:    proID,
		State:    models.WorkflowStateAwaitingAdvancePayment,
	}

	// Client: PAY_ADVANCE is the primary action and requires attention.
	primary, secondary, attention := svc.workflowActionsForViewer(workflow, clientID)
	if primary == nil {
		t.Fatal("expected a client primary action in awaiting_advance_payment")
	}
	if primary.ActionType != gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_PAY_ADVANCE {
		t.Fatalf("expected PAY_ADVANCE primary, got %v", primary.ActionType)
	}
	if primary.Label != "Pay advance" {
		t.Fatalf("expected label %q, got %q", "Pay advance", primary.Label)
	}
	if primary.ActionType == gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_UNSPECIFIED {
		t.Fatal("client primary action fell through to UNSPECIFIED")
	}
	if !attention {
		t.Fatal("awaiting_advance_payment must require client attention")
	}
	if len(secondary) != 0 {
		t.Fatalf("expected no secondary actions, got %#v", secondary)
	}

	// Pro: no action, just waits for the client to pay. No false attention flag.
	primary, _, attention = svc.workflowActionsForViewer(workflow, proID)
	if primary != nil {
		t.Fatalf("pro must have no action in awaiting_advance_payment, got %#v", primary)
	}
	if attention {
		t.Fatal("pro must not be flagged for attention while waiting for the advance")
	}
}

// A raised dispute is resolved by staff via the admin path, not a participant
// action: both sides see an informational, attention-flagged card with no action.
func TestWorkflowActionsForViewer_DisputeRaised_NoParticipantAction(t *testing.T) {
	svc := &GigService{}
	clientID := uuid.New()
	proID := uuid.New()
	workflow := &models.GigWorkflowInstance{
		ClientID: clientID,
		ProID:    proID,
		State:    models.WorkflowStateDisputeRaised,
	}
	for _, viewer := range []uuid.UUID{clientID, proID} {
		primary, secondary, attention := svc.workflowActionsForViewer(workflow, viewer)
		if primary != nil || len(secondary) != 0 {
			t.Fatalf("dispute_raised must offer no participant action, got %#v / %#v", primary, secondary)
		}
		if !attention {
			t.Fatal("dispute_raised must require attention (it is in review)")
		}
	}
}

// §2.7 display mirror: escrow_status drives the PaymentStatus chip, and an
// awaiting_advance_payment workflow without an escrow_status yet still shows
// ADVANCE_PENDING (never blank/UNSPECIFIED for an in-escrow booking).
func TestWorkflowPaymentStatus_PivotMapping(t *testing.T) {
	cases := []struct {
		name         string
		state        string
		escrowStatus string
		want         gigv1.PaymentStatus
	}{
		{"awaiting advance, no escrow yet", models.WorkflowStateAwaitingAdvancePayment, "", gigv1.PaymentStatus_PAYMENT_STATUS_ADVANCE_PENDING},
		{"escrow pending", models.WorkflowStateAwaitingAdvancePayment, models.EscrowStatusPending, gigv1.PaymentStatus_PAYMENT_STATUS_ADVANCE_PENDING},
		{"escrow held", models.WorkflowStateAwaitingProStart, models.EscrowStatusHeld, gigv1.PaymentStatus_PAYMENT_STATUS_ESCROW_HELD},
		{"escrow released", models.WorkflowStateCompleted, models.EscrowStatusReleased, gigv1.PaymentStatus_PAYMENT_STATUS_PAYOUT_PENDING},
		{"escrow paid out", models.WorkflowStateCompleted, models.EscrowStatusPaidOut, gigv1.PaymentStatus_PAYMENT_STATUS_PAID_OUT},
		{"escrow refunded", models.WorkflowStateCancelledByClient, models.EscrowStatusRefunded, gigv1.PaymentStatus_PAYMENT_STATUS_REFUNDED},
		{"escrow failed", models.WorkflowStateAwaitingAdvancePayment, models.EscrowStatusFailed, gigv1.PaymentStatus_PAYMENT_STATUS_FAILED},
		{"no escrow, pre-payment state", models.WorkflowStateInProgress, "", gigv1.PaymentStatus_PAYMENT_STATUS_NONE},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			workflow := &models.GigWorkflowInstance{State: tc.state}
			if tc.escrowStatus != "" {
				workflow.EscrowStatus = makeNullString(tc.escrowStatus)
			}
			if got := workflowPaymentStatus(workflow); got != tc.want {
				t.Fatalf("workflowPaymentStatus(state=%q escrow=%q) = %v, want %v", tc.state, tc.escrowStatus, got, tc.want)
			}
		})
	}
}

// Once the price is locked for escrow (awaiting_advance_payment) or a dispute is
// open, no new price proposal may be raised (§4.2 workflowPriceProposalEligible).
func TestWorkflowPriceProposalEligible_FrozenInPivotStates(t *testing.T) {
	for _, state := range []string{
		models.WorkflowStateAwaitingAdvancePayment,
		models.WorkflowStateDisputeRaised,
	} {
		wf := &models.GigWorkflowInstance{State: state}
		if workflowPriceProposalEligible(wf) {
			t.Fatalf("price proposal must be frozen in state %q", state)
		}
	}
	// Sanity: it is still eligible where re-negotiation is allowed.
	wf := &models.GigWorkflowInstance{State: models.WorkflowStateAwaitingProStart}
	if !workflowPriceProposalEligible(wf) {
		t.Fatal("price proposal must remain eligible in awaiting_pro_start")
	}
}
