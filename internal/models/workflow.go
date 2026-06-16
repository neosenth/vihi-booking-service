package models

import (
	"database/sql"
	"time"

	"github.com/google/uuid"
)

const (
	WorkflowStateAwaitingHire                = "awaiting_hire"
	WorkflowStateAwaitingAdvancePayment      = "awaiting_advance_payment"
	WorkflowStateAwaitingProStart            = "awaiting_pro_start"
	WorkflowStateAwaitingStartApproval       = "awaiting_start_approval"
	WorkflowStateInProgress                  = "in_progress"
	WorkflowStateCompletionRequested         = "completion_requested"
	WorkflowStateDisputeRaised               = "dispute_raised"
	WorkflowStateCompleted                   = "completed"
	WorkflowStateCancelledByClient           = "cancelled_by_client"
	WorkflowStateCancelledByPro              = "cancelled_by_pro"
	WorkflowStateCancellationRequestedClient = "cancellation_requested_by_client"
	WorkflowStateCancellationRequestedPro    = "cancellation_requested_by_pro"
	WorkflowStateSuperseded                  = "superseded"
)

// Escrow status values persisted on gig_workflow_instances.escrow_status. This
// is the gig-side display mirror of payment-service's authoritative money state;
// the payment rail remains the source of truth.
const (
	EscrowStatusPending  = "pending"  // PAY_ADVANCE enqueued, advance not yet confirmed held
	EscrowStatusHeld     = "held"     // EscrowHeld event applied; funds in escrow
	EscrowStatusReleased = "released" // EscrowReleased event applied
	EscrowStatusPaidOut  = "paid_out" // PayoutCompleted event applied
	EscrowStatusRefunded = "refunded" // RefundCompleted event applied
	EscrowStatusFailed   = "failed"   // PaymentFailed event applied
)

const (
	WorkflowCardKindActionable    = "actionable"
	WorkflowCardKindInformational = "informational"
	WorkflowCardKindMilestone     = "milestone"
)

type GigWorkflowInstance struct {
	ID                      uuid.UUID      `db:"id"`
	GigID                   uuid.UUID      `db:"gig_id"`
	QuoteID                 uuid.UUID      `db:"quote_id"`
	ConversationID          uuid.UUID      `db:"conversation_id"`
	ClientID                uuid.UUID      `db:"client_id"`
	ProID                   uuid.UUID      `db:"pro_id"`
	State                   string         `db:"state"`
	Version                 int64          `db:"version"`
	CompletionSummary       sql.NullString `db:"completion_summary"`
	StartedAt               sql.NullTime   `db:"started_at"`
	CompletionRequestedAt   sql.NullTime   `db:"completion_requested_at"`
	CompletedAt             sql.NullTime   `db:"completed_at"`
	ClientReviewSubmittedAt sql.NullTime   `db:"client_review_submitted_at"`
	ProReviewSubmittedAt    sql.NullTime   `db:"pro_review_submitted_at"`
	CancelledAt             sql.NullTime   `db:"cancelled_at"`
	CancellationRequestedAt sql.NullTime   `db:"cancellation_requested_at"`
	CancellationRequestedBy uuid.NullUUID  `db:"cancellation_requested_by"`
	CancellationReason      sql.NullString `db:"cancellation_reason"`
	CompletionCode          sql.NullString `db:"completion_code"`
	CompletionCodeAttempts  int            `db:"completion_code_attempts"`
	CompletionCodeLockedAt  sql.NullTime   `db:"completion_code_locked_at"`
	NotPaidReportedAt       sql.NullTime   `db:"not_paid_reported_at"`
	NotPaidReason           sql.NullString `db:"not_paid_reason"`
	CompletionProofUrls     StringArray    `db:"completion_proof_urls"`
	StartReminderSentAt     sql.NullTime   `db:"start_reminder_sent_at"`
	ProposedPrice           sql.NullInt64  `db:"proposed_price"`
	ProposedPriceBy         uuid.NullUUID  `db:"proposed_price_by"`
	ProposedPriceAt         sql.NullTime   `db:"proposed_price_at"`
	// PaymentMethod records how the client settled payment on completion
	// ("upi"/"cash"; record-only). CompletionCodeCooldownUntil throttles
	// repeated wrong completion-code entries at "I'm finished".
	PaymentMethod               sql.NullString `db:"payment_method"`
	CompletionCodeCooldownUntil sql.NullTime   `db:"completion_code_cooldown_until"`
	// Pivot (celebrations escrow): AdvancePaymentID is the opaque payment-service
	// payment-intent ref, EscrowStatus mirrors the rail's money state (see the
	// EscrowStatus* constants), and AdvancePaidAt is stamped when the advance is
	// confirmed held. All nullable: a workflow before/without escrow has none set.
	AdvancePaymentID uuid.NullUUID  `db:"advance_payment_id"`
	EscrowStatus     sql.NullString `db:"escrow_status"`
	AdvancePaidAt    sql.NullTime   `db:"advance_paid_at"`
	CreatedAt        time.Time      `db:"created_at"`
	UpdatedAt        time.Time      `db:"updated_at"`
}

func IsWorkflowTerminal(state string) bool {
	switch state {
	case WorkflowStateCompleted,
		WorkflowStateCancelledByClient,
		WorkflowStateCancelledByPro,
		WorkflowStateSuperseded:
		return true
	default:
		return false
	}
}
