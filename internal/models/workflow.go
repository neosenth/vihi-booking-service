package models

import (
	"database/sql"
	"time"

	"github.com/google/uuid"
)

const (
	WorkflowStateAwaitingHire                = "awaiting_hire"
	WorkflowStateAwaitingProStart            = "awaiting_pro_start"
	WorkflowStateAwaitingStartApproval       = "awaiting_start_approval"
	WorkflowStateInProgress                  = "in_progress"
	WorkflowStateCompletionRequested         = "completion_requested"
	WorkflowStateCompleted                   = "completed"
	WorkflowStateCancelledByClient           = "cancelled_by_client"
	WorkflowStateCancelledByPro              = "cancelled_by_pro"
	WorkflowStateCancellationRequestedClient = "cancellation_requested_by_client"
	WorkflowStateCancellationRequestedPro    = "cancellation_requested_by_pro"
	WorkflowStateSuperseded                  = "superseded"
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
	CreatedAt               time.Time      `db:"created_at"`
	UpdatedAt               time.Time      `db:"updated_at"`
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
