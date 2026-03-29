package models

import (
	"database/sql"
	"time"

	"github.com/google/uuid"
)

const (
	WorkflowStateAwaitingHire                 = "awaiting_hire"
	WorkflowStateAwaitingWorkerStart          = "awaiting_worker_start"
	WorkflowStateAwaitingStartApproval        = "awaiting_start_approval"
	WorkflowStateInProgress                   = "in_progress"
	WorkflowStateCompletionRequested          = "completion_requested"
	WorkflowStateCompleted                    = "completed"
	WorkflowStateCancelledByPoster            = "cancelled_by_poster"
	WorkflowStateCancelledByWorker            = "cancelled_by_worker"
	WorkflowStateCancellationRequestedPoster  = "cancellation_requested_by_poster"
	WorkflowStateCancellationRequestedWorker  = "cancellation_requested_by_worker"
	WorkflowStateSuperseded                   = "superseded"
)

const (
	WorkflowCardKindActionable   = "actionable"
	WorkflowCardKindInformational = "informational"
	WorkflowCardKindMilestone    = "milestone"
)

type GigWorkflowInstance struct {
	ID                      uuid.UUID      `db:"id"`
	GigID                   uuid.UUID      `db:"gig_id"`
	QuoteID                   uuid.UUID      `db:"quote_id"`
	ConversationID          uuid.UUID      `db:"conversation_id"`
	PosterID                uuid.UUID      `db:"poster_id"`
	WorkerID                uuid.UUID      `db:"worker_id"`
	State                   string         `db:"state"`
	Version                 int64          `db:"version"`
	CompletionSummary       sql.NullString `db:"completion_summary"`
	StartedAt               sql.NullTime   `db:"started_at"`
	CompletionRequestedAt   sql.NullTime   `db:"completion_requested_at"`
	CompletedAt             sql.NullTime   `db:"completed_at"`
	PosterReviewSubmittedAt sql.NullTime   `db:"poster_review_submitted_at"`
	WorkerReviewSubmittedAt sql.NullTime   `db:"worker_review_submitted_at"`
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
		WorkflowStateCancelledByPoster,
		WorkflowStateCancelledByWorker,
		WorkflowStateSuperseded:
		return true
	default:
		return false
	}
}
