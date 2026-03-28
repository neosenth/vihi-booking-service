package models

import (
	"database/sql"
	"time"

	"github.com/google/uuid"
)

const (
	WorkflowOutboxDestinationContent = "content"
	WorkflowOutboxDestinationChat    = "chat"
	WorkflowOutboxDestinationNATS    = "nats"

	WorkflowOutboxOperationGigContentSync           = "gig_content_sync"
	WorkflowOutboxOperationWorkflowProjectionUpsert = "workflow_projection_upsert"
	WorkflowOutboxOperationMilestoneUpsert          = "workflow_milestone_upsert"
	WorkflowOutboxOperationGigEventPublish          = "gig_event_publish"

	WorkflowOutboxStatusPending    = "pending"
	WorkflowOutboxStatusLeased     = "leased"
	WorkflowOutboxStatusDispatched = "dispatched"
	WorkflowOutboxStatusDeadLetter = "dead_letter"
)

type GigWorkflowEvent struct {
	ID                 uuid.UUID     `db:"id"`
	WorkflowInstanceID uuid.NullUUID `db:"workflow_instance_id"`
	GigID              uuid.UUID     `db:"gig_id"`
	QuoteID            uuid.NullUUID `db:"quote_id"`
	ConversationID     uuid.NullUUID `db:"conversation_id"`
	EventType          string        `db:"event_type"`
	WorkflowVersion    int64         `db:"workflow_version"`
	WorkflowState      string        `db:"workflow_state"`
	ActorID            uuid.UUID     `db:"actor_id"`
	Payload            JSONB         `db:"payload"`
	CreatedAt          time.Time     `db:"created_at"`
}

type GigOutboxEvent struct {
	ID              uuid.UUID      `db:"id"`
	WorkflowEventID uuid.UUID      `db:"workflow_event_id"`
	Destination     string         `db:"destination"`
	Operation       string         `db:"operation"`
	IdempotencyKey  string         `db:"idempotency_key"`
	Payload         JSONB          `db:"payload"`
	Status          string         `db:"status"`
	AttemptCount    int            `db:"attempt_count"`
	AvailableAt     time.Time      `db:"available_at"`
	LeaseOwner      sql.NullString `db:"lease_owner"`
	LeaseExpiresAt  sql.NullTime   `db:"lease_expires_at"`
	LastError       sql.NullString `db:"last_error"`
	CreatedAt       time.Time      `db:"created_at"`
	UpdatedAt       time.Time      `db:"updated_at"`
	DispatchedAt    sql.NullTime   `db:"dispatched_at"`
}
