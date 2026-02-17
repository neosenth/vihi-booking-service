package models

import (
	"database/sql"
	"time"

	"github.com/google/uuid"
)

// Bid status constants
const (
	BidStatusPending   = "pending"
	BidStatusAccepted  = "accepted"
	BidStatusRejected  = "rejected"
	BidStatusWithdrawn = "withdrawn"
	BidStatusHired     = "hired"
)

// Bid represents a bid on a job
type Bid struct {
	ID       uuid.UUID `db:"id"`
	JobID    uuid.UUID `db:"job_id"`
	BidderID uuid.UUID `db:"bidder_id"`

	Amount         int64          `db:"amount"`
	Currency       string         `db:"currency"`
	Pitch          sql.NullString `db:"pitch"`
	StartDate      sql.NullTime   `db:"start_date"`
	CompletionDate sql.NullTime   `db:"completion_date"`

	Status         string        `db:"status"`
	ConversationID uuid.NullUUID `db:"conversation_id"`

	CreatedAt time.Time `db:"created_at"`
	UpdatedAt time.Time `db:"updated_at"`
}
