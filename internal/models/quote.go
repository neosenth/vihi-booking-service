package models

import (
	"database/sql"
	"time"

	"github.com/google/uuid"
)

// Quote status constants
const (
	QuoteStatusPending   = "pending"
	QuoteStatusAccepted  = "accepted"
	QuoteStatusRejected  = "rejected"
	QuoteStatusWithdrawn = "withdrawn"
	QuoteStatusHired     = "hired"
)

// Quote represents a quote on a gig
type Quote struct {
	ID       uuid.UUID `db:"id"`
	GigID    uuid.UUID `db:"gig_id"`
	QuoterID uuid.UUID `db:"quoter_id"`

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
