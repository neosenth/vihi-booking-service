package models

import (
	"database/sql"
	"time"

	"github.com/google/uuid"
)

const (
	OrderStatusActive            = "active"
	OrderStatusCompleted         = "completed"
	OrderStatusCancelledByClient = "cancelled_by_client"
	OrderStatusCancelledByPro    = "cancelled_by_pro"
)

// GigOrder represents a contract/order created once a pro is hired.
type GigOrder struct {
	ID uuid.UUID `db:"id"`

	GigID        uuid.UUID `db:"gig_id"`
	ClientID     uuid.UUID `db:"client_id"`
	ProID        uuid.UUID `db:"pro_id"`
	HiredQuoteID uuid.UUID `db:"hired_quote_id"`

	EstimatedPrice int64  `db:"estimated_price"`
	AcceptedPrice  int64  `db:"accepted_price"`
	Currency       string `db:"currency"`

	Status string `db:"status"`

	CreatedAt time.Time    `db:"created_at"`
	UpdatedAt time.Time    `db:"updated_at"`
	ClosedAt  sql.NullTime `db:"closed_at"`

	// PaymentMethod records how the client paid the pro ("upi"/"cash"; set on
	// completion, record-only).
	PaymentMethod sql.NullString `db:"payment_method"`
}
