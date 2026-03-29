package models

import (
	"database/sql"
	"time"

	"github.com/google/uuid"
)

const (
	OrderStatusActive            = "active"
	OrderStatusCompleted         = "completed"
	OrderStatusCancelledByPoster = "cancelled_by_poster"
	OrderStatusCancelledByWorker = "cancelled_by_worker"
)

// GigOrder represents a contract/order created once a worker is hired.
type GigOrder struct {
	ID uuid.UUID `db:"id"`

	GigID      uuid.UUID `db:"gig_id"`
	PosterID   uuid.UUID `db:"poster_id"`
	WorkerID   uuid.UUID `db:"worker_id"`
	HiredQuoteID uuid.UUID `db:"hired_quote_id"`

	EstimatedPrice int64  `db:"estimated_price"`
	AcceptedPrice  int64  `db:"accepted_price"`
	Currency       string `db:"currency"`

	Status string `db:"status"`

	CreatedAt time.Time    `db:"created_at"`
	UpdatedAt time.Time    `db:"updated_at"`
	ClosedAt  sql.NullTime `db:"closed_at"`
}
