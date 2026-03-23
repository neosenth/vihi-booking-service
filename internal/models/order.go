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

// JobOrder represents a contract/order created once a worker is hired.
type JobOrder struct {
	ID uuid.UUID `db:"id"`

	JobID      uuid.UUID `db:"job_id"`
	PosterID   uuid.UUID `db:"poster_id"`
	WorkerID   uuid.UUID `db:"worker_id"`
	HiredBidID uuid.UUID `db:"hired_bid_id"`

	EstimatedPrice int64  `db:"estimated_price"`
	AcceptedPrice  int64  `db:"accepted_price"`
	Currency       string `db:"currency"`

	Status string `db:"status"`

	WorkerAcknowledgedAt sql.NullTime   `db:"worker_acknowledged_at"`
	HappyCode            sql.NullString `db:"happy_code"`
	HappyCodeIssuedAt    sql.NullTime   `db:"happy_code_issued_at"`
	HappyCodeLastSentAt  sql.NullTime   `db:"happy_code_last_sent_at"`

	CreatedAt time.Time    `db:"created_at"`
	UpdatedAt time.Time    `db:"updated_at"`
	ClosedAt  sql.NullTime `db:"closed_at"`
}
