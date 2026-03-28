package models

import (
	"time"

	"github.com/google/uuid"
)

// RejectedQuoteInfo holds minimal info about a rejected quote for quota refund.
// Returned by QuoteRepository.RejectAllPendingAndAccepted.
type RejectedQuoteInfo struct {
	ID        uuid.UUID `db:"id"`
	QuoterID  uuid.UUID `db:"quoter_id"`
	CreatedAt time.Time `db:"created_at"`
	Status    string    `db:"status"`
}
