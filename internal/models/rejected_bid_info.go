package models

import (
	"time"

	"github.com/google/uuid"
)

// RejectedBidInfo holds minimal info about a rejected bid for quota refund.
// Returned by BidRepository.RejectAllPendingAndAccepted.
type RejectedBidInfo struct {
	ID        uuid.UUID `db:"id"`
	BidderID  uuid.UUID `db:"bidder_id"`
	CreatedAt time.Time `db:"created_at"`
	Status    string    `db:"status"`
}
