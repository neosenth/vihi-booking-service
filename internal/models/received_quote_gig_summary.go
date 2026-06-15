package models

import (
	"time"

	"github.com/google/uuid"
)

// ReceivedQuoteGigSummary represents a poster-owned gig with active received quotes.
type ReceivedQuoteGigSummary struct {
	GigID            uuid.UUID `db:"gig_id"`
	ContentID        uuid.UUID `db:"content_id"`
	GigTitle         string    `db:"gig_title"`
	GigTitleLocale   string    `db:"gig_title_locale"`
	ReceivedState    string    `db:"received_state"`
	ActiveQuoteCount int       `db:"active_quote_count"`
	BestQuoteAmount  int64     `db:"best_quote_amount"`
	Currency         string    `db:"currency"`
	LatestQuoteAt    time.Time `db:"latest_quote_at"`
}
