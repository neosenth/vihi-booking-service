package models

import "github.com/google/uuid"

// UserGigSummary holds aggregated gig counts for a user profile.
type UserGigSummary struct {
	UserID                  uuid.UUID `db:"user_id"`
	PostedGigsCount         int       `db:"posted_gigs_count"`
	CompletedGigsAsProCount int       `db:"completed_gigs_as_pro_count"`
	GigsCount               int       `db:"gigs_count"`
}
