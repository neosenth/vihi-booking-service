package models

import "time"

// GigPostingQuota represents daily gig posting usage and availability.
type GigPostingQuota struct {
	DailyLimit         int
	UsedToday          int
	ActiveReservations int
	Remaining          int
	ResetsAt           time.Time
}

// GigPostReservation captures a reservation slot state for gig posting.
type GigPostReservation struct {
	ID        string
	UserID    string
	ExpiresAt time.Time
}
