package models

import "time"

// JobPostingQuota represents daily job posting usage and availability.
type JobPostingQuota struct {
	DailyLimit         int
	UsedToday          int
	ActiveReservations int
	Remaining          int
	ResetsAt           time.Time
}

// JobPostReservation captures a reservation slot state for job posting.
type JobPostReservation struct {
	ID        string
	UserID    string
	ExpiresAt time.Time
}
