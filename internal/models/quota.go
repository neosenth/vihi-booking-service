package models

import (
	"time"
)

// QuoteQuota tracks daily quote usage per canonical identity key.
type QuoteQuota struct {
	IdentityKey string    `db:"identity_key"`
	QuotaDate   time.Time `db:"quota_date"`
	DailyLimit  int       `db:"daily_limit"`
	UsedCount   int       `db:"used_count"`
}

// Remaining returns the number of quotes remaining today
func (q *QuoteQuota) Remaining() int {
	r := q.DailyLimit - q.UsedCount
	if r < 0 {
		return 0
	}
	return r
}
