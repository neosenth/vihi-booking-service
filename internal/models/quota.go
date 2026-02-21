package models

import (
	"time"
)

// BidQuota tracks daily bid usage per canonical identity key.
type BidQuota struct {
	IdentityKey string    `db:"identity_key"`
	QuotaDate   time.Time `db:"quota_date"`
	DailyLimit  int       `db:"daily_limit"`
	UsedCount   int       `db:"used_count"`
}

// Remaining returns the number of bids remaining today
func (q *BidQuota) Remaining() int {
	r := q.DailyLimit - q.UsedCount
	if r < 0 {
		return 0
	}
	return r
}
