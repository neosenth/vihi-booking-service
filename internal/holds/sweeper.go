// Package holds runs the background sweeper that releases abandoned slot holds.
package holds

import (
	"context"
	"log"
	"time"
)

// maxSweepInterval caps the adaptive backoff. A minute-by-minute DELETE is
// right when checkouts are being abandoned and ruinous when they are not: on a
// scale-to-zero deployment any recurring query keeps the managed Postgres awake
// permanently, which is billed by compute-time. So back off toward this ceiling
// while the sweep finds nothing and snap back to the configured interval the
// moment it deletes a row.
//
// Nothing depends on the sweep being timely: availability and conflict checks
// already exclude holds via `hold_expires_at > NOW()`, so an expired hold frees
// its slot immediately whether or not the row has been reaped yet. The sweep is
// table hygiene only, and a delayed one loses nothing.
//
// The ceiling MUST exceed the ~15-minute Cloud Run container lifetime. At 10
// minutes the first tick landed while the instance was still alive -- measured
// 2026-08-07: boot 21:58:39, Postgres woken 22:08:45, exactly +10m -- which
// wakes the database for another ~20 minutes on a container that a bot started.
// Above the container's life the tick is only ever reached when real traffic is
// keeping the instance alive, which is the only time this work matters.
const maxSweepInterval = 60 * time.Minute

// HoldStore is the persistence surface the sweeper needs (satisfied by
// *repository.BookingRepository).
type HoldStore interface {
	SweepExpiredHolds(ctx context.Context) (int64, error)
}

// Sweeper periodically hard-deletes expired pending_payment holds so an
// abandoned checkout frees its slot and the bookings table stays clean.
type Sweeper struct {
	store    HoldStore
	interval time.Duration
	cancel   context.CancelFunc
	done     chan struct{}
}

// NewSweeper builds a sweeper that runs every interval (defaulting to 1m when
// non-positive).
func NewSweeper(store HoldStore, interval time.Duration) *Sweeper {
	if interval <= 0 {
		interval = time.Minute
	}
	return &Sweeper{store: store, interval: interval}
}

// Start launches the sweep loop in a background goroutine; call Stop to end it.
func (s *Sweeper) Start(ctx context.Context) {
	ctx, s.cancel = context.WithCancel(ctx)
	s.done = make(chan struct{})
	go func() {
		defer close(s.done)
		// A timer, not a ticker: the delay changes between iterations.
		//
		// Start at the ceiling, not the configured interval: the first sweep
		// would otherwise query Postgres shortly after every cold start --
		// including boots caused by bots -- and wake the database before anyone
		// has asked for anything. A hold that outlives its slot is released on
		// the next sweep once real traffic is keeping the container alive, which
		// is also the only time a held slot can actually matter to a user.
		// See LAZY_DB_PLAN.md.
		delay := maxSweepInterval
		t := time.NewTimer(delay)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				sweepCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
				n, err := s.store.SweepExpiredHolds(sweepCtx)
				cancel()
				if err != nil {
					log.Printf("Hold sweeper: %v", err)
				} else if n > 0 {
					log.Printf("Hold sweeper: released %d expired hold(s)", n)
				}
				if n > 0 {
					delay = s.interval
				} else if delay < maxSweepInterval {
					delay *= 2
					if delay > maxSweepInterval {
						delay = maxSweepInterval
					}
				}
				t.Reset(delay)
			}
		}
	}()
}

// Stop signals the loop to exit and waits for it to finish.
func (s *Sweeper) Stop() {
	if s.cancel != nil {
		s.cancel()
	}
	if s.done != nil {
		<-s.done
	}
}
