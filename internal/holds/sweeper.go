// Package holds runs the background sweeper that releases abandoned slot holds.
package holds

import (
	"context"
	"log"
	"time"
)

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
		t := time.NewTicker(s.interval)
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
