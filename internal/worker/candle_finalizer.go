package worker

import (
	"context"
	"log/slog"
	"time"
)

type FinalizerStore interface {
	CloseDue(context.Context, time.Time) error
}

type offsetSource interface {
	stable(context.Context) (Offsets, error)
	committed(context.Context) (Offsets, error)
}

type Finalizer struct {
	Progress offsetSource
	Store    FinalizerStore
	Grace    time.Duration
	Ready    func(bool)
	target   Offsets
	cutoff   time.Time
}

func (f *Finalizer) Run(ctx context.Context) {
	ticks := time.NewTicker(time.Second)
	defer ticks.Stop()
	defer f.Ready(false)
	for ctx.Err() == nil {
		check, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := f.step(check, time.Now().UTC())
		cancel()
		if err != nil && ctx.Err() == nil {
			f.Ready(false)
			slog.Warn("candle finalization paused", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticks.C:
		}
	}
}

// Freeze both the event-time cutoff and the stable offsets. Newer records
// must not move the catch-up target while this batch is waiting.
func (f *Finalizer) step(ctx context.Context, now time.Time) error {
	if f.target == nil {
		target, err := f.Progress.stable(ctx)
		if err != nil {
			return err
		}
		f.target = target
		f.cutoff = now.Add(-f.Grace)
	}
	current, err := f.Progress.committed(ctx)
	if err != nil {
		return err
	}
	if len(current) != len(f.target) {
		f.target = nil
		f.Ready(false)
		return nil
	}
	if !caughtUp(f.target, current) {
		return nil
	}
	if err = f.Store.CloseDue(ctx, f.cutoff); err != nil {
		return err
	}
	f.target = nil
	f.Ready(true)
	return nil
}
