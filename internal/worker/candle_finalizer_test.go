package worker

import (
	"context"
	"testing"
	"time"
)

type progressStub struct {
	target, offsets Offsets
	closed          []time.Time
}

func (s *progressStub) stable(context.Context) (Offsets, error) { return s.target, nil }

func (s *progressStub) committed(context.Context) (Offsets, error) { return s.offsets, nil }

func (s *progressStub) CloseDue(_ context.Context, at time.Time) error {
	s.closed = append(s.closed, at)
	return nil
}

func TestFixedProgressGate(t *testing.T) {
	s := &progressStub{target: Offsets{0: 10, 1: 8, 2: 0}, offsets: Offsets{0: 10, 1: 7, 2: -1}}
	ready := false
	now := time.Now()
	f := Finalizer{Progress: s, Store: s, Grace: time.Minute, Ready: func(v bool) { ready = v }}
	if err := f.step(t.Context(), now); err != nil || ready || len(s.closed) != 0 {
		t.Fatal("closed despite lag", err)
	}
	s.target = Offsets{0: 20, 1: 18, 2: 0}
	s.offsets[1] = 8
	if err := f.step(t.Context(), now.Add(time.Minute)); err != nil || !ready || len(s.closed) != 1 || !s.closed[0].Equal(now.Add(-time.Minute)) {
		t.Fatal("moving target or cutoff", err)
	}
	if caughtUp(Offsets{0: 1, 2: 0}, Offsets{0: 1, 1: 0}) {
		t.Fatal("missing partition accepted")
	}
}
