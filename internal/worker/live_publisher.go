package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"market-ticker-service/internal/domain"
	"market-ticker-service/internal/observability"
)

const liveBatchSize = 64

type LiveStore interface {
	Acquire(context.Context) error
	Close(context.Context) error
	Recent(context.Context, domain.Interval, int) ([]domain.Snapshot, error)
	Pending(context.Context, int) ([]domain.Snapshot, error)
	Acknowledge(context.Context, domain.Snapshot) error
	PendingStats(context.Context) (int64, int64, error)
}

type LiveCache interface {
	Rebuild(context.Context, domain.Interval, []domain.Snapshot) error
	Publish(context.Context, domain.Snapshot) error
	Check(context.Context) error
	Refresh(context.Context) error
}

type LivePublisher struct {
	Store   LiveStore
	Cache   LiveCache
	Depth   int
	Metrics *observability.LiveMetrics
}

// Run retries independently of ingestion, closing and history reads. After
// any ambiguous failure, rebuild from committed rows before publishing again.
func (p *LivePublisher) Run(ctx context.Context) {
	delay := time.Second
	for ctx.Err() == nil {
		err := p.runSession(ctx)
		if p.Metrics.Healthy.Swap(false) {
			delay = time.Second
		}
		if ctx.Err() != nil {
			return
		}
		p.Metrics.Failures.Add(1)
		slog.Warn("live candle delivery interrupted", "error", err, "retry_in", delay)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		delay = min(delay*2, 15*time.Second)
	}
}

func (p *LivePublisher) runSession(ctx context.Context) error {
	acquire, cancel := context.WithTimeout(ctx, 5*time.Second)
	err := p.Store.Acquire(acquire)
	cancel()
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 2*time.Second)
		defer stop()
		if err := p.Store.Close(closeCtx); err != nil {
			slog.Warn("close live publisher session", "error", err)
		}
	}()
	if err := p.stats(ctx); err != nil {
		return err
	}
	for _, i := range domain.Intervals() {
		if err := p.rebuild(ctx, i); err != nil {
			return fmt.Errorf("bootstrap %s: %w", i, err)
		}
	}
	nextCheck := time.Now().Add(time.Second)
	recovering := true
	for ctx.Err() == nil {
		if !time.Now().Before(nextCheck) {
			if err := p.stats(ctx); err != nil {
				return err
			}
			if err := p.Cache.Check(ctx); err != nil {
				return err
			}
			nextCheck = time.Now().Add(time.Second)
		}
		count, err := p.drain(ctx)
		if err != nil {
			return err
		}
		// During catch-up, re-read even a partial batch. A concurrent trade
		// may have superseded a revision before it was acknowledged.
		if count == liveBatchSize || (recovering && count > 0) {
			continue
		}
		if recovering {
			if err := p.stats(ctx); err != nil {
				return err
			}
			if err := p.Cache.Check(ctx); err != nil {
				return err
			}
			if err := p.Cache.Refresh(ctx); err != nil {
				return err
			}
			recovering = false
			p.Metrics.Healthy.Store(true)
			slog.Info("live candle cache ready")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
	return ctx.Err()
}

func (p *LivePublisher) stats(ctx context.Context) error {
	check, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	count, age, err := p.Store.PendingStats(check)
	if err != nil {
		return err
	}
	p.Metrics.Pending.Store(count)
	p.Metrics.OldestSeconds.Store(age)
	return nil
}

func (p *LivePublisher) rebuild(ctx context.Context, i domain.Interval) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rows, err := p.Store.Recent(ctx, i, p.Depth)
	if err != nil {
		return err
	}
	return p.Cache.Rebuild(ctx, i, rows)
}

func (p *LivePublisher) drain(ctx context.Context) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rows, err := p.Store.Pending(ctx, liveBatchSize)
	if err != nil {
		return 0, err
	}
	for _, row := range rows {
		if err := p.Cache.Publish(ctx, row); err != nil {
			return 0, fmt.Errorf("publish %s start %d revision %d: %w", row.Interval, row.OpenTime.Unix(), row.Revision, err)
		}
		if err := p.Store.Acknowledge(ctx, row); err != nil {
			return 0, err
		}
	}
	return len(rows), nil
}
