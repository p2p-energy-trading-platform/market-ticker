package worker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"market-ticker-service/internal/domain"
)

const outboxBatchSize = 32

type OutboxStore interface {
	Pending(context.Context, int) ([]domain.Snapshot, error)
	Acknowledge(context.Context, domain.Snapshot) error
	Retry(context.Context, domain.Snapshot) error
}

type CandlePublisher interface {
	Publish(context.Context, domain.Snapshot) error
}

type OutboxPublisher struct {
	Store    OutboxStore
	Producer CandlePublisher
}

func (p *OutboxPublisher) Run(ctx context.Context) {
	for ctx.Err() == nil {
		count, err := p.step(ctx)
		delay := 250 * time.Millisecond

		if err != nil {
			if ctx.Err() != nil {
				return
			}

			slog.Warn("candle outbox publication failed", "error", err)
			delay = time.Second
		} else if count == outboxBatchSize {
			continue
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func (p *OutboxPublisher) step(ctx context.Context) (int, error) {
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	rows, err := p.Store.Pending(readCtx, outboxBatchSize)
	cancel()

	if err != nil {
		return 0, err
	}

	for i, candle := range rows {
		sendCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		err := p.Producer.Publish(sendCtx, candle)
		cancel()

		if err != nil {
			retryCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			retryErr := p.Store.Retry(retryCtx, candle)
			cancel()

			return i, errors.Join(err, retryErr)
		}

		// Only acknowledge after Kafka confirms broker delivery.
		ackCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = p.Store.Acknowledge(ackCtx, candle)
		cancel()

		if err != nil {
			return i, err
		}
	}

	return len(rows), nil
}
