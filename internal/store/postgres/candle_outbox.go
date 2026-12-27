package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"market-ticker-service/internal/domain"
)

type OutboxStore struct {
	pool *pgxpool.Pool
}

func NewOutboxStore(pool *pgxpool.Pool) *OutboxStore {
	return &OutboxStore{pool: pool}
}

// Pending returns immutable snapshots whose publication is due.
func (s *OutboxStore) Pending(
	ctx context.Context,
	limit int,
) ([]domain.Snapshot, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT timeframe, open_time, revision, snapshot
		FROM market_data.candle_outbox
		WHERE published_at IS NULL
		  AND next_attempt <= now()
		ORDER BY next_attempt, timeframe, open_time, revision
		LIMIT $1`, limit)

	if err != nil {
		return nil, mapError(err)
	}

	snapshots, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.Snapshot, error) {
		var interval domain.Interval
		var start time.Time
		var revision int64
		var payload []byte
		var candle domain.Snapshot

		if err := row.Scan(&interval, &start, &revision, &payload); err != nil {
			return candle, err
		}

		if err := json.Unmarshal(payload, &candle); err != nil {
			return candle, err
		}

		if candle.Interval != interval ||
			!candle.OpenTime.Equal(start) ||
			candle.Revision != revision ||
			!candle.IsClosed {
			return candle, errors.New("invalid outbox snapshot identity")
		}

		return candle, nil
	})

	return snapshots, mapError(err)
}

// Acknowledge records successful broker delivery.
func (s *OutboxStore) Acknowledge(
	ctx context.Context,
	c domain.Snapshot,
) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE market_data.candle_outbox
		SET published_at = now()
		WHERE timeframe = $1
		  AND open_time = $2
		  AND revision = $3
		  AND published_at IS NULL`,
		string(c.Interval), c.OpenTime, c.Revision)

	return mapError(err)
}

// Retry retains the snapshot and schedules a bounded exponential backoff.
func (s *OutboxStore) Retry(
	ctx context.Context,
	c domain.Snapshot,
) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE market_data.candle_outbox
		SET attempts = attempts + 1,
		    next_attempt = now() + make_interval(
		        secs => LEAST(60, 1 << LEAST(attempts, 6))
		    )
		WHERE timeframe = $1
		  AND open_time = $2
		  AND revision = $3
		  AND published_at IS NULL`,
		string(c.Interval), c.OpenTime, c.Revision)

	return mapError(err)
}
