package postgres

import (
	"context"
	"time"

	"market-ticker-service/internal/observability"
)

func (s *Store) ReadBacklog(
	ctx context.Context,
	grace time.Duration,
) (observability.BacklogSnapshot, error) {
	var result observability.BacklogSnapshot

	err := s.Pool.QueryRow(ctx, `
		WITH live AS (
			SELECT count(*) AS pending,
				GREATEST(0, floor(extract(epoch FROM
					now() - min(pending_at))))::bigint AS oldest
			FROM market_data.live_pending
		),
		outbox AS (
			SELECT count(*) AS pending,
				GREATEST(0, floor(extract(epoch FROM
					now() - min(enqueued_at))))::bigint AS oldest,
				count(*) FILTER (
					WHERE enqueued_at IS NULL
				) AS unknown_age
			FROM market_data.candle_outbox
			WHERE published_at IS NULL
		),
		overdue AS (
			SELECT count(*) AS pending,
				GREATEST(0, floor(extract(epoch FROM
					now() - ($1::bigint * interval '1 microsecond')
					- min(close_time))))::bigint AS oldest
			FROM market_data.candles
			WHERE NOT is_closed
			  AND close_time <=
				  now() - ($1::bigint * interval '1 microsecond')
		)
		SELECT live.pending, live.oldest,
			outbox.pending, outbox.oldest, outbox.unknown_age,
			overdue.pending, overdue.oldest
		FROM live CROSS JOIN outbox CROSS JOIN overdue
	`, grace.Microseconds()).Scan(
		&result.LivePending,
		&result.LiveOldestSeconds,
		&result.OutboxPending,
		&result.OutboxOldestSeconds,
		&result.OutboxUnknownAge,
		&result.OverdueCandles,
		&result.OverdueOldestSeconds,
	)

	return result, mapError(err)
}
