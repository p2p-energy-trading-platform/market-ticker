package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"market-ticker-service/internal/domain"
)

// Window starts are whole seconds. Round both bounds up before pgx can
// truncate nanoseconds to PostgreSQL's microsecond precision.
func ceilSecond(t time.Time) time.Time {
	if t.Nanosecond() == 0 {
		return t
	}
	return t.Truncate(time.Second).Add(time.Second)
}

func (s *Store) Latest(ctx context.Context, i domain.Interval, from *time.Time, to time.Time, limit int) ([]domain.Snapshot, error) {
	var lower any
	if from != nil {
		lower = ceilSecond(*from)
	}
	rows, err := s.Pool.Query(ctx, `SELECT `+snapshotColumns+`
		FROM market_data.candles
		WHERE timeframe=$1 AND ($2::timestamptz IS NULL OR open_time >= $2)
		AND open_time < $3 ORDER BY open_time DESC LIMIT $4`, string(i), lower, ceilSecond(to), limit)
	if err != nil {
		return nil, mapError(err)
	}
	return collectSnapshots(rows)
}

func collectSnapshots(rows pgx.Rows) ([]domain.Snapshot, error) {
	candles, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.Snapshot, error) {
		var c domain.Snapshot
		err := row.Scan(scanSnapshot(&c)...)
		return c, err
	})
	return candles, mapError(err)
}
