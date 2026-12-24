package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"market-ticker-service/internal/domain"
)

// LiveStore owns one PostgreSQL session. A session lock serializes bootstrap
// and delivery across replicas without holding a transaction during Redis I/O.
type LiveStore struct {
	config *pgx.ConnConfig
	conn   *pgx.Conn
}

func NewLiveStore(pool *pgxpool.Pool) *LiveStore {
	return &LiveStore{config: pool.Config().ConnConfig}
}

func (s *LiveStore) Acquire(ctx context.Context) error {
	conn, err := pgx.ConnectConfig(ctx, s.config)
	if err != nil {
		return mapError(err)
	}
	var held bool
	err = conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtextextended('market_data.live_pending',0))`).Scan(&held)
	if err != nil || !held {
		_ = conn.Close(ctx)
		if err != nil {
			return mapError(err)
		}
		return errors.New("another ticker holds the live publisher lock")
	}
	s.conn = conn
	return nil
}

func (s *LiveStore) Close(ctx context.Context) error {
	return s.conn.Close(ctx)
}

func (s *LiveStore) Recent(ctx context.Context, i domain.Interval, limit int) ([]domain.Snapshot, error) {
	rows, err := s.conn.Query(ctx, `SELECT `+snapshotColumns+`
		FROM market_data.candles
		WHERE timeframe=$1 ORDER BY open_time DESC LIMIT $2`, string(i), limit)
	if err != nil {
		return nil, mapError(err)
	}
	return collectSnapshots(rows)
}

// The publisher lock is the claim. Read the keys and snapshots in one
// statement so a concurrent trade cannot mix two revisions.
func (s *LiveStore) Pending(ctx context.Context, limit int) ([]domain.Snapshot, error) {
	rows, err := s.conn.Query(ctx, `
		WITH pending AS MATERIALIZED (
			SELECT timeframe, open_time, revision, pending_at
			FROM market_data.live_pending
			ORDER BY pending_at, timeframe, open_time
			LIMIT $1
		)
		SELECT `+snapshotColumns+`
		FROM pending JOIN market_data.candles USING (timeframe, open_time, revision)
		ORDER BY pending_at, timeframe, open_time`, limit)
	if err != nil {
		return nil, mapError(err)
	}
	return collectSnapshots(rows)
}

func (s *LiveStore) Acknowledge(ctx context.Context, c domain.Snapshot) error {
	// A zero row count means a newer snapshot is already waiting.
	_, err := s.conn.Exec(ctx, `DELETE FROM market_data.live_pending
		WHERE timeframe=$1 AND open_time=$2 AND revision=$3`, string(c.Interval), c.OpenTime, c.Revision)
	return mapError(err)
}

func (s *LiveStore) PendingStats(ctx context.Context) (count, age int64, err error) {
	err = s.conn.QueryRow(ctx, `SELECT count(*),
			GREATEST(0, floor(extract(epoch FROM now() - min(pending_at))))::bigint
		FROM market_data.live_pending`).Scan(&count, &age)
	return count, age, mapError(err)
}
