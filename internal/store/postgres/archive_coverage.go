package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"market-ticker-service/internal/domain"
)

// WalkArchiveCoverage reads a consistent database snapshot without modifying it.
func (s *OutboxStore) WalkArchiveCoverage(
	ctx context.Context,
	visit func(domain.Snapshot) error,
) error {
	return pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	}, func(tx pgx.Tx) error {
		var missing int64

		err := tx.QueryRow(ctx, `
			SELECT count(*)
			FROM market_data.candles c
			WHERE c.is_closed
			AND NOT EXISTS (
				SELECT 1
				FROM market_data.candle_outbox o
				WHERE o.timeframe = c.timeframe
				AND o.open_time = c.open_time
				AND o.revision = c.revision
			)
		`).Scan(&missing)

		if err != nil {
			return err
		}

		if missing > 0 {
			return fmt.Errorf("%d closed candles have no outbox revision", missing)
		}

		rows, err := tx.Query(ctx, `
			SELECT timeframe, open_time, revision, snapshot
			FROM market_data.candle_outbox
			ORDER BY timeframe, open_time, revision
		`)
		if err != nil {
			return err
		}

		defer rows.Close()

		for rows.Next() {
			var interval domain.Interval
			var openTime time.Time
			var revision int64
			var payload []byte
			var candle domain.Snapshot

			if err := rows.Scan(
				&interval, &openTime, &revision, &payload,
			); err != nil {
				return err
			}

			if err := json.Unmarshal(payload, &candle); err != nil {
				return err
			}

			if !candle.IsClosed ||
				candle.Interval != interval ||
				!candle.OpenTime.Equal(openTime) ||
				candle.Revision != revision {
				return fmt.Errorf("inconsistent outbox revision")
			}

			if err := visit(candle); err != nil {
				return err
			}
		}

		if err := rows.Err(); err != nil {
			return err
		}

		rows.Close()

		// Also verify current authoritative closed candle values.
		current, err := tx.Query(ctx, `
			SELECT `+snapshotColumns+`
			FROM market_data.candles
			WHERE is_closed
		`)

		if err != nil {
			return err
		}
		defer current.Close()

		for current.Next() {
			var candle domain.Snapshot

			if err := current.Scan(scanSnapshot(&candle)...); err != nil {
				return err
			}

			if err := visit(candle); err != nil {
				return err
			}
		}

		return current.Err()
	})
}
