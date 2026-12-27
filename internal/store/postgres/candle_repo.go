package postgres

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"

	"market-ticker-service/internal/domain"
)

const snapshotColumns = `
	timeframe,open_time,close_time,open_price,high_price,low_price,close_price,
	volume_wh,trade_count,is_closed,revision`
const candleColumns = snapshotColumns + `,first_seconds,first_nanos,first_trade_id,last_seconds,last_nanos,last_trade_id`

func values(c domain.Candle) []any {
	return []any{string(c.Interval), c.OpenTime, c.CloseTime, c.Open, c.High, c.Low, c.Close, c.VolumeWh, c.TradeCount, c.IsClosed, c.Revision,
		c.First.Seconds, c.First.Nanos, c.First.ID, c.Last.Seconds, c.Last.Nanos, c.Last.ID}
}

func scanSnapshot(c *domain.Snapshot) []any {
	return []any{&c.Interval, &c.OpenTime, &c.CloseTime, &c.Open, &c.High, &c.Low, &c.Close, &c.VolumeWh, &c.TradeCount, &c.IsClosed, &c.Revision}
}

func applyWindow(ctx context.Context, tx pgx.Tx, i domain.Interval, t domain.TradeExecution) (bool, error) {
	c := domain.NewCandle(i, t.ExecutedAt)
	if err := c.Apply(t); err != nil {
		return false, err
	}
	tag, err := tx.Exec(ctx, `INSERT INTO market_data.candles (`+candleColumns+`
		)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)
		ON CONFLICT DO NOTHING`, values(c)...)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		dest := append(scanSnapshot(&c.Snapshot), &c.First.Seconds, &c.First.Nanos, &c.First.ID, &c.Last.Seconds, &c.Last.Nanos, &c.Last.ID)
		err = tx.QueryRow(ctx, `SELECT `+candleColumns+`
			FROM market_data.candles
			WHERE timeframe=$1 AND open_time=$2 FOR UPDATE`, string(i), c.OpenTime).Scan(dest...)
		if err != nil {
			return false, err
		}
		if err = c.Apply(t); err != nil {
			return false, err
		}
		_, err = tx.Exec(ctx, `
			UPDATE market_data.candles SET close_time=$3,open_price=$4,high_price=$5,
			low_price=$6,close_price=$7,volume_wh=$8,trade_count=$9,is_closed=$10,revision=$11,
			first_seconds=$12,first_nanos=$13,first_trade_id=$14,last_seconds=$15,last_nanos=$16,last_trade_id=$17
			WHERE timeframe=$1 AND open_time=$2`, values(c)...)
		if err != nil {
			return false, err
		}
	}
	return c.IsClosed, enqueue(ctx, tx, c.Snapshot)
}

func enqueue(ctx context.Context, tx pgx.Tx, c domain.Snapshot) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO market_data.live_pending(timeframe,open_time,revision)
		VALUES ($1,$2,$3) ON CONFLICT (timeframe,open_time) DO UPDATE SET
		revision=excluded.revision,pending_at=now(),attempts=0,next_attempt=now()`, string(c.Interval), c.OpenTime, c.Revision)
	if err != nil || !c.IsClosed {
		return err
	}
	c.OpenTime, c.CloseTime = c.OpenTime.UTC(), c.CloseTime.UTC()
	snapshot, err := json.Marshal(c)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO market_data.candle_outbox(timeframe,open_time,revision,snapshot)
		VALUES($1,$2,$3,$4)`, string(c.Interval), c.OpenTime, c.Revision, snapshot)
	return err
}

// CloseDue locks one row at a time. The predicate is rechecked after a concurrent update.
func (s *Store) CloseDue(ctx context.Context, cutoff time.Time) error {
	for {
		closed := false
		var c domain.Candle
		err := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
			err := tx.QueryRow(ctx, `SELECT `+snapshotColumns+`
				FROM market_data.candles
				WHERE NOT is_closed AND close_time<=$1 ORDER BY close_time LIMIT 1 FOR UPDATE SKIP LOCKED`, cutoff).Scan(scanSnapshot(&c.Snapshot)...)
			if err == pgx.ErrNoRows {
				return nil
			}
			if err != nil {
				return err
			}
			if err = c.Finalize(); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `
				UPDATE market_data.candles SET is_closed=true,revision=$3
				WHERE timeframe=$1 AND open_time=$2 AND NOT is_closed`, string(c.Interval), c.OpenTime, c.Revision)
			if err != nil {
				return err
			}
			closed = true
			return enqueue(ctx, tx, c.Snapshot)
		})
		if err != nil || !closed {
			return mapError(err)
		}

		s.Metrics.ObserveCandleClosed(
			c.Interval, time.Since(c.CloseTime),
		)
	}
}
