package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"market-ticker-service/internal/domain"
)

type conflict string

func (c conflict) Error() string { return string(c) }

// Process records exactly one durable outcome including the partition checkpoint.
// A nil trade with no rejection represents a Kafka transaction marker.
func (s *Store) Process(ctx context.Context, src domain.Source, trade *domain.TradeExecution, stage, reason string) error {
	started := time.Now()
	var corrected []domain.Interval
	result := "control"
	quarantineNew := false

	err := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		if trade != nil {
			if s.VerifiedFrom != nil && trade.ExecutedAt.Before(*s.VerifiedFrom) {
				stage, reason = "reconciliation", "execution predates verified history"
			} else {
				// Roll back the identity claims before quarantining any conflict.
				var duplicate bool
				err := pgx.BeginFunc(ctx, tx, func(inner pgx.Tx) error {
					var applyErr error
					duplicate, applyErr = applyTrade(ctx, inner, src, *trade, &corrected)
					return applyErr
				})
				var cause conflict
				if errors.As(err, &cause) {
					stage, reason = "identity", cause.Error()
				} else if err != nil {
					return err
				} else if duplicate {
					result = "duplicate"
				} else {
					result = "applied"
				}
			}
		}
		if stage != "" {
			result = "quarantined"
			tag, err := tx.Exec(ctx, `
				INSERT INTO market_data.trade_quarantine
				(topic,partition_id,record_offset,stage,reason,payload)
				VALUES ($1,$2,$3,$4,$5,COALESCE($6::bytea,''::bytea)) ON CONFLICT DO NOTHING`,
				src.Topic, src.Partition, src.Offset, stage, reason, src.Value)
			if err != nil {
				return err
			}
			quarantineNew = tag.RowsAffected() == 1
		}
		tag, err := tx.Exec(ctx, `
			UPDATE market_data.input_partitions SET next_offset=GREATEST(next_offset,$4),
			first_record_offset=COALESCE(first_record_offset,$4::bigint-1)
			WHERE topic=$1 AND group_id=$2 AND partition_id=$3`, src.Topic, s.Group, src.Partition, src.Offset+1)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return ErrUnsafeOffset
		}
		return nil
	})
	if err != nil {
		result = "error"
	} else if quarantineNew {
		s.Metrics.ObserveQuarantine(stage)
	}

	if err == nil && result == "applied" {
		for _, interval := range corrected {
			s.Metrics.ObserveCorrection(interval)
		}
	}

	s.Metrics.ObserveTrade(result, time.Since(started))

	return mapError(err)
}

func applyTrade(ctx context.Context, tx pgx.Tx, src domain.Source, t domain.TradeExecution, corrected *[]domain.Interval) (bool, error) {
	fill, err := json.Marshal(t.Fill)
	if err != nil {
		return false, err
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO market_data.processed_trades
		(trade_id,fill,delivery_slot_start,topic,partition_id,record_offset)
		VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING`, t.ID, fill, t.DeliverySlotStart, src.Topic, src.Partition, src.Offset)
	if err != nil {
		return false, err
	}
	duplicate := tag.RowsAffected() == 0
	if duplicate {
		var same bool
		var slot *time.Time
		err = tx.QueryRow(ctx, `
			SELECT fill=$2::jsonb,delivery_slot_start FROM market_data.processed_trades
			WHERE trade_id=$1 FOR UPDATE`, t.ID, fill).Scan(&same, &slot)
		if err != nil {
			return false, err
		}
		if !same {
			return false, conflict("immutable fill changed")
		}
		if t.DeliverySlotStart != nil {
			if slot != nil && !slot.Equal(*t.DeliverySlotStart) {
				return false, conflict("delivery slot changed")
			}
			if slot == nil {
				_, err = tx.Exec(ctx, "UPDATE market_data.processed_trades SET delivery_slot_start=$2 WHERE trade_id=$1", t.ID, t.DeliverySlotStart)
				if err != nil {
					return false, err
				}
			}
		}
	}
	event, err := tx.Exec(ctx, `
		INSERT INTO market_data.processed_events(event_id,trade_id)
		VALUES($1,$2) ON CONFLICT DO NOTHING`, t.EventID, t.ID)
	if err != nil {
		return false, err
	}
	if event.RowsAffected() == 0 {
		var owner uuid.UUID
		if err = tx.QueryRow(ctx, "SELECT trade_id FROM market_data.processed_events WHERE event_id=$1", t.EventID).Scan(&owner); err != nil {
			return false, err
		}
		if owner != t.ID {
			return false, conflict("event belongs to another trade")
		}
	}
	if duplicate {
		return true, nil
	}
	for _, interval := range domain.Intervals() {
		closed, err := applyWindow(ctx, tx, interval, t)
		if err != nil {
			return false, err
		}
		if closed {
			*corrected = append(*corrected, interval)
		}
	}
	return false, nil
}
