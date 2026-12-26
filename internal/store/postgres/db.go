package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pressly/goose/v3"

	"market-ticker-service/internal/observability"
	"market-ticker-service/migrations"
)

type Store struct {
	Metrics      *observability.Metrics
	Pool         *pgxpool.Pool
	Group        string
	VerifiedFrom *time.Time
}

// CheckSchema is read-only. Only cmd/migrate may create the version table.
func (s *Store) CheckSchema(ctx context.Context) error {
	files, err := migrations.FS.ReadDir(".")
	if err != nil {
		return err
	}
	for _, file := range files {
		version, err := goose.NumericComponent(file.Name())
		if err != nil {
			return err
		}
		var ok bool
		err = s.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM market_data.goose_db_version WHERE version_id=$1 AND is_applied)`, version).Scan(&ok)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("missing migration %s", file.Name())
		}
	}
	return nil
}

// CheckPartition records the first verified start. A restored database cannot
// safely resume from group offsets ahead of its durable record of processing.
func (s *Store) CheckPartition(ctx context.Context, topic string, p int32, start, end, committed int64) error {
	err := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			INSERT INTO market_data.input_partitions
			(topic,group_id,partition_id,start_offset,next_offset,verified_from)
			VALUES ($1,$2,$3,$4,$4,$5) ON CONFLICT DO NOTHING`, topic, s.Group, p, start, s.VerifiedFrom)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 1 && (committed > start || (start > 0 && s.VerifiedFrom == nil)) {
			return ErrUnsafeOffset
		}
		var first, next int64
		var initial *int64
		var same bool
		err = tx.QueryRow(ctx, `
			SELECT start_offset,next_offset,first_record_offset,verified_from IS NOT DISTINCT FROM $4::timestamptz
			FROM market_data.input_partitions WHERE topic=$1 AND group_id=$2 AND partition_id=$3`, topic, s.Group, p, s.VerifiedFrom).Scan(&first, &next, &initial, &same)
		if err != nil {
			return err
		}
		if !same || next > end || committed > end || committed > next {
			return ErrUnsafeOffset
		}
		if committed < 0 {
			// The initial commit may fail after the first durable record.
			if start != first || (initial != nil && next > *initial+1) {
				return ErrUnsafeOffset
			}
		} else if committed < start {
			return ErrUnsafeOffset
		}
		return nil
	})
	return mapError(err)
}
