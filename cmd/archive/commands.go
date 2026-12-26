package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"market-ticker-service/internal/archive"
	"market-ticker-service/internal/domain"
	"market-ticker-service/internal/store/postgres"
)

func runArchiveCommand(
	ctx context.Context,
	sink *archive.Archive,
	args []string,
) error {
	switch args[0] {
	case "verify":
		if len(args) != 1 {
			return errors.New("usage: archive verify")
		}

		dsn := os.Getenv("ARCHIVE_POSTGRES_URL")
		if dsn == "" {
			return errors.New("ARCHIVE_POSTGRES_URL is required")
		}

		timeout := 5 * time.Minute

		if raw := os.Getenv("ARCHIVE_VERIFY_TIMEOUT"); raw != "" {
			value, err := time.ParseDuration(raw)
			if err != nil || value <= 0 {
				return errors.New("invalid ARCHIVE_VERIFY_TIMEOUT")
			}
			timeout = value
		}

		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()

		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			return err
		}
		defer pool.Close()

		report, err := sink.Reconcile(
			ctx,
			postgres.NewOutboxStore(pool),
		)

		return errors.Join(
			err,
			json.NewEncoder(os.Stdout).Encode(report),
		)

	case "latest":
		if len(args) != 3 {
			return errors.New("usage: archive latest <interval> <UTC-start>")
		}

		start, err := time.Parse(time.RFC3339, args[2])
		if err != nil {
			return err
		}

		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()

		candle, err := sink.Latest(ctx, domain.Interval(args[1]), start)
		if err != nil {
			return err
		}

		return json.NewEncoder(os.Stdout).Encode(candle)

	default:
		return errors.New("usage: archive [run|verify|latest]")
	}
}
