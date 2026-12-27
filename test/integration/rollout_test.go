//go:build integration && rollout

package integration_test

import (
	"os/exec"
	"testing"
	"time"

	"market-ticker-service/internal/domain"
)

const (
	previousRelease = "gridx-market-ticker:release-test-ea45339"
	currentRelease  = "gridx-market-ticker:release-test-906a34e"
)

func TestReleaseMigrationCompatibility(t *testing.T) {
	store, _ := newUnmigratedStoreWithContainer(t)
	ctx := t.Context()

	dsn := store.Pool.Config().ConnString()

	migrate := func(image, command string) {
		t.Helper()

		output, err := exec.CommandContext(
			ctx,
			"docker", "run", "--rm",
			"--network", "host",
			"--pull", "never",
			"-e", "POSTGRES_URL="+dsn,
			"--entrypoint", "/migrate",
			image, command,
		).CombinedOutput()

		if err != nil {
			t.Fatalf("migration failed: %v\n%s", err, output)
		}

		t.Log(string(output))
	}

	// Install the previous release's actual migration set.
	migrate(previousRelease, "up")

	if err := store.CheckSchema(ctx); err == nil {
		t.Fatal("old schema unexpectedly passed current release readiness")
	}

	hasColumn := func() bool {
		t.Helper()

		var exists bool

		err := store.Pool.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1
				FROM information_schema.columns
				WHERE table_schema='market_data'
				  AND table_name='candle_outbox'
				  AND column_name='enqueued_at'
			)
		`).Scan(&exists)

		if err != nil {
			t.Fatal(err)
		}

		return exists
	}

	if hasColumn() {
		t.Fatal("previous release already contains the new migration")
	}

	// Establish existing candles, durable progress and pending work.
	at := time.Date(2026, 12, 20, 10, 15, 0, 0, time.UTC)

	if err := store.CheckPartition(
		ctx, "rollout-test", 0, 0, 10, -1,
	); err != nil {
		t.Fatal(err)
	}

	trade := fill(at, 4600, 2000)

	if err := store.Process(ctx, domain.Source{
		Topic: "rollout-test",
	}, &trade, "", ""); err != nil {
		t.Fatal(err)
	}

	if err := store.CloseDue(ctx, at.Add(24*time.Hour)); err != nil {
		t.Fatal(err)
	}

	verify := func() {
		t.Helper()

		assertCount(t, store, "processed_trades", 1)
		assertCount(t, store, "processed_events", 1)
		assertCount(t, store, "input_partitions WHERE next_offset=1", 1)
		assertCount(t, store, "candles WHERE is_closed AND revision=2", 6)
		assertCount(t, store, "live_pending", 6)
		assertCount(t, store, "candle_outbox WHERE published_at IS NULL", 6)
	}

	verify()

	snapshots := func() string {
		t.Helper()

		var data string

		err := store.Pool.QueryRow(ctx, `
			SELECT jsonb_agg(
				snapshot ORDER BY timeframe, open_time, revision
			)::text
			FROM market_data.candle_outbox
		`).Scan(&data)

		if err != nil {
			t.Fatal(err)
		}

		return data
	}

	before := snapshots()

	// Apply the new release migration to the existing database.
	started := time.Now()

	migrate(currentRelease, "up")

	t.Logf("Image-based migration upgrade completed in %s", time.Since(started))

	if !hasColumn() {
		t.Fatal("new enqueue timestamp column is missing")
	}

	if err := store.CheckSchema(ctx); err != nil {
		t.Fatal(err)
	}

	verify()

	assertCount(t, store, `
		candle_outbox WHERE enqueued_at IS NULL
	`, 6)

	if snapshots() != before {
		t.Fatal("migration modified immutable outbox snapshots")
	}

	// Reapplying migrations must be safe.
	migrate(currentRelease, "up")

	verify()

	if snapshots() != before {
		t.Fatal("repeated migration modified existing snapshots")
	}

	t.Log("Old schema correctly rejected by current readiness check")
	t.Log("Migration preserved database offsets and pending work")
	t.Log("All six existing immutable outbox snapshots preserved")
	t.Log("Repeated migration succeeded without data changes")
}
