//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/docker/go-connections/nat"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"market-ticker-service/internal/store/postgres"
	"market-ticker-service/migrations"
)

// Always provision a disposable database. Never read a workspace DSN.
func newStore(t *testing.T, upgrade bool) *postgres.Store {
	t.Helper()
	store, _ := newStoreWithContainer(t, upgrade)
	return store
}

func newStoreWithContainer(
	t *testing.T,
	upgrade bool,
) (*postgres.Store, testcontainers.Container) {
	t.Helper()
	ctx := t.Context()
	store, db := newUnmigratedStoreWithContainer(t)
	pool := store.Pool
	sqlDB := stdlib.OpenDBFromPool(pool)
	defer func() { _ = sqlDB.Close() }()
	provider, err := goose.NewProvider(goose.DialectPostgres, sqlDB, migrations.FS, goose.WithTableName("market_data.goose_db_version"))
	if err != nil {
		t.Fatal(err)
	}
	if upgrade {
		if _, err = provider.UpTo(ctx, 20261224092154); err != nil {
			t.Fatal(err)
		}
		if err = store.CheckSchema(ctx); err == nil {
			t.Fatal("incomplete migration set passed readiness")
		}
	}
	if _, err = provider.Status(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = provider.Up(ctx); err != nil {
		t.Fatal(err)
	}
	if pending, err := provider.HasPending(ctx); err != nil || pending {
		t.Fatalf("pending migrations: %v %v", pending, err)
	}
	if upgrade {
		for range 3 {
			if _, err = provider.Down(ctx); err != nil {
				t.Fatal(err)
			}
		}
		if _, err = provider.Up(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.CheckSchema(ctx); err != nil {
		t.Fatal(err)
	}
	return store, db
}

func newUnmigratedStoreWithContainer(
	t *testing.T,
) (*postgres.Store, testcontainers.Container) {
	t.Helper()
	ctx := t.Context()
	url := func(host string, p nat.Port) string {
		return fmt.Sprintf("postgres://postgres:test@%s:%s/postgres?sslmode=disable", host, p.Port())
	}
	db, err := testcontainers.Run(ctx, "timescale/timescaledb:latest-pg16",
		testcontainers.WithEnv(map[string]string{"POSTGRES_PASSWORD": "test"}),
		testcontainers.WithExposedPorts("5432/tcp"),
		testcontainers.WithWaitStrategy(wait.ForSQL("5432/tcp", "pgx", url).WithStartupTimeout(time.Minute)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Terminate(context.Background()); err != nil {
			t.Error(err)
		}
	})
	host, err := db.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}
	port, err := db.MappedPort(ctx, "5432/tcp")
	if err != nil {
		t.Fatal(err)
	}
	admin, err := pgxpool.New(ctx, url(host, port))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	_, err = admin.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS timescaledb;
 CREATE USER ticker PASSWORD 'test';
 CREATE ROLE external_service;
 CREATE SCHEMA market_data AUTHORIZATION ticker;
 ALTER ROLE ticker SET search_path TO market_data,public;
 GRANT USAGE ON SCHEMA market_data TO external_service;
 ALTER DEFAULT PRIVILEGES FOR ROLE ticker IN SCHEMA market_data GRANT SELECT,INSERT,UPDATE,DELETE ON TABLES TO external_service;`)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(ctx, fmt.Sprintf("postgres://ticker:test@%s:%s/postgres?sslmode=disable", host, port.Port()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	store := &postgres.Store{Pool: pool, Group: "ticker-test"}
	return store, db
}

func TestUpgradePreservesInfrastructureGrants(t *testing.T) {
	s := newStore(t, true)
	ctx := t.Context()
	var count int
	err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM timescaledb_information.hypertables WHERE hypertable_schema='market_data' AND hypertable_name='candles'`).Scan(&count)
	if err != nil || count != 1 {
		t.Fatalf("hypertable: %d %v", count, err)
	}
	// The infrastructure owns grants. Check every permission individually because
	// has_table_privilege with a comma-separated list succeeds for any one grant.
	for _, table := range []string{
		"goose_db_version", "processed_trades", "processed_events", "trade_quarantine",
		"input_partitions", "candles", "live_pending", "candle_outbox",
	} {
		for _, privilege := range []string{"SELECT", "INSERT", "UPDATE", "DELETE"} {
			var granted bool
			err := s.Pool.QueryRow(ctx,
				`SELECT has_table_privilege('external_service', $1::text, $2::text)`,
				"market_data."+table, privilege,
			).Scan(&granted)
			if err != nil || !granted {
				t.Errorf("expected %s on %s to be preserved, got %v (error %v)", privilege, table, granted, err)
			}
		}
	}
}
