//go:build integration

package integration_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	tradev1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/trade/v1"
	kafkacontainer "github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"market-ticker-service/internal/config"
	"market-ticker-service/internal/messaging/kafka"
	"market-ticker-service/internal/store/postgres"
	"market-ticker-service/internal/worker"
)

func TestDatabaseRestoreRecovery(t *testing.T) {
	store, db := newStoreWithContainer(t, false)

	cluster, err := kafkacontainer.Run(
		t.Context(),
		"confluentinc/cp-kafka:7.7.0",
		kafkacontainer.WithClusterID("MkU3OEVBNTcwNTJENDM2Qk"),
	)

	if cluster != nil {
		t.Cleanup(func() {
			if err := cluster.Terminate(context.Background()); err != nil {
				t.Error(err)
			}
		})
	}

	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	brokers, err := cluster.Brokers(ctx)
	if err != nil {
		t.Fatal(err)
	}

	cfg := config.KafkaConfig{
		Brokers:            brokers,
		ClientID:           "ticker-recovery",
		TradeExecutedTopic: "trade.executed.recovery",
		TradeConsumerGroup: store.Group,
	}

	producer, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	admin := kadm.NewClient(producer)

	if _, err := admin.CreateTopic(
		ctx, 1, 1, nil, cfg.TradeExecutedTopic,
	); err != nil {
		t.Fatal(err)
	}

	progress := worker.Progress{
		Admin: admin,
		Topic: cfg.TradeExecutedTopic,
		Group: store.Group,
	}

	at := time.Date(2026, 12, 20, 10, 15, 0, 0, time.UTC)

	produce := func(seconds, price, quantity int64) {
		t.Helper()

		value, err := proto.Marshal(&tradev1.TradeExecuted{
			EventId:        uuid.NewString(),
			TradeId:        uuid.NewString(),
			BuyOrderId:     uuid.NewString(),
			SellOrderId:    uuid.NewString(),
			BuyerUserId:    uuid.NewString(),
			SellerUserId:   uuid.NewString(),
			ExecutionPrice: price,
			Quantity:       quantity,
			ExecutedAt:     timestamppb.New(at.Add(time.Duration(seconds) * time.Second)),
		})

		if err != nil {
			t.Fatal(err)
		}

		if err := producer.ProduceSync(ctx, &kgo.Record{
			Topic:     cfg.TradeExecutedTopic,
			Partition: 0,
			Value:     value,
		}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}

	committed := func() int64 {
		t.Helper()

		offsets, err := admin.FetchOffsetsForTopics(
			ctx, store.Group, cfg.TradeExecutedTopic,
		)

		if err != nil || offsets.Error() != nil {
			return -1
		}

		row, ok := offsets[cfg.TradeExecutedTopic][0]
		if !ok {
			return -1
		}

		return row.At
	}

	consumeUntil := func(target *postgres.Store, want int64) {
		t.Helper()

		if err := progress.Initialize(ctx, target); err != nil {
			t.Fatal(err)
		}

		consumer, err := kafka.NewConsumer(cfg)
		if err != nil {
			t.Fatal(err)
		}

		work, stop := context.WithCancel(ctx)
		done := make(chan struct{})

		go func() {
			defer close(done)
			worker.Consume(work, consumer, target, nil)
		}()

		defer func() {
			stop()
			<-done
			consumer.CloseAllowingRebalance()
		}()

		for {
			if committed() == want {
				return
			}

			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
		}
	}

	runDB := func(args ...string) {
		t.Helper()

		command := append([]string{"env", "PGPASSWORD=test"}, args...)

		code, output, err := db.Exec(ctx, command)
		if err != nil {
			t.Fatal(err)
		}

		body, err := io.ReadAll(output)
		if err != nil {
			t.Fatal(err)
		}

		if code != 0 {
			t.Fatalf("database command failed: %v\n%s", args, body)
		}
	}

	psql := func(database, query string) {
		t.Helper()

		runDB(
			"psql", "-X", "-v", "ON_ERROR_STOP=1",
			"-h", "127.0.0.1", "-U", "postgres",
			"-d", database, "-c", query,
		)
	}

	// Establish the backup checkpoint.
	produce(1, 4600, 2000)
	produce(2, 4800, 500)

	consumeUntil(store, 2)

	if err := store.CloseDue(ctx, at.Add(24*time.Hour)); err != nil {
		t.Fatal(err)
	}

	assertCount(t, store, "processed_trades", 2)
	assertCount(t, store, "candles WHERE is_closed AND revision=3", 6)
	assertCount(t, store, "live_pending", 6)
	assertCount(t, store, "candle_outbox", 6)

	checkpoint := committed()
	if checkpoint != 2 {
		t.Fatalf("incorrect backup checkpoint: %d", checkpoint)
	}

	backupStarted := time.Now()

	runDB(
		"pg_dump", "-h", "127.0.0.1",
		"-U", "postgres", "-d", "postgres",
		"-Fc", "-f", "/tmp/ticker-recovery.dump",
	)

	t.Logf("Backup completed in %s", time.Since(backupStarted))

	// Continue processing after the backup was taken.
	produce(3, 4500, 1200)
	produce(4, 4900, 300)

	consumeUntil(store, 4)

	verifyFinal := func(target *postgres.Store) {
		t.Helper()

		assertCount(t, target, "processed_trades", 4)
		assertCount(t, target, "processed_events", 4)
		assertCount(t, target, "trade_quarantine", 0)
		assertCount(t, target, "candles", 6)
		assertCount(t, target, `
			candles WHERE is_closed
			AND open_price=4600
			AND high_price=4900
			AND low_price=4500
			AND close_price=4900
			AND volume_wh=4000
			AND trade_count=4
			AND revision=5`, 6)

		assertCount(t, target, "live_pending WHERE revision=5", 6)
		assertCount(t, target, "candle_outbox", 18)
		assertCount(t, target, "input_partitions WHERE next_offset=4", 1)
	}

	verifyFinal(store)

	outbox := func(target *postgres.Store) string {
		t.Helper()

		var result string

		err := target.Pool.QueryRow(ctx, `
			SELECT jsonb_agg(
				snapshot ORDER BY timeframe, open_time, revision
			)::text
			FROM market_data.candle_outbox
		`).Scan(&result)

		if err != nil {
			t.Fatal(err)
		}

		return result
	}

	expectedOutbox := outbox(store)

	// Restore the older backup into a separate disposable database.
	restoreStarted := time.Now()

	psql("postgres", "CREATE DATABASE ticker_restore TEMPLATE template0")
	psql("ticker_restore", "CREATE EXTENSION IF NOT EXISTS timescaledb")
	psql("ticker_restore", "SELECT timescaledb_pre_restore()")

	runDB(
		"pg_restore", "--exit-on-error",
		"-h", "127.0.0.1", "-U", "postgres",
		"-d", "ticker_restore",
		"/tmp/ticker-recovery.dump",
	)

	psql("ticker_restore", "SELECT timescaledb_post_restore()")

	restoreConfig := store.Pool.Config()
	restoreConfig.ConnConfig.Database = "ticker_restore"

	restorePool, err := pgxpool.NewWithConfig(ctx, restoreConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer restorePool.Close()

	restored := &postgres.Store{
		Pool:  restorePool,
		Group: store.Group,
	}

	if err := restored.CheckSchema(ctx); err != nil {
		t.Fatal(err)
	}

	t.Logf("Database restore completed in %s", time.Since(restoreStarted))

	assertCount(t, restored, "processed_trades", 2)
	assertCount(t, restored, "input_partitions WHERE next_offset=2", 1)
	assertCount(t, restored, "live_pending", 6)
	assertCount(t, restored, "candle_outbox", 6)

	// Kafka is ahead of the restored database. Startup must fail closed.
	if err := progress.Initialize(ctx, restored); !errors.Is(err, postgres.ErrUnsafeOffset) {
		t.Fatalf("unsafe startup was not rejected: %v", err)
	}

	if committed() != 4 {
		t.Fatal("startup changed the Kafka consumer offset")
	}

	t.Log("Unsafe startup correctly rejected")

	// Both consumers are stopped. Rewind only the isolated test group.
	recoveryStarted := time.Now()

	offsets := kadm.Offsets{
		cfg.TradeExecutedTopic: {
			0: {
				Topic:       cfg.TradeExecutedTopic,
				Partition:   0,
				At:          checkpoint - 1,
				LeaderEpoch: -1,
			},
		},
	}

	result, err := admin.CommitOffsets(ctx, store.Group, offsets)
	if err != nil {
		t.Fatal(err)
	}
	if err := result.Error(); err != nil {
		t.Fatal(err)
	}

	if committed() != 1 {
		t.Fatal("controlled rewind failed")
	}

	consumeUntil(restored, 4)

	verifyFinal(restored)

	if actual := outbox(restored); actual != expectedOutbox {
		t.Fatal("replayed immutable outbox revisions differ")
	}

	t.Logf("Controlled rewind and replay completed in %s", time.Since(recoveryStarted))
	t.Logf("Total restore and recovery duration: %s", time.Since(restoreStarted))
	t.Log("All six candle intervals and 18 outbox revisions verified")
	t.Log("Recovery result: zero lost trades, zero double-counted trades")
}
