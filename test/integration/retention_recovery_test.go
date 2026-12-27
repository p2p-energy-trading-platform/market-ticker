//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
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

func TestExhaustedRetentionRecovery(t *testing.T) {
	original := newStore(t, false)
	recovered := newStore(t, false)

	recovered.Group = "ticker-retention-recovered"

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
		ClientID:           "ticker-retention",
		TradeExecutedTopic: "trade.executed.retention",
		TradeConsumerGroup: original.Group,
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

	floor := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

	produce := func(at time.Time, price, quantity int64) {
		t.Helper()

		data, err := proto.Marshal(&tradev1.TradeExecuted{
			EventId:        uuid.NewString(),
			TradeId:        uuid.NewString(),
			BuyOrderId:     uuid.NewString(),
			SellOrderId:    uuid.NewString(),
			BuyerUserId:    uuid.NewString(),
			SellerUserId:   uuid.NewString(),
			ExecutionPrice: price,
			Quantity:       quantity,
			ExecutedAt:     timestamppb.New(at),
		})

		if err != nil {
			t.Fatal(err)
		}

		if err := producer.ProduceSync(ctx, &kgo.Record{
			Topic:     cfg.TradeExecutedTopic,
			Partition: 0,
			Value:     data,
		}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}

	progressFor := func(store *postgres.Store) worker.Progress {
		return worker.Progress{
			Admin: admin,
			Topic: cfg.TradeExecutedTopic,
			Group: store.Group,
		}
	}

	committed := func(group string) int64 {
		offsets, err := admin.FetchOffsetsForTopics(
			ctx, group, cfg.TradeExecutedTopic,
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

	consumeUntil := func(store *postgres.Store, want int64) {
		t.Helper()

		progress := progressFor(store)
		if err := progress.Initialize(ctx, store); err != nil {
			t.Fatal(err)
		}

		settings := cfg
		settings.TradeConsumerGroup = store.Group

		consumer, err := kafka.NewConsumer(settings)
		if err != nil {
			t.Fatal(err)
		}

		work, stop := context.WithCancel(ctx)
		done := make(chan struct{})

		go func() {
			defer close(done)
			worker.Consume(work, consumer, store, nil)
		}()

		defer func() {
			stop()
			<-done
			consumer.CloseAllowingRebalance()
		}()

		for {
			if committed(store.Group) == want {
				return
			}

			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
		}
	}

	// Offset 0: processed before the outage.
	produce(floor.Add(-40*time.Minute), 4600, 100)

	consumeUntil(original, 1)

	assertCount(t, original, "processed_trades", 1)
	assertCount(t, original, "input_partitions WHERE next_offset=1", 1)

	// Offset 1: never processed and subsequently lost to retention.
	produce(floor.Add(-30*time.Minute), 4700, 100)

	// Offsets 2 and 3: retained, but before a verified complete boundary.
	produce(floor.Add(-20*time.Minute), 4800, 100)
	produce(floor.Add(-10*time.Minute), 4900, 100)

	// Offsets 4 and 5: complete history after the new boundary.
	produce(floor.Add(time.Second), 5100, 200)
	produce(floor.Add(2*time.Second), 5200, 300)

	// Simulate retention removing offsets 0 and 1.
	result, err := admin.DeleteRecords(ctx, kadm.Offsets{
		cfg.TradeExecutedTopic: {
			0: {
				Topic:     cfg.TradeExecutedTopic,
				Partition: 0,
				At:        2,
			},
		},
	})

	if err != nil {
		t.Fatal(err)
	}

	if err := result.Error(); err != nil {
		t.Fatal(err)
	}

	starts, err := admin.ListStartOffsets(ctx, cfg.TradeExecutedTopic)
	if err != nil {
		t.Fatal(err)
	}

	if err := starts.Error(); err != nil {
		t.Fatal(err)
	}

	start, ok := starts.Lookup(cfg.TradeExecutedTopic, 0)

	if !ok || start.Offset != 2 {
		t.Fatalf("unexpected retained start: %+v", start)
	}

	recoveryStarted := time.Now()

	// The original consumer group cannot safely resume.
	oldProgress := progressFor(original)

	if err := oldProgress.Initialize(ctx, original); !errors.Is(err, postgres.ErrUnsafeOffset) {
		t.Fatalf("retention gap was not rejected: %v", err)
	}

	if committed(original.Group) != 1 {
		t.Fatal("original consumer offset changed")
	}

	t.Log("Existing consumer rejected the exhausted retained range")

	// A fresh group alone is not enough to certify incomplete history.
	newProgress := progressFor(recovered)

	if err := newProgress.Initialize(ctx, recovered); !errors.Is(err, postgres.ErrUnsafeOffset) {
		t.Fatalf("unverified fresh history was accepted: %v", err)
	}

	assertCount(t, recovered, "input_partitions", 0)
	assertCount(t, recovered, "candles", 0)

	t.Log("Fresh group without verified history boundary rejected")

	// Select a new verified UTC midnight boundary.
	recovered.VerifiedFrom = &floor

	consumeUntil(recovered, 6)

	if err := recovered.CloseDue(ctx, floor.Add(24*time.Hour)); err != nil {
		t.Fatal(err)
	}

	assertCount(t, recovered, "processed_trades", 2)
	assertCount(t, recovered, "processed_events", 2)

	assertCount(t, recovered,
		"trade_quarantine WHERE stage='reconciliation'", 2)

	assertCount(t, recovered, "candles", 6)

	assertCount(t, recovered, `
		candles WHERE open_time < '2026-12-21 00:00:00+00'
	`, 0)

	assertCount(t, recovered, `
		candles WHERE is_closed
		AND open_price=5100
		AND high_price=5200
		AND low_price=5100
		AND close_price=5200
		AND volume_wh=500
		AND trade_count=2
		AND revision=3
	`, 6)

	assertCount(t, recovered, `
		input_partitions WHERE start_offset=2 AND next_offset=6
	`, 1)

	assertCount(t, recovered, "live_pending", 6)
	assertCount(t, recovered, "candle_outbox", 6)

	// Preserve the original database and consumer checkpoint.
	assertCount(t, original, "processed_trades", 1)
	assertCount(t, original, "input_partitions WHERE next_offset=1", 1)

	if committed(original.Group) != 1 {
		t.Fatal("recovery changed the original group checkpoint")
	}

	t.Logf("Retention recovery completed in %s", time.Since(recoveryStarted))
	t.Log("One unprocessed trade deliberately made unrecoverable")
	t.Log("Two retained pre-boundary trades quarantined")
	t.Log("Zero incomplete candles exposed")
	t.Log("Zero lost or duplicate trades after the verified boundary")
	t.Log("Original database and consumer group preserved")
}
