//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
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
	"market-ticker-service/internal/worker"
)

type countedRecoveryConsumer struct {
	*kgo.Client
	commits atomic.Int64
}

func (c *countedRecoveryConsumer) CommitRecords(
	ctx context.Context,
	records ...*kgo.Record,
) error {
	err := c.Client.CommitRecords(ctx, records...)
	if err == nil {
		c.commits.Add(int64(len(records)))
	}
	return err
}

func TestConsumerRebalanceAndShutdown(t *testing.T) {
	store := newStore(t, false)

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

	const partitions = 4

	cfg := config.KafkaConfig{
		Brokers:            brokers,
		ClientID:           "ticker-rebalance",
		TradeExecutedTopic: "trade.executed.rebalance",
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
		ctx, partitions, 1, nil, cfg.TradeExecutedTopic,
	); err != nil {
		t.Fatal(err)
	}

	at := time.Date(2026, 12, 20, 10, 15, 0, 0, time.UTC)

	produce := func(perPartition int) {
		t.Helper()

		var records []*kgo.Record

		for partition := range int32(partitions) {
			for i := range perPartition {
				value, err := proto.Marshal(&tradev1.TradeExecuted{
					EventId:        uuid.NewString(),
					TradeId:        uuid.NewString(),
					BuyOrderId:     uuid.NewString(),
					SellOrderId:    uuid.NewString(),
					BuyerUserId:    uuid.NewString(),
					SellerUserId:   uuid.NewString(),
					ExecutionPrice: 4600,
					Quantity:       100,
					ExecutedAt:     timestamppb.New(at.Add(time.Duration(i%60) * time.Second)),
				})

				if err != nil {
					t.Fatal(err)
				}

				records = append(records, &kgo.Record{
					Topic:     cfg.TradeExecutedTopic,
					Partition: partition,
					Value:     value,
				})
			}
		}

		if err := producer.ProduceSync(ctx, records...).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}

	waitFor := func(label string, condition func() bool) {
		t.Helper()

		for {
			if condition() {
				return
			}

			select {
			case <-ctx.Done():
				t.Fatalf("timeout waiting for %s: %v", label, ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
		}
	}

	groupStable := func(want int) bool {
		groups, err := admin.DescribeGroups(ctx, store.Group)
		if err != nil {
			return false
		}

		group, ok := groups[store.Group]

		return ok && group.Err == nil &&
			group.State == "Stable" &&
			len(group.Members) == want
	}

	caughtUp := func(want int64) bool {
		offsets, err := admin.FetchOffsetsForTopics(
			ctx, store.Group, cfg.TradeExecutedTopic,
		)
		if err != nil || offsets.Error() != nil {
			return false
		}

		for p := range int32(partitions) {
			row, ok := offsets[cfg.TradeExecutedTopic][p]
			if !ok || row.At != want {
				return false
			}
		}

		return true
	}

	startConsumer := func(name string) (*countedRecoveryConsumer, func()) {
		t.Helper()

		progress := worker.Progress{
			Admin: admin,
			Topic: cfg.TradeExecutedTopic,
			Group: store.Group,
		}

		if err := progress.Initialize(ctx, store); err != nil {
			t.Fatal(err)
		}

		settings := cfg
		settings.ClientID = name

		client, err := kafka.NewConsumer(settings)
		if err != nil {
			t.Fatal(err)
		}

		consumer := &countedRecoveryConsumer{Client: client}

		work, stop := context.WithCancel(ctx)
		done := make(chan struct{})

		go func() {
			defer close(done)
			worker.Consume(work, consumer, store, nil)
		}()

		var once sync.Once

		shutdown := func() {
			once.Do(func() {
				stop()
				<-done
				client.CloseAllowingRebalance()
			})
		}

		return consumer, shutdown
	}

	// Process the first batch with a single consumer.
	produce(5)

	first, stopFirst := startConsumer("ticker-rebalance-first")
	defer stopFirst()

	waitFor("first consumer catch-up", func() bool {
		return groupStable(1) && caughtUp(5)
	})

	assertCount(t, store, "processed_trades", 20)

	firstBefore := first.commits.Load()

	// Joining a second consumer must cause a real group rebalance.
	joined := time.Now()

	second, stopSecond := startConsumer("ticker-rebalance-second")
	defer stopSecond()

	waitFor("two stable consumer members", func() bool {
		return groupStable(2)
	})

	t.Logf("Second consumer joined in %s", time.Since(joined))

	produce(10)

	waitFor("both consumers processing", func() bool {
		return caughtUp(15) &&
			first.commits.Load() > firstBefore &&
			second.commits.Load() > 0
	})

	assertCount(t, store, "processed_trades", 60)

	t.Log("Both consumers processed trades after rebalance")

	// Introduce a backlog, then gracefully stop the first consumer.
	produce(100)

	recoveryStarted := time.Now()

	stopFirst()

	t.Logf("First consumer shutdown took %s", time.Since(recoveryStarted))

	waitFor("remaining consumer to catch up", func() bool {
		return groupStable(1) && caughtUp(115)
	})

	t.Logf("Shutdown and backlog recovery took %s", time.Since(recoveryStarted))

	stopSecond()

	const total = partitions * 115

	assertCount(t, store, "processed_trades", total)
	assertCount(t, store, "processed_events", total)
	assertCount(t, store, "trade_quarantine", 0)
	assertCount(t, store, "input_partitions WHERE next_offset=115", partitions)

	// Every trade belongs to the same window in all six intervals.
	assertCount(t, store, fmt.Sprintf(`
		candles WHERE
		open_price=4600 AND high_price=4600
		AND low_price=4600 AND close_price=4600
		AND volume_wh=%d AND trade_count=%d
		AND revision=%d AND NOT is_closed`,
		total*100, total, total,
	), 6)

	if err := store.CloseDue(ctx, at.Add(24*time.Hour)); err != nil {
		t.Fatal(err)
	}

	assertCount(t, store, fmt.Sprintf(
		"candles WHERE is_closed AND revision=%d", total+1,
	), 6)

	assertCount(t, store, "live_pending", 6)
	assertCount(t, store, "candle_outbox", 6)

	t.Logf("Verified %d trades across four Kafka partitions", total)
	t.Log("All six candle intervals correct")
	t.Log("Zero lost or double-counted trades")
}
