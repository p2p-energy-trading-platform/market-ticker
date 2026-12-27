//go:build integration && performance

package integration_test

import (
	"context"
	"encoding/json"
	"strconv"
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
	"market-ticker-service/internal/domain"
	"market-ticker-service/internal/messaging/kafka"
	"market-ticker-service/internal/observability"
	"market-ticker-service/internal/store/postgres"
	"market-ticker-service/internal/store/redis"
	"market-ticker-service/internal/worker"
)

func TestMarketTickerKafkaRedisLoad(t *testing.T) {
	const burst = 1000
	const probes = 100

	store := newStore(t, false)
	cache := startRedis(t)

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

	ctx, cancel := context.WithTimeout(
		t.Context(), 3*time.Minute,
	)
	defer cancel()

	brokers, err := cluster.Brokers(ctx)
	if err != nil {
		t.Fatal(err)
	}

	cfg := config.KafkaConfig{
		Brokers:            brokers,
		ClientID:           "ticker-performance",
		TradeExecutedTopic: "trade.executed",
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

	at := time.Date(2026, 12, 20, 10, 15, 0, 0, time.UTC)

	record := func(index int) *kgo.Record {
		id := uuid.NewString()

		data, err := proto.Marshal(&tradev1.TradeExecuted{
			TradeId:        id,
			EventId:        uuid.NewString(),
			BuyOrderId:     uuid.NewString(),
			SellOrderId:    uuid.NewString(),
			BuyerUserId:    uuid.NewString(),
			SellerUserId:   uuid.NewString(),
			ExecutionPrice: 4600,
			Quantity:       100,
			ExecutedAt: timestamppb.New(
				at.Add(time.Duration(index) * time.Millisecond),
			),
		})

		if err != nil {
			t.Fatal(err)
		}

		return &kgo.Record{
			Topic:     cfg.TradeExecutedTopic,
			Partition: 0,
			Key:       []byte(id),
			Value:     data,
		}
	}

	records := make([]*kgo.Record, burst)

	for i := range records {
		records[i] = record(i)
	}

	if err := producer.ProduceSync(
		ctx, records...,
	).FirstErr(); err != nil {
		t.Fatal(err)
	}

	metrics := observability.NewMetrics()
	store.Metrics = metrics

	live := worker.LivePublisher{
		Store:   postgres.NewLiveStore(store.Pool),
		Cache:   redis.NewCandleCache(cache, 72),
		Depth:   72,
		Metrics: &metrics.Live,
	}

	work, stop := context.WithCancel(ctx)
	liveDone := make(chan struct{})

	go func() {
		defer close(liveDone)
		live.Run(work)
	}()

	defer func() {
		stop()
		<-liveDone
	}()

	waitFor := func(condition func() bool) {
		t.Helper()

		for {
			if condition() {
				return
			}

			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(25 * time.Millisecond):
			}
		}
	}

	waitFor(metrics.Live.Healthy.Load)

	consumer, err := kafka.NewConsumer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.CloseAllowingRebalance()

	progress := worker.Progress{
		Admin: admin,
		Topic: cfg.TradeExecutedTopic,
		Group: cfg.TradeConsumerGroup,
	}

	if err := progress.Initialize(ctx, store); err != nil {
		t.Fatal(err)
	}

	consumerDone := make(chan struct{})
	started := time.Now()

	go func() {
		defer close(consumerDone)
		worker.Consume(work, consumer, store, metrics)
	}()

	defer func() {
		stop()
		<-consumerDone
	}()

	waitCommitted := func(revision int) {
		waitFor(func() bool {
			offsets, err := admin.FetchOffsetsForTopics(
				ctx,
				cfg.TradeConsumerGroup,
				cfg.TradeExecutedTopic,
			)

			return err == nil &&
				offsets.Error() == nil &&
				offsets[cfg.TradeExecutedTopic][0].At == int64(revision)
		})
	}

	type snapshot struct {
		Interval   domain.Interval `json:"interval"`
		OpenTime   time.Time       `json:"openTime"`
		Revision   int64           `json:"revision"`
		TradeCount int64           `json:"tradeCount"`
		VolumeWh   int64           `json:"volumeWh"`
	}

	waitCache := func(revision int) {
		waitFor(func() bool {
			for _, interval := range domain.Intervals() {
				raw, err := cache.HGet(
					ctx,
					redis.CandlesKey(interval),
					strconv.FormatInt(interval.Start(at).Unix(), 10),
				).Result()

				var candle snapshot

				if err != nil ||
					json.Unmarshal([]byte(raw), &candle) != nil ||
					candle.Revision != int64(revision) ||
					candle.TradeCount != int64(revision) ||
					candle.VolumeWh != int64(revision)*100 {
					return false
				}
			}

			var pending int64

			err := store.Pool.QueryRow(
				ctx,
				"SELECT count(*) FROM market_data.live_pending",
			).Scan(&pending)

			return err == nil && pending == 0
		})
	}

	waitCommitted(burst)

	drain := time.Since(started)

	waitCache(burst)

	t.Logf(
		"Kafka backlog: records=%d drain=%s throughput=%.2f trades/s",
		burst, drain, float64(burst)/drain.Seconds(),
	)

	t.Logf("All six Redis snapshots consistent after %s", time.Since(started))

	// Measure individual producer-to-Redis deliveries after catch-up.
	channels := make([]string, 0, 6)

	for _, interval := range domain.Intervals() {
		channels = append(
			channels, redis.CandleUpdatesChannel(interval),
		)
	}

	sub := cache.Subscribe(ctx, channels...)
	defer func() { _ = sub.Close() }()

	for range channels {
		if _, err := sub.ReceiveTimeout(
			ctx, 3*time.Second,
		); err != nil {
			t.Fatal(err)
		}
	}

	messages := sub.Channel()
	samples := make(map[domain.Interval][]time.Duration)

	for i := range probes {
		next := burst + i + 1
		rec := record(next - 1)

		begin := time.Now()

		if err := producer.ProduceSync(
			ctx, rec,
		).FirstErr(); err != nil {
			t.Fatal(err)
		}

		seen := make(map[domain.Interval]bool)

		for len(seen) < len(channels) {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())

			case msg := <-messages:
				if msg == nil {
					t.Fatal("Redis subscription closed")
				}

				var candle snapshot

				if err := json.Unmarshal(
					[]byte(msg.Payload), &candle,
				); err != nil {
					t.Fatal(err)
				}

				if candle.Revision == int64(next) &&
					!seen[candle.Interval] {

					if candle.TradeCount != int64(next) ||
						candle.VolumeWh != int64(next)*100 {
						t.Fatal("inconsistent live candle")
					}

					seen[candle.Interval] = true

					samples[candle.Interval] = append(
						samples[candle.Interval],
						time.Since(begin),
					)
				}
			}
		}
	}

	waitCommitted(burst + probes)
	waitCache(burst + probes)

	for _, interval := range domain.Intervals() {
		reportLatency(
			t, "producer-to-Redis "+string(interval),
			samples[interval],
		)
	}

	assertCount(t, store, "processed_trades", burst+probes)
	assertCount(t, store, "trade_quarantine", 0)
	assertCount(t, store, "live_pending", 0)

	t.Log("Kafka and Redis performance verification passed.")
}
