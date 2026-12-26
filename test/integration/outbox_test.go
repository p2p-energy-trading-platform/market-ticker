//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	kafkacontainer "github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"market-ticker-service/internal/config"
	"market-ticker-service/internal/domain"
	"market-ticker-service/internal/messaging/kafka"
	"market-ticker-service/internal/store/postgres"
	"market-ticker-service/internal/worker"
)

type interruptedOutbox struct {
	*postgres.OutboxStore
	cancel context.CancelFunc
}

func (s interruptedOutbox) Acknowledge(context.Context, domain.Snapshot) error {
	s.cancel()
	return context.Canceled
}

func TestCandleOutboxToKafka(t *testing.T) {
	store := newStore(t, false)
	ctx := t.Context()
	at := time.Date(2026, 12, 20, 10, 15, 0, 0, time.UTC)

	if err := store.CheckPartition(ctx, "test", 0, 0, 10, -1); err != nil {
		t.Fatal(err)
	}

	trade := fill(at.Add(10*time.Second), 4600, 2000)
	src := domain.Source{Topic: "test"}

	if err := store.Process(ctx, src, &trade, "", ""); err != nil {
		t.Fatal(err)
	}

	assertCount(t, store, "candle_outbox", 0)

	if err := store.CloseDue(ctx, at.Add(5*time.Minute)); err != nil {
		t.Fatal(err)
	}

	correction := fill(at.Add(20*time.Second), 4800, 1000)
	src.Offset++

	if err := store.Process(ctx, src, &correction, "", ""); err != nil {
		t.Fatal(err)
	}

	assertCount(t, store, "candle_outbox", 4)

	outbox := postgres.NewOutboxStore(store.Pool)
	pending, err := outbox.Pending(ctx, 32)

	if err != nil || len(pending) != 4 {
		t.Fatalf("expected four snapshots: %v %v", pending, err)
	}

	expected := make(map[string]domain.Snapshot)

	for _, candle := range pending {
		id := fmt.Sprintf("%s/%d", kafka.CandleKey(candle), candle.Revision)
		expected[id] = candle
	}

	if err := outbox.Retry(ctx, pending[0]); err != nil {
		t.Fatal(err)
	}

	assertCount(t, store, "candle_outbox WHERE attempts=1 AND published_at IS NULL", 1)

	// Make the retry immediately eligible for this test.
	if _, err := store.Pool.Exec(ctx, `
		UPDATE market_data.candle_outbox SET next_attempt=now()
	`); err != nil {
		t.Fatal(err)
	}

	cluster, err := kafkacontainer.Run(
		ctx,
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

	brokers, err := cluster.Brokers(ctx)
	if err != nil {
		t.Fatal(err)
	}

	cfg := config.KafkaConfig{
		Brokers:     brokers,
		ClientID:    "archive-test",
		CandleTopic: "market-candles",
	}

	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()

	admin, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()

	if _, err := kadm.NewClient(admin).CreateTopic(
		ctx, 1, 1, nil, cfg.CandleTopic,
	); err != nil {
		t.Fatal(err)
	}

	producer, err := kafka.NewCandleProducer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	// Interrupt immediately after the Kafka broker acknowledges publication.
	attempt, interrupt := context.WithCancel(ctx)

	first := worker.OutboxPublisher{
		Store:    interruptedOutbox{outbox, interrupt},
		Producer: producer,
	}

	first.Run(attempt)
	interrupt()

	assertCount(t, store, "candle_outbox WHERE published_at IS NOT NULL", 0)

	// Restart the relay and publish every pending revision.
	restarted := worker.OutboxPublisher{
		Store:    outbox,
		Producer: producer,
	}

	work, stop := context.WithCancel(ctx)
	done := make(chan struct{})

	go func() {
		defer close(done)
		restarted.Run(work)
	}()

	defer func() {
		stop()
		<-done
	}()

	for {
		var count int

		if err := store.Pool.QueryRow(ctx, `
			SELECT count(*) FROM market_data.candle_outbox
			WHERE published_at IS NOT NULL
		`).Scan(&count); err != nil {
			t.Fatal(err)
		}

		if count == 4 {
			break
		}

		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}

	stop()
	<-done

	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			cfg.CandleTopic: {0: kgo.NewOffset().AtStart()},
		}),
	)

	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	seen := make(map[string]int)
	total := 0

	for total < 5 {
		fetches := consumer.PollRecords(ctx, 5-total)

		if err := fetches.Err(); err != nil {
			t.Fatal(err)
		}

		for _, record := range fetches.Records() {
			candle, err := kafka.DecodeClosedCandle(record.Key, record.Value)
			if err != nil {
				t.Fatal(err)
			}

			id := fmt.Sprintf("%s/%d", record.Key, candle.Revision)

			if want, ok := expected[id]; !ok || want != candle {
				t.Fatalf("unexpected archived snapshot: %+v", candle)
			}

			seen[id]++
			total++
		}
	}

	if len(seen) != 4 || total != 5 {
		t.Fatalf("expected four logical versions and one replay: %v", seen)
	}

	verifyArchiveOutageRecovery(
		t, ctx, store, cfg, kadm.NewClient(admin),
	)
}
