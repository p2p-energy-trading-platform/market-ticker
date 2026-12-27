//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"

	kafkacontainer "github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"market-ticker-service/internal/archive"
	"market-ticker-service/internal/config"
	"market-ticker-service/internal/domain"
	"market-ticker-service/internal/messaging/kafka"
	"market-ticker-service/internal/worker"
)

type stopOnArchiveError struct {
	worker.ArchiveSink
	cancel context.CancelFunc
}

func (s stopOnArchiveError) StoreRecord(ctx context.Context, key, payload []byte) error {
	err := s.ArchiveSink.StoreRecord(ctx, key, payload)

	if err != nil {
		s.cancel()
	}

	return err
}

func TestArchiveConsumerRecovery(t *testing.T) {
	store, _ := newArchiveStore(t)
	sink := archive.NewArchive(store)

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

	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	brokers, err := cluster.Brokers(ctx)
	if err != nil {
		t.Fatal(err)
	}

	cfg := config.KafkaConfig{
		Brokers:            brokers,
		ClientID:           "archive-test",
		CandleTopic:        "market-candles",
		TradeConsumerGroup: "ticker-test",
	}

	const group = "market-archive-test"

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

	start := time.Date(2026, 12, 20, 10, 15, 0, 0, time.UTC)

	original := domain.Snapshot{
		Interval:   "5m",
		OpenTime:   start,
		CloseTime:  start.Add(5 * time.Minute),
		Open:       4600,
		High:       4800,
		Low:        4500,
		Close:      4500,
		VolumeWh:   3700,
		TradeCount: 3,
		IsClosed:   true,
		Revision:   4,
	}

	correction := original
	correction.Revision = 5
	correction.High = 4900
	correction.VolumeWh = 4000
	correction.TradeCount = 4

	for _, candle := range []domain.Snapshot{correction, original, correction} {
		if err := producer.Publish(ctx, candle); err != nil {
			t.Fatal(err)
		}
	}

	// First attempt: interrupt between protobuf and manifest uploads.
	first, err := kafka.NewArchiveConsumer(cfg, group)
	if err != nil {
		t.Fatal(err)
	}

	attempt, stop := context.WithCancel(ctx)

	worker.ConsumeArchive(attempt, first, stopOnArchiveError{
		ArchiveSink: archive.NewArchive(interruptedUpload{store}),
		cancel:      stop,
	})

	stop()
	first.CloseAllowingRebalance()

	if _, err := sink.Latest(ctx, "5m", start); !errors.Is(err, archive.ErrNotFound) {
		t.Fatalf("incomplete archive was accepted: %v", err)
	}

	// Second attempt: complete storage but interrupt before committing Kafka.
	second, err := kafka.NewArchiveConsumer(cfg, group)
	if err != nil {
		t.Fatal(err)
	}

	attempt, stop = context.WithCancel(ctx)

	worker.ConsumeArchive(attempt, interruptedConsumer{
		Client: second,
		cancel: stop,
	}, sink)

	stop()
	second.CloseAllowingRebalance()

	if err := sink.Verify(ctx, correction); err != nil {
		t.Fatal(err)
	}

	// Third attempt: replay and commit all three records.
	third, err := kafka.NewArchiveConsumer(cfg, group)
	if err != nil {
		t.Fatal(err)
	}
	defer third.CloseAllowingRebalance()

	work, stop := context.WithCancel(ctx)
	done := make(chan struct{})

	go func() {
		defer close(done)
		worker.ConsumeArchive(work, third, sink)
	}()

	defer func() {
		stop()
		<-done
	}()

	for {
		offsets, err := kadm.NewClient(admin).FetchOffsetsForTopics(
			ctx, group, cfg.CandleTopic,
		)

		if err == nil && offsets.Error() == nil &&
			offsets[cfg.CandleTopic][0].At == 3 {
			break
		}

		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}

	latest, err := sink.Latest(ctx, "5m", start)

	if err != nil || latest != correction {
		t.Fatalf("incorrect latest revision: %+v %v", latest, err)
	}

	names, err := store.List(ctx, "candles/v1/")

	if err != nil || len(names) != 4 {
		t.Fatalf("duplicate archive objects: %v %v", names, err)
	}
}
