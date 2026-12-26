//go:build integration

package integration_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	kafkacontainer "github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"market-ticker-service/internal/config"
	"market-ticker-service/internal/messaging/kafka"
	"market-ticker-service/internal/observability"
	"market-ticker-service/internal/worker"
)

func TestArchiveBacklogAgeKafka(t *testing.T) {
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

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	brokers, err := cluster.Brokers(ctx)
	if err != nil {
		t.Fatal(err)
	}

	cfg := config.KafkaConfig{
		Brokers:     brokers,
		ClientID:    "archive-age-test",
		CandleTopic: "archive-age-test",
	}

	const group = "archive-age-consumer-test"

	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)

	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	admin := kadm.NewClient(client)

	if _, err := admin.CreateTopic(
		ctx, 2, 1, nil, cfg.CandleTopic,
	); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC().Truncate(time.Millisecond)

	records := []*kgo.Record{
		{
			Topic:     cfg.CandleTopic,
			Partition: 0,
			Timestamp: now.Add(-5 * time.Minute),
			Value:     []byte("previously-archived"),
		},
		{
			Topic:     cfg.CandleTopic,
			Partition: 0,
			Timestamp: now.Add(-2 * time.Minute),
			Value:     []byte("pending-oldest"),
		},
		{
			Topic:     cfg.CandleTopic,
			Partition: 1,
			Timestamp: now.Add(-30 * time.Second),
			Value:     []byte("pending-newer"),
		},
	}

	if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}

	setOffsets := func(first, second int64) {
		t.Helper()

		offsets := kadm.Offsets{
			cfg.CandleTopic: {
				0: {
					Topic:       cfg.CandleTopic,
					Partition:   0,
					At:          first,
					LeaderEpoch: -1,
				},
				1: {
					Topic:       cfg.CandleTopic,
					Partition:   1,
					At:          second,
					LeaderEpoch: -1,
				},
			},
		}

		committed, err := admin.CommitOffsets(ctx, group, offsets)
		if err != nil {
			t.Fatal(err)
		}

		if err := committed.Error(); err != nil {
			t.Fatal(err)
		}
	}

	// Establish isolated test-group offsets.
	setOffsets(1, 0)

	heads, err := kafka.ReadArchiveHeads(
		ctx,
		cfg,
		map[int32]int64{0: 1, 1: 0},
	)

	if err != nil {
		t.Fatal(err)
	}

	if len(heads) != 2 ||
		!heads[0].Equal(records[1].Timestamp) ||
		!heads[1].Equal(records[2].Timestamp) {
		t.Fatalf("incorrect partition timestamps: %v", heads)
	}

	metrics := observability.NewArchiveMetrics()

	progress := worker.ArchiveProgress{
		Progress: worker.Progress{
			Admin: admin,
			Topic: cfg.CandleTopic,
			Group: group,
		},
	}

	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})

	go func() {
		defer close(done)

		worker.RunArchiveLagMonitor(
			runCtx,
			progress,
			func(
				ctx context.Context,
				offsets map[int32]int64,
			) (map[int32]time.Time, error) {
				return kafka.ReadArchiveHeads(ctx, cfg, offsets)
			},
			metrics,
		)
	}()

	defer func() {
		stop()
		<-done
	}()

	scrape := func() string {
		response := httptest.NewRecorder()

		metrics.Handler().ServeHTTP(
			response,
			httptest.NewRequest(http.MethodGet, "/metrics", nil),
		)

		return response.Body.String()
	}

	waitFor := func(condition func(string) bool) {
		t.Helper()

		for {
			if condition(scrape()) {
				return
			}

			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err(), scrape())
			case <-time.After(100 * time.Millisecond):
			}
		}
	}

	waitFor(func(body string) bool {
		if !strings.Contains(body, "archive_backlog_age_available 1\n") {
			return false
		}

		for _, line := range strings.Split(body, "\n") {
			raw, ok := strings.CutPrefix(
				line, "archive_backlog_oldest_seconds ",
			)

			if ok {
				age, err := strconv.ParseFloat(raw, 64)
				return err == nil && age >= 120 && age < 210
			}
		}

		return false
	})

	// Monitoring must not change the real test consumer group's offsets.
	offsets, err := admin.FetchOffsetsForTopics(
		ctx, group, cfg.CandleTopic,
	)

	if err != nil || offsets.Error() != nil ||
		offsets[cfg.CandleTopic][0].At != 1 ||
		offsets[cfg.CandleTopic][1].At != 0 {
		t.Fatalf("monitor changed consumer offsets: %v %v", offsets, err)
	}

	// Simulate the archive consumer catching up.
	setOffsets(2, 1)

	waitFor(func(body string) bool {
		return strings.Contains(
			body, "archive_backlog_age_available 1\n",
		) && strings.Contains(
			body, "archive_backlog_oldest_seconds 0\n",
		)
	})

	t.Log("Archive age measured across two partitions without offset changes")
}
