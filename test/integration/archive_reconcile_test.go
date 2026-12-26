//go:build integration

package integration_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"market-ticker-service/internal/archive"
	"market-ticker-service/internal/config"
	"market-ticker-service/internal/messaging/kafka"
	"market-ticker-service/internal/store/postgres"
	"market-ticker-service/internal/worker"
)

func verifyArchiveOutageRecovery(
	t *testing.T,
	ctx context.Context,
	database *postgres.Store,
	cfg config.KafkaConfig,
	admin *kadm.Client,
) {
	t.Helper()

	objects, container := newArchiveStore(t)

	const group = "archive-outage-test"

	// Stop only the disposable MinIO test container.
	timeout := 3 * time.Second

	if err := container.Stop(ctx, &timeout); err != nil {
		t.Fatal(err)
	}

	consumer, err := kafka.NewArchiveConsumer(cfg, group)
	if err != nil {
		t.Fatal(err)
	}

	attempt, stop := context.WithCancel(ctx)

	worker.ConsumeArchive(attempt, consumer, stopOnArchiveError{
		ArchiveSink: archive.NewArchive(objects),
		cancel:      stop,
	})

	stop()
	consumer.CloseAllowingRebalance()

	if ctx.Err() != nil {
		t.Fatal(ctx.Err())
	}

	// Source revisions remain available throughout the outage.
	assertCount(t, database, "candle_outbox", 4)

	if err := container.Start(ctx); err != nil {
		t.Fatal(err)
	}

	host, err := container.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}

	port, err := container.MappedPort(ctx, "9000/tcp")
	if err != nil {
		t.Fatal(err)
	}

	objects, err = archive.NewMinIOStore(
		net.JoinHostPort(host, port.Port()),
		"testadmin",
		"testpassword",
		"gridx-market-candles-test",
		false,
	)

	if err != nil {
		t.Fatal(err)
	}

	sink := archive.NewArchive(objects)
	source := postgres.NewOutboxStore(database.Pool)

	report, err := sink.Reconcile(ctx, source)

	if err == nil || report.Failed == 0 {
		t.Fatalf("expected missing archive coverage: %+v", report)
	}

	// Restart consumption using the same group.
	recovered, err := kafka.NewArchiveConsumer(cfg, group)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.CloseAllowingRebalance()

	work, stop := context.WithCancel(ctx)
	done := make(chan struct{})

	go func() {
		defer close(done)
		worker.ConsumeArchive(work, recovered, sink)
	}()

	defer func() {
		stop()
		<-done
	}()

	for {
		offsets, err := admin.FetchOffsetsForTopics(
			ctx, group, cfg.CandleTopic,
		)

		if err == nil && offsets.Error() == nil &&
			offsets[cfg.CandleTopic][0].At == 5 {
			break
		}

		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}

	report, err = sink.Reconcile(ctx, source)

	if err != nil || report.Checked != 6 ||
		report.Verified != 6 || report.Failed != 0 {
		t.Fatalf("archive recovery verification failed: %+v %v", report, err)
	}

	names, err := objects.List(ctx, "candles/v1/")

	if err != nil || len(names) != 8 {
		t.Fatalf("expected four verified revisions: %v %v", names, err)
	}

	assertCount(t, database, "candle_outbox WHERE published_at IS NOT NULL", 4)

	t.Logf("Archive coverage successfully reconciled: %+v", report)
}
