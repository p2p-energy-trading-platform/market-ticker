package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"market-ticker-service/internal/config"
	"market-ticker-service/internal/messaging/kafka"
	"market-ticker-service/internal/observability"
	"market-ticker-service/internal/worker"
)

func runArchive(
	ctx context.Context,
	cfg *config.ArchiveConfig,
	client *kgo.Client,
	sink worker.ArchiveSink,
) error {
	metrics := observability.NewArchiveMetrics()

	listener, err := net.Listen("tcp", cfg.MetricsAddress)
	if err != nil {
		return err
	}

	server := &http.Server{
		Handler:           metrics.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	runCtx, stop := context.WithCancel(ctx)
	defer stop()

	progress := worker.ArchiveProgress{
		Progress: worker.Progress{
			Admin: kadm.NewClient(client),
			Topic: cfg.Kafka.CandleTopic,
			Group: cfg.ConsumerGroup,
		},
	}

	var workers sync.WaitGroup

	workers.Go(func() {
		worker.ConsumeArchiveWithMetrics(runCtx, client, sink, metrics)
	})

	workers.Go(func() {
		worker.RunArchiveLagMonitor(
			runCtx,
			progress,
			func(
				ctx context.Context,
				offsets map[int32]int64,
			) (map[int32]time.Time, error) {
				return kafka.ReadArchiveHeads(ctx, cfg.Kafka, offsets)
			},
			metrics,
		)
	})

	failures := make(chan error, 1)

	go func() {
		failures <- server.Serve(listener)
	}()

	slog.Info("archive metrics listening", "address", listener.Addr())

	select {
	case <-ctx.Done():
	case err = <-failures:
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
	}

	stop()

	shutdown, cancel := context.WithTimeout(
		context.Background(), 5*time.Second,
	)
	defer cancel()

	shutdownErr := server.Shutdown(shutdown)

	if shutdownErr != nil {
		shutdownErr = errors.Join(shutdownErr, server.Close())
	}

	workers.Wait()

	return errors.Join(err, shutdownErr)
}
