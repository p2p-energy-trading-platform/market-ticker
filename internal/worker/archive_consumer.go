package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"market-ticker-service/internal/observability"
)

type ArchiveSink interface {
	StoreRecord(context.Context, []byte, []byte) error
}

func ConsumeArchive(ctx context.Context, client consumer, sink ArchiveSink) {
	ConsumeArchiveWithMetrics(ctx, client, sink, nil)
}

func ConsumeArchiveWithMetrics(
	ctx context.Context,
	client consumer,
	sink ArchiveSink,
	metrics *observability.ArchiveMetrics,
) {
	for ctx.Err() == nil {
		if err := pollArchive(ctx, client, sink, metrics); err != nil && ctx.Err() == nil {
			slog.Warn("archive consumption interrupted", "error", err)

			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}
}

func pollArchive(
	ctx context.Context,
	client consumer,
	sink ArchiveSink,
	metrics *observability.ArchiveMetrics,
) error {
	started := time.Now()
	fetches := client.PollRecords(ctx, 1)

	if ctx.Err() == nil {
		metrics.Observe("fetch", fetches.Err(), time.Since(started))
	}
	defer client.AllowRebalance()

	for _, record := range fetches.Records() {
		err := archiveRecord(ctx, client, sink, record, metrics)

		if err != nil {
			// Retry the same record rather than advancing to the next one.
			client.SetOffsets(map[string]map[int32]kgo.EpochOffset{
				record.Topic: {
					record.Partition: {
						Epoch:  record.LeaderEpoch,
						Offset: record.Offset,
					},
				},
			})

			return fmt.Errorf(
				"archive %s partition %d offset %d: %w",
				record.Topic,
				record.Partition,
				record.Offset,
				err,
			)
		}
	}

	return fetches.Err()
}

func archiveRecord(
	ctx context.Context,
	client consumer,
	sink ArchiveSink,
	record *kgo.Record,
	metrics *observability.ArchiveMetrics,
) error {
	if !record.Attrs.IsControl() {
		uploadCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		started := time.Now()
		err := sink.StoreRecord(uploadCtx, record.Key, record.Value)
		cancel()

		if ctx.Err() == nil || err == nil {
			metrics.Observe("store", err, time.Since(started))
		}

		if err != nil {
			return err
		}
	}

	commitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	started := time.Now()
	err := client.CommitRecords(commitCtx, record)

	if ctx.Err() == nil || err == nil {
		metrics.Observe("commit", err, time.Since(started))
	}

	return err
}
