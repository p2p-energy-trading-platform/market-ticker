package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type ArchiveSink interface {
	StoreRecord(context.Context, []byte, []byte) error
}

func ConsumeArchive(ctx context.Context, client consumer, sink ArchiveSink) {
	for ctx.Err() == nil {
		if err := pollArchive(ctx, client, sink); err != nil && ctx.Err() == nil {
			slog.Warn("archive consumption interrupted", "error", err)

			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}
}

func pollArchive(ctx context.Context, client consumer, sink ArchiveSink) error {
	fetches := client.PollRecords(ctx, 1)
	defer client.AllowRebalance()

	for _, record := range fetches.Records() {
		err := archiveRecord(ctx, client, sink, record)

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
) error {
	if !record.Attrs.IsControl() {
		uploadCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		err := sink.StoreRecord(uploadCtx, record.Key, record.Value)
		cancel()

		if err != nil {
			return err
		}
	}

	commitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	return client.CommitRecords(commitCtx, record)
}
