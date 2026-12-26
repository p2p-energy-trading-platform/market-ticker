package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"market-ticker-service/internal/config"
)

// ReadArchiveHeads reads pending records without committing offsets.
func ReadArchiveHeads(
	ctx context.Context,
	cfg config.KafkaConfig,
	offsets map[int32]int64,
) (map[int32]time.Time, error) {
	heads := make(map[int32]time.Time, len(offsets))

	if len(offsets) == 0 {
		return heads, nil
	}

	partitions := make(map[int32]kgo.Offset, len(offsets))

	for partition, offset := range offsets {
		if partition < 0 || offset < 0 {
			return nil, fmt.Errorf("invalid pending archive offset")
		}

		partitions[partition] = kgo.NewOffset().At(offset)
	}

	security, err := securityOptions(cfg)
	if err != nil {
		return nil, err
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.ClientID + "-archive-age"),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			cfg.CandleTopic: partitions,
		}),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.FetchMaxWait(500 * time.Millisecond),
		kgo.FetchMaxBytes(1024 * 1024),
		kgo.FetchMaxPartitionBytes(64 * 1024),
	}

	client, err := kgo.NewClient(append(opts, security...)...)
	if err != nil {
		return nil, err
	}
	defer client.Close()

	for len(heads) < len(offsets) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		fetches := client.PollRecords(ctx, len(offsets))

		if err := fetches.Err(); err != nil {
			return nil, err
		}

		for _, record := range fetches.Records() {
			expected, ok := offsets[record.Partition]

			if !ok || record.Topic != cfg.CandleTopic {
				return nil, fmt.Errorf("unexpected archive partition")
			}

			if _, exists := heads[record.Partition]; exists {
				continue
			}

			if record.Offset != expected ||
				record.Attrs.IsControl() ||
				record.Timestamp.IsZero() {
				return nil, fmt.Errorf(
					"cannot verify pending archive head: partition %d offset %d",
					record.Partition,
					expected,
				)
			}

			heads[record.Partition] = record.Timestamp

			client.PauseFetchPartitions(map[string][]int32{
				cfg.CandleTopic: {record.Partition},
			})
		}
	}

	return heads, nil
}
