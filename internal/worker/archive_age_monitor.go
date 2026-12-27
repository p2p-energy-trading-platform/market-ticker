package worker

import (
	"context"
	"errors"
	"time"
)

type ArchiveHeadReader func(
	context.Context,
	map[int32]int64,
) (map[int32]time.Time, error)

type ArchiveLagMetrics interface {
	SetConsumerLag(map[int32]int64)
	SetBacklogAge(*time.Duration)
}

func archiveBacklogAge(
	pending map[int32]int64,
	heads map[int32]time.Time,
	now time.Time,
) (time.Duration, error) {
	if len(pending) != len(heads) {
		return 0, errors.New("incomplete archive backlog timestamps")
	}

	var oldest time.Duration

	for partition := range pending {
		head, ok := heads[partition]

		if !ok || head.IsZero() || head.After(now) {
			return 0, errors.New("invalid archive backlog timestamp")
		}

		oldest = max(oldest, now.Sub(head))
	}

	return oldest, nil
}

func sampleArchiveAge(
	ctx context.Context,
	current Offsets,
	lag map[int32]int64,
	read ArchiveHeadReader,
) (time.Duration, error) {
	pending := make(map[int32]int64)

	for partition, count := range lag {
		if count > 0 {
			pending[partition] = current[partition]
		}
	}

	if len(pending) == 0 {
		return 0, nil
	}

	heads, err := read(ctx, pending)
	if err != nil {
		return 0, err
	}

	return archiveBacklogAge(pending, heads, time.Now())
}

func RunArchiveLagMonitor(
	ctx context.Context,
	progress offsetSource,
	read ArchiveHeadReader,
	metrics ArchiveLagMetrics,
) {
	ticker := time.NewTicker(lagSampleInterval)
	defer ticker.Stop()
	defer metrics.SetConsumerLag(nil)
	defer metrics.SetBacklogAge(nil)

	for ctx.Err() == nil {
		sample, cancel := context.WithTimeout(ctx, 4*time.Second)

		current, err := progress.committed(sample)

		if err == nil {
			var ends Offsets
			ends, err = progress.stable(sample)

			if err == nil {
				var lag map[int32]int64
				lag, err = calculateConsumerLag(ends, current)

				if err == nil {
					metrics.SetConsumerLag(lag)

					age, ageErr := sampleArchiveAge(
						sample, current, lag, read,
					)

					if ageErr != nil {
						metrics.SetBacklogAge(nil)
					} else {
						metrics.SetBacklogAge(&age)
					}
				}
			}
		}

		cancel()

		if err != nil {
			metrics.SetConsumerLag(nil)
			metrics.SetBacklogAge(nil)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
