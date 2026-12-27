package worker

import (
	"context"
	"errors"
	"time"
)

const lagSampleInterval = 5 * time.Second

func calculateConsumerLag(ends, current Offsets) (map[int32]int64, error) {
	if len(ends) == 0 || len(ends) != len(current) {
		return nil, errors.New("incomplete partition offsets")
	}

	lag := make(map[int32]int64, len(ends))

	for partition, end := range ends {
		offset, ok := current[partition]

		if !ok || partition < 0 || offset < 0 || end < offset {
			return nil, errors.New("invalid partition offset range")
		}

		lag[partition] = end - offset
	}

	return lag, nil
}

func RunLagMonitor(
	ctx context.Context,
	progress offsetSource,
	metrics interface{ SetConsumerLag(map[int32]int64) },
) {
	ticker := time.NewTicker(lagSampleInterval)
	defer ticker.Stop()
	defer metrics.SetConsumerLag(nil)

	for ctx.Err() == nil {
		sampleCtx, cancel := context.WithTimeout(ctx, 4*time.Second)

		current, err := progress.committed(sampleCtx)

		if err == nil {
			var ends Offsets
			ends, err = progress.stable(sampleCtx)

			if err == nil {
				var lag map[int32]int64
				lag, err = calculateConsumerLag(ends, current)

				if err == nil {
					metrics.SetConsumerLag(lag)
				}
			}
		}

		cancel()

		if err != nil {
			metrics.SetConsumerLag(nil)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
