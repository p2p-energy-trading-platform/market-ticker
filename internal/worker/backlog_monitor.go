package worker

import (
	"context"
	"time"

	"market-ticker-service/internal/observability"
)

type BacklogSource interface {
	ReadBacklog(
		context.Context,
		time.Duration,
	) (observability.BacklogSnapshot, error)
}

func RunBacklogMonitor(
	ctx context.Context,
	store BacklogSource,
	grace time.Duration,
	metrics *observability.Metrics,
) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	defer metrics.SetBacklog(nil)

	for ctx.Err() == nil {
		check, cancel := context.WithTimeout(ctx, 4*time.Second)

		sample, err := store.ReadBacklog(check, grace)

		cancel()

		if err != nil {
			metrics.SetBacklog(nil)
		} else {
			metrics.SetBacklog(&sample)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
