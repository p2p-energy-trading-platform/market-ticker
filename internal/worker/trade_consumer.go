package worker

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"market-ticker-service/internal/domain"
	"market-ticker-service/internal/observability"
	"market-ticker-service/internal/service"
)

type consumer interface {
	PollRecords(context.Context, int) kgo.Fetches
	AllowRebalance()
	SetOffsets(map[string]map[int32]kgo.EpochOffset)
	CommitRecords(context.Context, ...*kgo.Record) error
}

func Consume(ctx context.Context, client consumer, store service.TradeStore, metrics *observability.Metrics) {
	for ctx.Err() == nil {
		if err := poll(ctx, client, store, metrics); err != nil && ctx.Err() == nil {
			slog.Error("trade consumption failed, retrying", "error", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(500*time.Millisecond + rand.N(500*time.Millisecond)):
			}
		}
	}
}

func poll(ctx context.Context, client consumer, store service.TradeStore, metrics *observability.Metrics) error {
	fetches := client.PollRecords(ctx, 1)
	defer client.AllowRebalance()
	for _, rec := range fetches.Records() {
		if err := process(ctx, client, store, rec, metrics); err != nil {
			client.SetOffsets(map[string]map[int32]kgo.EpochOffset{
				rec.Topic: {rec.Partition: {Epoch: rec.LeaderEpoch, Offset: rec.Offset}},
			})
			return err
		}
	}
	return fetches.Err()
}

func process(ctx context.Context, client consumer, store service.TradeStore, rec *kgo.Record, metrics *observability.Metrics) error {
	src := domain.Source{Topic: rec.Topic, Partition: rec.Partition, Offset: rec.Offset, Value: rec.Value}
	writeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := service.ProcessTrade(writeCtx, store, src, rec.Attrs.IsControl()); err != nil {
		slog.Error("trade persistence failed", "partition", src.Partition, "offset", src.Offset, "overflow", errors.Is(err, domain.ErrOverflow))
		return errors.New("failed to persist trade outcome")
	}
	commitCtx, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	err := client.CommitRecords(commitCtx, rec)
	if err != nil && ctx.Err() == nil {
		metrics.ObserveOffsetError()
	}

	return err
}
