package service

import (
	"context"
	"errors"
	"log/slog"

	"market-ticker-service/internal/domain"
	"market-ticker-service/internal/messaging/kafka"
)

type TradeStore interface {
	Process(context.Context, domain.Source, *domain.TradeExecution, string, string) error
}

// ProcessTrade hands the store a single outcome. A control marker advances only
// the durable partition checkpoint. Invalid input must be quarantined first.
func ProcessTrade(ctx context.Context, store TradeStore, src domain.Source, control bool) error {
	if control {
		return store.Process(ctx, src, nil, "", "")
	}
	trade, err := kafka.DecodeTradeExecuted(src.Value)
	if err != nil {
		stage := "validation"
		if errors.Is(err, kafka.ErrDecode) {
			stage = "decode"
		}
		return store.Process(ctx, src, nil, stage, err.Error())
	}
	if trade.InvalidSlot {
		slog.Warn("invalid delivery slot", "partition", src.Partition, "offset", src.Offset)
	}
	return store.Process(ctx, src, &trade, "", "")
}
