package services

import (
	"context"
	"time"

	marketv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/market/v1"
	"google.golang.org/protobuf/types/known/timestamppb"

	"market-ticker-service/internal/domain"
	"market-ticker-service/internal/service"
)

type MarketHandler struct {
	marketv1.UnimplementedMarketServiceServer
	store service.History
}

func NewMarketHandler(store service.History) *MarketHandler {
	return &MarketHandler{store: store}
}

func (h *MarketHandler) ListCandles(ctx context.Context, req *marketv1.ListCandlesRequest) (*marketv1.ListCandlesResponse, error) {
	if req == nil {
		return nil, toStatus(domain.ErrInvalidQuery)
	}
	if (req.From != nil && !req.From.IsValid()) || (req.To != nil && !req.To.IsValid()) {
		return nil, toStatus(domain.ErrInvalidRange)
	}
	q := service.Query{Interval: domain.Interval(req.Interval), Limit: req.Limit}
	if req.From != nil {
		at := req.From.AsTime()
		q.From = &at
	}
	if req.To != nil {
		at := req.To.AsTime()
		q.To = &at
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	page, err := service.ListCandles(readCtx, h.store, q, time.Now())
	if err != nil {
		if readCtx.Err() != nil {
			return nil, toStatus(readCtx.Err())
		}
		return nil, toStatus(err)
	}
	response := &marketv1.ListCandlesResponse{Candles: make([]*marketv1.Candle, 0, len(page.Candles))}
	for _, c := range page.Candles {
		response.Candles = append(response.Candles, &marketv1.Candle{
			Interval: string(c.Interval), OpenTime: timestamppb.New(c.OpenTime), CloseTime: timestamppb.New(c.CloseTime),
			Open: c.Open, High: c.High, Low: c.Low, Close: c.Close, VolumeWh: c.VolumeWh,
			TradeCount: c.TradeCount, IsClosed: c.IsClosed, Revision: c.Revision,
		})
	}
	if page.NextTo != nil {
		response.NextTo = timestamppb.New(*page.NextTo)
	}
	return response, nil
}
