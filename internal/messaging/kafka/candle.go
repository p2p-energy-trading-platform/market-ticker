package kafka

import (
	"bytes"
	"errors"
	"fmt"

	marketv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/market/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"market-ticker-service/internal/domain"
)

func validateClosedCandle(c domain.Snapshot) error {
	duration := c.Interval.Duration()

	if duration == 0 || !c.IsClosed {
		return errors.New("invalid closed candle interval or state")
	}

	if !timestamppb.New(c.OpenTime).IsValid() ||
		!timestamppb.New(c.CloseTime).IsValid() ||
		!c.OpenTime.Equal(c.Interval.Start(c.OpenTime)) ||
		!c.CloseTime.Equal(c.OpenTime.Add(duration)) {
		return errors.New("invalid candle window")
	}

	if c.Low <= 0 || c.High < c.Low ||
		c.Open < c.Low || c.Open > c.High ||
		c.Close < c.Low || c.Close > c.High ||
		c.VolumeWh <= 0 || c.TradeCount <= 0 || c.Revision <= 0 {
		return errors.New("invalid candle values")
	}

	return nil
}

func CandleKey(c domain.Snapshot) []byte {
	return []byte(fmt.Sprintf("%s/%d", c.Interval, c.OpenTime.Unix()))
}

func EncodeClosedCandle(c domain.Snapshot) ([]byte, []byte, error) {
	if err := validateClosedCandle(c); err != nil {
		return nil, nil, err
	}

	payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(
		&marketv1.Candle{
			Interval:   string(c.Interval),
			OpenTime:   timestamppb.New(c.OpenTime),
			CloseTime:  timestamppb.New(c.CloseTime),
			Open:       c.Open,
			High:       c.High,
			Low:        c.Low,
			Close:      c.Close,
			VolumeWh:   c.VolumeWh,
			TradeCount: c.TradeCount,
			IsClosed:   c.IsClosed,
			Revision:   c.Revision,
		},
	)

	if err != nil {
		return nil, nil, err
	}

	return CandleKey(c), payload, nil
}

func DecodeClosedCandle(key, payload []byte) (domain.Snapshot, error) {
	var msg marketv1.Candle

	if err := proto.Unmarshal(payload, &msg); err != nil {
		return domain.Snapshot{}, err
	}

	if msg.OpenTime == nil || msg.CloseTime == nil ||
		!msg.OpenTime.IsValid() || !msg.CloseTime.IsValid() {
		return domain.Snapshot{}, errors.New("invalid candle timestamps")
	}

	c := domain.Snapshot{
		Interval:   domain.Interval(msg.Interval),
		OpenTime:   msg.OpenTime.AsTime(),
		CloseTime:  msg.CloseTime.AsTime(),
		Open:       msg.Open,
		High:       msg.High,
		Low:        msg.Low,
		Close:      msg.Close,
		VolumeWh:   msg.VolumeWh,
		TradeCount: msg.TradeCount,
		IsClosed:   msg.IsClosed,
		Revision:   msg.Revision,
	}

	if err := validateClosedCandle(c); err != nil {
		return domain.Snapshot{}, err
	}

	if !bytes.Equal(key, CandleKey(c)) {
		return domain.Snapshot{}, errors.New("candle key mismatch")
	}

	return c, nil
}
