package kafka

import (
	"bytes"
	"testing"
	"time"

	marketv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/market/v1"
	"google.golang.org/protobuf/proto"

	"market-ticker-service/internal/domain"
)

func closedCandleFixture() domain.Snapshot {
	start := time.Date(2026, 12, 20, 10, 15, 0, 0, time.UTC)

	return domain.Snapshot{
		Interval:   "5m",
		OpenTime:   start,
		CloseTime:  start.Add(5 * time.Minute),
		Open:       4600,
		High:       4800,
		Low:        4500,
		Close:      4500,
		VolumeWh:   3700,
		TradeCount: 3,
		IsClosed:   true,
		Revision:   4,
	}
}

func TestClosedCandleRoundTrip(t *testing.T) {
	candle := closedCandleFixture()

	key, payload, err := EncodeClosedCandle(candle)
	if err != nil {
		t.Fatal(err)
	}

	decoded, err := DecodeClosedCandle(key, payload)
	if err != nil {
		t.Fatal(err)
	}

	if decoded != candle {
		t.Fatalf("round trip mismatch: %+v", decoded)
	}

	var msg marketv1.Candle
	if err := proto.Unmarshal(payload, &msg); err != nil {
		t.Fatal(err)
	}

	if !msg.IsClosed || msg.Revision != 4 || msg.VolumeWh != 3700 {
		t.Fatalf("unexpected protobuf values: %v", &msg)
	}

	candle.Revision++
	candle.VolumeWh += 1000

	correctedKey, correctedPayload, err := EncodeClosedCandle(candle)
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(key, correctedKey) {
		t.Fatal("correction changed the Kafka key")
	}

	if bytes.Equal(payload, correctedPayload) {
		t.Fatal("correction did not change the payload")
	}

	if _, err := DecodeClosedCandle([]byte("invalid-key"), payload); err == nil {
		t.Fatal("accepted an incorrect Kafka key")
	}

	msg.IsClosed = false
	openPayload, err := proto.Marshal(&msg)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := DecodeClosedCandle(key, openPayload); err == nil {
		t.Fatal("accepted an open candle")
	}
}

func TestRejectInvalidClosedCandles(t *testing.T) {
	tests := map[string]func(*domain.Snapshot){
		"open candle": func(c *domain.Snapshot) {
			c.IsClosed = false
		},
		"unsupported interval": func(c *domain.Snapshot) {
			c.Interval = "30m"
		},
		"invalid window": func(c *domain.Snapshot) {
			c.CloseTime = c.OpenTime
		},
		"invalid price": func(c *domain.Snapshot) {
			c.High = c.Low - 1
		},
		"zero volume": func(c *domain.Snapshot) {
			c.VolumeWh = 0
		},
		"zero revision": func(c *domain.Snapshot) {
			c.Revision = 0
		},
	}

	for name, modify := range tests {
		t.Run(name, func(t *testing.T) {
			candle := closedCandleFixture()
			modify(&candle)

			if _, _, err := EncodeClosedCandle(candle); err == nil {
				t.Fatal("invalid candle was accepted")
			}
		})
	}
}
