package redis

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"market-ticker-service/internal/domain"
)

func TestCandlePayload(t *testing.T) {
	at := time.Date(2026, 12, 20, 10, 15, 0, 0, time.UTC).In(time.FixedZone("local", 19800))
	c := domain.Snapshot{Interval: "5m", OpenTime: at, CloseTime: at.Add(5 * time.Minute), Open: 4600, High: 4800, Low: 4500, Close: 4500, VolumeWh: 3700, TradeCount: 3, IsClosed: true, Revision: 4}
	raw, err := encode(c)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"interval":"5m","openTime":"2026-12-20T10:15:00Z","closeTime":"2026-12-20T10:20:00Z","open":4600,"high":4800,"low":4500,"close":4500,"volumeWh":3700,"tradeCount":3,"isClosed":true,"revision":4}`
	if string(raw) != want {
		t.Fatalf("unexpected payload %s", raw)
	}
	for _, field := range []*int64{&c.Open, &c.High, &c.Low, &c.Close, &c.VolumeWh, &c.TradeCount, &c.Revision} {
		old := *field
		*field = 1 << 53
		if _, err := encode(c); !errors.Is(err, ErrUnsafeInteger) {
			t.Fatal("unsafe integer accepted")
		}
		*field = 1<<53 - 1
		raw, err = encode(c)
		if err != nil || !json.Valid(raw) {
			t.Fatal("safe integer rejected", err)
		}
		*field = old
	}
}
