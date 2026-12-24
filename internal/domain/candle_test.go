package domain

import (
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestWindowBoundaries(t *testing.T) {
	midnight := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	for n, i := range Intervals() {
		d := time.Duration([]int{1, 5, 15, 60, 240, 1440}[n]) * time.Minute
		end := midnight.Add(d)
		if i.Start(end.Add(-time.Nanosecond).In(time.FixedZone("local", 19800))) != midnight || i.Start(end) != end {
			t.Errorf("invalid %s boundary", i)
		}
	}
}

func TestOrderingAndOverflow(t *testing.T) {
	at := time.Unix(1797761710, 0)
	c := NewCandle("5m", at)
	for _, n := range []int{2, 3, 1, 0} {
		trade := TradeExecution{ID: uuid.UUID{byte(4 - n)}, Fill: Fill{ExecutedAt: at.Add(time.Duration(n / 2)), Price: int64(100 + n), QuantityWh: 100, Fee: 500}}
		if err := c.Apply(trade); err != nil {
			t.Fatal(err)
		}
	}
	if c.Open != 101 || c.Close != 102 || c.Low != 100 || c.High != 103 || c.VolumeWh != 400 || c.Revision != 4 {
		t.Fatal(c)
	}
	for _, field := range []*int64{&c.VolumeWh, &c.TradeCount, &c.Revision} {
		old := *field
		*field = math.MaxInt64
		before := c
		if c.Apply(TradeExecution{Fill: Fill{QuantityWh: 100}}) != ErrOverflow || c != before {
			t.Fatal("partial update on overflow")
		}
		*field = old
	}
	c.Revision = math.MaxInt64
	if c.Finalize() != ErrOverflow || c.IsClosed {
		t.Fatal("closed despite overflow")
	}
}
