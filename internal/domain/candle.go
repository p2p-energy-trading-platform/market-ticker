package domain

import (
	"bytes"
	"math"
	"time"

	"github.com/google/uuid"
)

type OrderKey struct {
	Seconds int64
	Nanos   int32
	ID      uuid.UUID
}

func (k OrderKey) before(other OrderKey) bool {
	if k.Seconds != other.Seconds {
		return k.Seconds < other.Seconds
	}
	if k.Nanos != other.Nanos {
		return k.Nanos < other.Nanos
	}
	return bytes.Compare(k.ID[:], other.ID[:]) < 0
}

// Snapshot is the complete public state of one window.
type Snapshot struct {
	Interval               Interval
	OpenTime, CloseTime    time.Time
	Open, High, Low, Close int64
	VolumeWh, TradeCount   int64
	IsClosed               bool
	Revision               int64
}

type Candle struct {
	Snapshot
	First, Last OrderKey
}

func NewCandle(i Interval, t time.Time) Candle {
	start := i.Start(t)
	return Candle{Snapshot: Snapshot{Interval: i, OpenTime: start, CloseTime: start.Add(i.Duration())}}
}

// Apply accepts a validated, previously unseen fill. A correction never reopens a window.
func (c *Candle) Apply(t TradeExecution) error {
	if c.VolumeWh > math.MaxInt64-t.QuantityWh || c.TradeCount == math.MaxInt64 || c.Revision == math.MaxInt64 {
		return ErrOverflow
	}
	key := OrderKey{t.ExecutedAt.Unix(), int32(t.ExecutedAt.Nanosecond()), t.ID}
	if c.TradeCount == 0 || key.before(c.First) {
		c.First, c.Open = key, t.Price
	}
	if c.TradeCount == 0 || c.Last.before(key) {
		c.Last, c.Close = key, t.Price
	}
	if c.TradeCount == 0 || t.Price < c.Low {
		c.Low = t.Price
	}
	c.High = max(c.High, t.Price)
	c.TradeCount++
	c.VolumeWh += t.QuantityWh
	c.Revision++
	return nil
}

func (c *Candle) Finalize() error {
	if c.IsClosed {
		return nil
	}
	if c.Revision == math.MaxInt64 {
		return ErrOverflow
	}
	c.IsClosed = true
	c.Revision++
	return nil
}
