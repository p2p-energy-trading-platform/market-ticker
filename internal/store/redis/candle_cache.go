package redis

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"market-ticker-service/internal/domain"
)

//go:embed candle_cache.lua
var cacheScript string

var (
	updateCache         = redis.NewScript(cacheScript)
	ErrStaleRevision    = errors.New("stale candle revision")
	ErrRevisionConflict = errors.New("different snapshots at the same candle revision")
	ErrCacheLost        = errors.New("recent candle cache lost")
	ErrUnsafeInteger    = errors.New("candle value outside JSON safe integer range")
)

// CandleCache belongs to the single publisher. Remember the expected size of
// each pair so deletion or eviction is detectable even when trading is idle.
type CandleCache struct {
	client *redis.Client
	depth  int
	sizes  map[domain.Interval]int64
}

func NewCandleCache(client *redis.Client, depth int) *CandleCache {
	return &CandleCache{client: client, depth: depth, sizes: make(map[domain.Interval]int64)}
}

// Keep the public wire shape independent of the stored outbox snapshot.
type candlePayload struct {
	Interval   domain.Interval `json:"interval"`
	OpenTime   time.Time       `json:"openTime"`
	CloseTime  time.Time       `json:"closeTime"`
	Open       int64           `json:"open"`
	High       int64           `json:"high"`
	Low        int64           `json:"low"`
	Close      int64           `json:"close"`
	VolumeWh   int64           `json:"volumeWh"`
	TradeCount int64           `json:"tradeCount"`
	IsClosed   bool            `json:"isClosed"`
	Revision   int64           `json:"revision"`
}

func encode(c domain.Snapshot) ([]byte, error) {
	const maxSafe = 1<<53 - 1
	for _, n := range []int64{c.Open, c.High, c.Low, c.Close, c.VolumeWh, c.TradeCount, c.Revision} {
		if n > maxSafe || n < -maxSafe {
			return nil, ErrUnsafeInteger
		}
	}
	return json.Marshal(candlePayload{
		Interval: c.Interval, OpenTime: c.OpenTime.UTC(), CloseTime: c.CloseTime.UTC(),
		Open: c.Open, High: c.High, Low: c.Low, Close: c.Close, VolumeWh: c.VolumeWh,
		TradeCount: c.TradeCount, IsClosed: c.IsClosed, Revision: c.Revision,
	})
}

func (c *CandleCache) Rebuild(ctx context.Context, i domain.Interval, rows []domain.Snapshot) error {
	return c.apply(ctx, i, "rebuild", rows)
}

func (c *CandleCache) Publish(ctx context.Context, row domain.Snapshot) error {
	return c.apply(ctx, row.Interval, "publish", []domain.Snapshot{row})
}

func (c *CandleCache) apply(ctx context.Context, i domain.Interval, operation string, rows []domain.Snapshot) error {
	if i.Duration() == 0 || c.depth <= 0 || len(rows) > c.depth {
		return errors.New("invalid candle cache window")
	}
	args := []any{operation, c.depth, c.sizes[i], CandleUpdatesChannel(i)}
	for _, row := range rows {
		if row.Interval != i {
			return errors.New("candle interval mismatch")
		}
		data, err := encode(row)
		if err != nil {
			return fmt.Errorf("%s revision %d: %w", i, row.Revision, err)
		}
		args = append(args, strconv.FormatInt(row.OpenTime.Unix(), 10), row.Revision, data)
	}
	size, err := updateCache.Run(ctx, c.client, []string{CandleStartsKey(i), CandlesKey(i)}, args...).Int64()
	if err != nil {
		return err
	}
	switch size {
	case -1:
		return ErrStaleRevision
	case -2:
		return ErrRevisionConflict
	case -3:
		return ErrCacheLost
	}
	c.sizes[i] = size
	return nil
}

func (c *CandleCache) Check(ctx context.Context) error {
	pipe := c.client.Pipeline()
	type check struct {
		size *redis.IntCmd
		want int64
	}
	var checks []check
	for _, i := range domain.Intervals() {
		checks = append(checks, check{pipe.ZCard(ctx, CandleStartsKey(i)), c.sizes[i]}, check{pipe.HLen(ctx, CandlesKey(i)), c.sizes[i]})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return err
	}
	for _, q := range checks {
		if q.size.Val() != q.want {
			return ErrCacheLost
		}
	}
	return nil
}

func (c *CandleCache) Refresh(ctx context.Context) error {
	pipe := c.client.Pipeline()
	for _, i := range domain.Intervals() {
		pipe.Publish(ctx, CandleRefreshChannel(i), `{"state":"live"}`)
	}
	_, err := pipe.Exec(ctx)
	return err
}
