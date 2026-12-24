//go:build integration

package integration_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"market-ticker-service/internal/domain"
	"market-ticker-service/internal/observability"
	"market-ticker-service/internal/store/postgres"
	"market-ticker-service/internal/store/redis"
	"market-ticker-service/internal/worker"
)

func startRedis(t *testing.T) *goredis.Client {
	t.Helper()
	ctx := t.Context()
	cache, err := testcontainers.Run(ctx, "redis:7-alpine",
		testcontainers.WithExposedPorts("6379/tcp"),
		testcontainers.WithWaitStrategy(wait.ForLog("Ready to accept connections")))
	if cache != nil {
		t.Cleanup(func() {
			if err := cache.Terminate(context.Background()); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	addr, err := cache.PortEndpoint(ctx, "6379/tcp", "")
	if err != nil {
		t.Fatal(err)
	}
	client := redis.NewClient(addr)
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	return client
}

func subscribe(t *testing.T, client *goredis.Client, channel string) <-chan *goredis.Message {
	t.Helper()
	sub := client.Subscribe(t.Context(), channel)
	t.Cleanup(func() { _ = sub.Close() })
	if _, err := sub.ReceiveTimeout(t.Context(), 3*time.Second); err != nil {
		t.Fatal(err)
	}
	return sub.Channel()
}

func receive(t *testing.T, ch <-chan *goredis.Message) string {
	t.Helper()
	select {
	case msg := <-ch:
		if msg == nil {
			t.Fatal("subscription closed")
		}
		return msg.Payload
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for Redis publication")
	}
	return ""
}

func TestCandleCache(t *testing.T) {
	ctx := t.Context()
	client := startRedis(t)
	cache := redis.NewCandleCache(client, 2)
	a, b := subscribe(t, client, redis.CandleUpdatesChannel("5m")), subscribe(t, client, redis.CandleUpdatesChannel("5m"))
	at := time.Unix(1797761700, 0).UTC()
	row := domain.Snapshot{Interval: "5m", OpenTime: at, CloseTime: at.Add(5 * time.Minute), Open: 4600, High: 4800, Low: 4500, Close: 4500, VolumeWh: 3700, TradeCount: 3, IsClosed: true, Revision: 4}
	if err := cache.Rebuild(ctx, "5m", []domain.Snapshot{row}); err != nil {
		t.Fatal(err)
	}
	stale := row
	stale.Revision--
	if err := cache.Publish(ctx, stale); !errors.Is(err, redis.ErrStaleRevision) {
		t.Fatal("expected stale rejection", err)
	}
	if err := cache.Rebuild(ctx, "5m", []domain.Snapshot{stale}); !errors.Is(err, redis.ErrStaleRevision) {
		t.Fatal("stale rebuild", err)
	}
	conflict := row
	conflict.High++
	if err := cache.Publish(ctx, conflict); !errors.Is(err, redis.ErrRevisionConflict) {
		t.Fatal("expected conflict", err)
	}
	publish := func(c domain.Snapshot) string {
		t.Helper()
		if err := cache.Publish(ctx, c); err != nil {
			t.Fatal(err)
		}
		payload := receive(t, a)
		if receive(t, b) != payload {
			t.Fatal("subscribers received different snapshots")
		}
		return payload
	}
	row.Revision++
	row.High = 4900
	payload := publish(row)
	cached, err := client.HGet(ctx, redis.CandlesKey("5m"), "1797761700").Result()
	if err != nil || payload != cached || !strings.Contains(payload, `"revision":5`) {
		t.Fatalf("unexpected delivery %s (%v)", payload, err)
	}
	if publish(row) != payload {
		t.Fatal("identical retry changed content")
	}
	for n := 1; n <= 2; n++ {
		next := row
		next.OpenTime = at.Add(time.Duration(n) * 5 * time.Minute)
		next.CloseTime = next.OpenTime.Add(5 * time.Minute)
		publish(next)
	}
	row.Revision++
	if !strings.Contains(publish(row), `"revision":6`) {
		t.Fatal("evicted correction was lost")
	}
	starts, err := client.ZRange(ctx, redis.CandleStartsKey("5m"), 0, -1).Result()
	if err != nil || strings.Join(starts, ",") != "1797762000,1797762300" {
		t.Fatalf("unexpected starts %v %v", starts, err)
	}
	hash, err := client.HGetAll(ctx, redis.CandlesKey("5m")).Result()
	if err != nil || len(hash) != 2 || hash[starts[0]] == "" || hash[starts[1]] == "" {
		t.Fatalf("cache keys diverged %v %v", hash, err)
	}
}

func TestLiveRecovery(t *testing.T) {
	ctx := t.Context()
	s := newStore(t, false)
	client := startRedis(t)
	refresh := subscribe(t, client, redis.CandleRefreshChannel("5m"))
	updates := subscribe(t, client, redis.CandleUpdatesChannel("5m"))
	if err := s.CheckPartition(ctx, "test", 0, 0, 10, -1); err != nil {
		t.Fatal(err)
	}
	at := time.Unix(1797761700, 0).UTC()
	send := func(offset int64) {
		t.Helper()
		trade := fill(at.Add(time.Duration(offset)*time.Second), 4600, 100)
		if err := s.Process(ctx, domain.Source{Topic: "test", Offset: offset}, &trade, "", ""); err != nil {
			t.Fatal(err)
		}
	}
	send(0)
	live := postgres.NewLiveStore(s.Pool)
	if err := live.Acquire(ctx); err != nil {
		t.Fatal(err)
	}
	other := postgres.NewLiveStore(s.Pool)
	if err := other.Acquire(ctx); err == nil {
		_ = other.Close(ctx)
		t.Fatal("concurrent publisher acquired lock")
	}
	pending, err := live.Pending(ctx, 6)
	if err != nil || len(pending) != 6 {
		t.Fatalf("pending: %v %v", pending, err)
	}
	send(1)
	for _, row := range pending {
		if err = live.Acknowledge(ctx, row); err != nil {
			t.Fatal(err)
		}
	}
	assertCount(t, s, "live_pending WHERE revision=2", 6)
	if err = live.Close(ctx); err != nil {
		t.Fatal(err)
	}

	metrics := &observability.LiveMetrics{}
	publisher := worker.LivePublisher{Store: live, Cache: redis.NewCandleCache(client, 2), Depth: 2, Metrics: metrics}
	run, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); publisher.Run(run) }()
	defer func() { cancel(); <-done }()
	verify := func(revision string) {
		t.Helper()
		if got := receive(t, refresh); got != `{"state":"live"}` {
			t.Fatalf("unexpected refresh %q", got)
		}
		for _, i := range domain.Intervals() {
			key := redis.CandlesKey(i)
			values, err := client.HVals(ctx, key).Result()
			if err != nil || len(values) != 1 || !strings.Contains(values[0], `"revision":`+revision) {
				t.Fatalf("unexpected %s snapshots: %v %v", i, values, err)
			}
		}
		assertCount(t, s, "live_pending", 0)
	}
	verify("2")
	if !strings.Contains(receive(t, updates), `"volumeWh":200`) {
		t.Fatal("pending snapshots did not coalesce")
	}

	// Losing either structure must cause an idle rebuild, without synthetic updates.
	if err := client.Del(ctx, redis.CandleStartsKey("5m")).Err(); err != nil {
		t.Fatal(err)
	}
	verify("2")
	select {
	case msg := <-updates:
		t.Fatalf("rebuild emitted a candle %v", msg)
	default:
	}

	// Pause commands in this disposable Redis instance beyond the client timeout.
	if err := client.Do(ctx, "CLIENT", "PAUSE", 3500, "ALL").Err(); err != nil {
		t.Fatal(err)
	}
	send(2)
	if err := s.CloseDue(ctx, at.Add(5*time.Minute)); err != nil {
		t.Fatal(err)
	}
	rows, err := s.Latest(ctx, "5m", nil, at.Add(time.Hour), 1)
	if err != nil || len(rows) != 1 || !rows[0].IsClosed || rows[0].Revision != 4 {
		t.Fatalf("history unavailable during outage: %v %v", rows, err)
	}
	assertCount(t, s, "live_pending WHERE timeframe='5m' AND revision=4", 1)
	if !strings.Contains(receive(t, updates), `"revision":4`) {
		t.Fatal("missing recovered close")
	}
	if got := receive(t, refresh); got != `{"state":"live"}` {
		t.Fatal("missing recovery signal")
	}
	assertCount(t, s, "live_pending", 0)
	assertCount(t, s, "candle_outbox WHERE timeframe='5m'", 1)
}
