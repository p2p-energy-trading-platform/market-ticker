//go:build integration

package integration_test

import (
	"testing"
	"time"

	"github.com/google/uuid"

	"market-ticker-service/internal/domain"
	"market-ticker-service/internal/service"
	"market-ticker-service/internal/store/postgres"
)

func fill(at time.Time, price, wh int64) domain.TradeExecution {
	return domain.TradeExecution{ID: uuid.New(), EventID: uuid.New(), Fill: domain.Fill{
		BuyOrderID: uuid.New(), SellOrderID: uuid.New(), BuyerUserID: uuid.New(), SellerUserID: uuid.New(),
		ExecutedAt: at, Price: price, QuantityWh: wh, Fee: 400}}
}

func assertCount(t *testing.T, s *postgres.Store, query string, want int) {
	t.Helper()
	var got int
	if err := s.Pool.QueryRow(t.Context(), "SELECT count(*) FROM market_data."+query).Scan(&got); err != nil || got != want {
		t.Fatalf("%s: got %d want %d: %v", query, got, want, err)
	}
}

func TestReplayAndCorrection(t *testing.T) {
	s := newStore(t, false)
	ctx := t.Context()
	at := time.Date(2026, 12, 20, 10, 15, 0, 0, time.UTC)
	for p := range int32(3) {
		if err := s.CheckPartition(ctx, "test", p, 0, 12, -1); err != nil {
			t.Fatal(err)
		}
	}
	var offset int64
	send := func(trade domain.TradeExecution) {
		t.Helper()
		src := domain.Source{Topic: "test", Partition: int32(offset % 3), Offset: offset / 3}
		if err := s.Process(ctx, src, &trade, "", ""); err != nil {
			t.Fatal(err)
		}
		offset++
	}
	second := fill(at.Add(80*time.Second), 4800, 500)
	send(second)
	send(fill(at.Add(10*time.Second), 4600, 2000))
	send(fill(at.Add(280*time.Second), 4500, 1200))
	send(second)
	second.EventID = uuid.New()
	slot := at.Add(105 * time.Minute)
	second.DeliverySlotStart = &slot
	send(second)
	second.DeliverySlotStart = nil
	send(second)
	assertCount(t, s, "processed_events", 4)
	assertCount(t, s, "processed_trades WHERE delivery_slot_start IS NOT NULL", 1)
	conflict := second
	conflict.ID = uuid.New()
	send(conflict)
	conflict = second
	conflict.EventID = uuid.New()
	bad := slot.Add(time.Hour)
	conflict.DeliverySlotStart = &bad
	send(conflict)
	conflict = second
	conflict.Price++
	send(conflict)
	assertCount(t, s, "trade_quarantine", 3)
	assertCount(t, s, "processed_trades", 3)
	assertCount(t, s, "processed_events", 4)
	assertCount(t, s, "candles WHERE timeframe='5m' AND open_price=4600 AND high_price=4800 AND low_price=4500 AND close_price=4500 AND volume_wh=3700 AND trade_count=3 AND revision=3 AND NOT is_closed", 1)
	send(fill(at.Add(5*time.Minute), 4700, 100))
	for range 2 {
		if err := s.CloseDue(ctx, at.Add(5*time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	send(fill(at.Add(2*time.Minute), 4900, 300))
	assertCount(t, s, "candles WHERE timeframe='5m' AND revision=5 AND high_price=4900 AND volume_wh=4000 AND trade_count=4 AND is_closed", 1)
	assertCount(t, s, "live_pending WHERE timeframe='5m' AND revision=5", 1)
	assertCount(t, s, "candle_outbox WHERE timeframe='5m' AND (revision=4 AND snapshot->>'VolumeWh'='3700' OR revision=5 AND snapshot->>'VolumeWh'='4000')", 2)
	if _, err := s.Pool.Exec(ctx, "UPDATE market_data.candle_outbox SET snapshot='{}'"); err == nil {
		t.Fatal("outbox snapshot was mutable")
	}
	one := int32(1)
	q := service.Query{Interval: "5m", Limit: &one, From: &at}
	page, err := service.ListCandles(ctx, s, q, at.Add(5*time.Minute))
	if err != nil || len(page.Candles) != 1 || page.NextTo == nil || !page.Candles[0].OpenTime.Equal(at.Add(5*time.Minute)) {
		t.Fatalf("page one: %+v %v", page, err)
	}
	q.To = page.NextTo
	page, err = service.ListCandles(ctx, s, q, at.Add(time.Hour))
	if err != nil || len(page.Candles) != 1 || page.NextTo != nil || !page.Candles[0].OpenTime.Equal(at) {
		t.Fatalf("page two: %+v %v", page, err)
	}
	later := at.Add(time.Nanosecond)
	q.From = &later
	page, err = service.ListCandles(ctx, s, q, at.Add(time.Hour))
	if err != nil || len(page.Candles) != 0 {
		t.Fatalf("gap: %+v %v", page, err)
	}
}

func TestRollbackAndConcurrentReplay(t *testing.T) {
	s := newStore(t, false)
	ctx := t.Context()
	at := time.Date(2026, 12, 20, 10, 15, 0, 0, time.UTC)
	floor := at.Truncate(24 * time.Hour)
	s.VerifiedFrom = &floor
	if err := s.CheckPartition(ctx, "test", 0, 0, 10, -1); err != nil {
		t.Fatal(err)
	}
	src := domain.Source{Topic: "test"}
	trade := fill(at, 4600, 2000)
	_, err := s.Pool.Exec(ctx, `ALTER TABLE market_data.live_pending ADD CONSTRAINT fail_second_window CHECK (timeframe <> '5m')`)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Process(ctx, src, &trade, "", ""); err == nil {
		t.Fatal("expected injected failure")
	}
	for _, table := range []string{"processed_events", "processed_trades", "live_pending", "candles"} {
		assertCount(t, s, table, 0)
	}
	assertCount(t, s, "input_partitions WHERE next_offset=0", 1)
	if _, err = s.Pool.Exec(ctx, "ALTER TABLE market_data.live_pending DROP CONSTRAINT fail_second_window"); err != nil {
		t.Fatal(err)
	}
	if err = s.Process(ctx, src, &trade, "", ""); err != nil {
		t.Fatal(err)
	}
	// Simulate a crash between the database commit and the Kafka acknowledgement.
	if err = s.CheckPartition(ctx, "test", 0, 0, 10, -1); err != nil {
		t.Fatal(err)
	}
	more := fill(at.Add(time.Second), 4800, 500)
	results := make(chan error, 5)
	for _, item := range []domain.TradeExecution{trade, trade, more, more} {
		go func() { results <- s.Process(ctx, src, &item, "", "") }()
	}
	go func() { results <- s.CloseDue(ctx, at.Add(24*time.Hour)) }()
	for range 5 {
		if err = <-results; err != nil {
			t.Fatal(err)
		}
	}
	if err = s.CloseDue(ctx, at.Add(24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	assertCount(t, s, "processed_trades", 2)
	assertCount(t, s, "candles WHERE is_closed AND volume_wh=2500 AND trade_count=2 AND revision=3", 6)
	assertCount(t, s, "candle_outbox WHERE revision=3", 6)
	old := fill(floor.Add(-time.Second), 2000, 100)
	src.Offset = 1
	if err = s.Process(ctx, src, &old, "", ""); err != nil {
		t.Fatal(err)
	}
	assertCount(t, s, "trade_quarantine WHERE stage='reconciliation'", 1)
	assertCount(t, s, "processed_trades", 2)
	assertCount(t, s, "candles", 6)
	if err = s.CheckPartition(ctx, "test", 0, 0, 10, -1); err == nil {
		t.Fatal("lost offset accepted")
	}
	if err = s.CheckPartition(ctx, "test", 0, 2, 10, 1); err == nil {
		t.Fatal("retention gap accepted")
	}
}
