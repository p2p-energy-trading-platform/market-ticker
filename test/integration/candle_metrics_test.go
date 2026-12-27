//go:build integration

package integration_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"market-ticker-service/internal/domain"
	"market-ticker-service/internal/observability"
)

func TestCandleMetrics(t *testing.T) {
	store := newStore(t, false)
	store.Metrics = observability.NewMetrics()

	ctx := t.Context()

	at := time.Now().UTC().
		Add(-48 * time.Hour).
		Truncate(24 * time.Hour).
		Add(10*time.Hour + 15*time.Minute)

	if err := store.CheckPartition(ctx, "test", 0, 0, 10, -1); err != nil {
		t.Fatal(err)
	}

	src := domain.Source{Topic: "test"}
	trade := fill(at, 4600, 2000)

	if err := store.Process(ctx, src, &trade, "", ""); err != nil {
		t.Fatal(err)
	}

	// Force the first finalization transaction to roll back.
	if _, err := store.Pool.Exec(ctx, `
		ALTER TABLE market_data.candle_outbox
		ADD CONSTRAINT fail_close CHECK (timeframe <> '1m')
	`); err != nil {
		t.Fatal(err)
	}

	cutoff := at.Add(5 * time.Minute)

	if err := store.CloseDue(ctx, cutoff); err == nil {
		t.Fatal("expected failed finalization")
	}

	assertCount(t, store, "candles WHERE is_closed", 0)

	if _, err := store.Pool.Exec(ctx, `
		ALTER TABLE market_data.candle_outbox
		DROP CONSTRAINT fail_close
	`); err != nil {
		t.Fatal(err)
	}

	// Closing twice must count each finalized candle only once.
	for range 2 {
		if err := store.CloseDue(ctx, cutoff); err != nil {
			t.Fatal(err)
		}
	}

	assertCount(t, store, "candles WHERE is_closed", 2)

	// Correct the already closed windows and replay the correction.
	correction := fill(at.Add(time.Second), 4900, 300)

	for range 2 {
		src.Offset++

		if err := store.Process(ctx, src, &correction, "", ""); err != nil {
			t.Fatal(err)
		}
	}

	// A late trade in an unregistered partition must roll back.
	src.Partition = 1
	failed := fill(at.Add(2*time.Second), 5000, 500)

	if err := store.Process(ctx, src, &failed, "", ""); err == nil {
		t.Fatal("expected correction rollback")
	}

	assertCount(t, store, "processed_trades", 2)
	assertCount(t, store, "candle_outbox", 4)
	assertCount(t, store, "candles WHERE is_closed", 2)

	response := httptest.NewRecorder()

	store.Metrics.Handler().ServeHTTP(
		response,
		httptest.NewRequest(http.MethodGet, "/metrics", nil),
	)

	body := response.Body.String()

	for _, expected := range []string{
		`ticker_candles_closed_total{interval="1m"} 1`,
		`ticker_candles_closed_total{interval="5m"} 1`,
		`ticker_candles_closed_total{interval="15m"} 0`,
		`ticker_close_delay_seconds_count{interval="1m"} 1`,
		`ticker_close_delay_seconds_count{interval="5m"} 1`,
		`ticker_corrections_total{interval="1m"} 1`,
		`ticker_corrections_total{interval="5m"} 1`,
		`ticker_corrections_total{interval="15m"} 0`,
		`ticker_corrections_total{interval="1d"} 0`,
	} {
		if !strings.Contains(body, expected+"\n") {
			t.Errorf("missing or incorrect metric: %s", expected)
		}
	}
}
