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

func TestIngestionMetrics(t *testing.T) {
	store := newStore(t, false)
	store.Metrics = observability.NewMetrics()

	ctx := t.Context()
	at := time.Date(2026, 12, 20, 10, 15, 0, 0, time.UTC)

	if err := store.CheckPartition(ctx, "test", 0, 0, 10, -1); err != nil {
		t.Fatal(err)
	}

	trade := fill(at, 4600, 2000)
	src := domain.Source{Topic: "test"}

	// Apply a new trade.
	if err := store.Process(ctx, src, &trade, "", ""); err != nil {
		t.Fatal(err)
	}

	// Replay the same trade.
	src.Offset++

	if err := store.Process(ctx, src, &trade, "", ""); err != nil {
		t.Fatal(err)
	}

	// Quarantine conflicting immutable trade data.
	conflict := trade
	conflict.Price++
	src.Offset++

	for range 2 {
		if err := store.Process(ctx, src, &conflict, "", ""); err != nil {
			t.Fatal(err)
		}
	}

	// Force a transaction rollback using an unregistered partition.
	src.Partition = 1

	failed := fill(at.Add(time.Second), 4800, 1000)

	if err := store.Process(ctx, src, &failed, "", ""); err == nil {
		t.Fatal("expected transaction failure")
	}

	assertCount(t, store, "processed_trades", 1)
	assertCount(t, store, "trade_quarantine", 1)
	assertCount(t, store, "candles", 6)

	response := httptest.NewRecorder()

	store.Metrics.Handler().ServeHTTP(
		response,
		httptest.NewRequest(http.MethodGet, "/metrics", nil),
	)

	if response.Code != http.StatusOK {
		t.Fatalf("unexpected metrics status: %d", response.Code)
	}

	body := response.Body.String()

	for _, expected := range []string{
		`ticker_trades_total{result="applied"} 1`,
		`ticker_trades_total{result="duplicate"} 1`,
		`ticker_trades_total{result="quarantined"} 2`,
		`ticker_trades_total{result="error"} 1`,
		`ticker_quarantine_total{stage="identity"} 1`,
		`ticker_transaction_seconds_count{result="applied"} 1`,
		`ticker_transaction_seconds_count{result="error"} 1`,
	} {
		if !strings.Contains(body, expected+"\n") {
			t.Errorf("missing or incorrect metric: %s", expected)
		}
	}
}
