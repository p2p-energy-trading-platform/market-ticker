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

func TestBacklogMetrics(t *testing.T) {
	store := newStore(t, false)
	metrics := observability.NewMetrics()

	ctx := t.Context()
	grace := 30 * time.Second

	if err := store.CheckPartition(ctx, "test", 0, 0, 10, -1); err != nil {
		t.Fatal(err)
	}

	at := time.Now().UTC().
		Add(-48 * time.Hour).
		Truncate(24 * time.Hour).
		Add(10*time.Hour + 15*time.Minute)

	trade := fill(at, 4600, 2000)

	if err := store.Process(
		ctx, domain.Source{Topic: "test"}, &trade, "", "",
	); err != nil {
		t.Fatal(err)
	}

	sample, err := store.ReadBacklog(ctx, grace)

	if err != nil || sample.LivePending != 6 ||
		sample.OutboxPending != 0 || sample.OverdueCandles != 6 {
		t.Fatalf("unexpected initial backlog: %+v %v", sample, err)
	}

	if err := store.CloseDue(ctx, at.Add(5*time.Minute)); err != nil {
		t.Fatal(err)
	}

	// Simulate revisions waiting through a retry backoff.
	if _, err := store.Pool.Exec(ctx, `
		UPDATE market_data.candle_outbox
		SET enqueued_at = now() - interval '120 seconds',
		    next_attempt = now() + interval '60 seconds'
	`); err != nil {
		t.Fatal(err)
	}

	sample, err = store.ReadBacklog(ctx, grace)

	if err != nil || sample.OutboxPending != 2 ||
		sample.OutboxOldestSeconds < 120 ||
		sample.OverdueCandles != 4 {
		t.Fatalf("unexpected publication backlog: %+v %v", sample, err)
	}

	metrics.SetBacklog(&sample)

	scrape := func() string {
		response := httptest.NewRecorder()

		metrics.Handler().ServeHTTP(
			response,
			httptest.NewRequest(http.MethodGet, "/metrics", nil),
		)

		return response.Body.String()
	}

	body := scrape()

	for _, expected := range []string{
		"ticker_db_backlog_available 1",
		"ticker_live_pending 6",
		"ticker_outbox_pending 2",
		"ticker_outbox_unknown_age 0",
		"ticker_overdue_candles 4",
	} {
		if !strings.Contains(body, expected+"\n") {
			t.Errorf("missing metric: %s", expected)
		}
	}

	// Simulate a revision created before enqueue timestamps existed.
	if _, err := store.Pool.Exec(ctx, `
		UPDATE market_data.candle_outbox
		SET enqueued_at = NULL
		WHERE timeframe = '1m'
	`); err != nil {
		t.Fatal(err)
	}

	sample, err = store.ReadBacklog(ctx, grace)

	if err != nil || sample.OutboxUnknownAge != 1 {
		t.Fatalf("unknown enqueue age not detected: %+v %v", sample, err)
	}

	metrics.SetBacklog(&sample)

	body = scrape()

	if strings.Contains(body, "ticker_outbox_oldest_seconds ") {
		t.Fatal("reported an unknown oldest publication age")
	}

	// Simulate an unavailable database sample.
	metrics.SetBacklog(nil)

	body = scrape()

	if !strings.Contains(body, "ticker_db_backlog_available 0") ||
		strings.Contains(body, "ticker_outbox_pending ") {
		t.Fatal("unavailable sample reported stale backlog")
	}
}
