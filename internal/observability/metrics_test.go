package observability

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetricsHandler(t *testing.T) {
	m := NewMetrics()

	m.Live.Healthy.Store(true)
	m.SetBacklog(&BacklogSnapshot{
		LivePending:       4,
		LiveOldestSeconds: 12,
	})

	m.ObserveHistory("OK", 25*time.Millisecond)
	m.ObserveHistory("Unavailable", 10*time.Millisecond)

	response := httptest.NewRecorder()

	m.Handler().ServeHTTP(
		response,
		httptest.NewRequest(http.MethodGet, "/metrics", nil),
	)

	if response.Code != http.StatusOK {
		t.Fatalf("unexpected status: %d", response.Code)
	}

	body := response.Body.String()

	for _, expected := range []string{
		"ticker_live_healthy 1",
		"ticker_live_pending 4",
		"ticker_live_pending_oldest_seconds 12",
		`ticker_history_seconds_count{code="OK"} 1`,
		`ticker_history_seconds_count{code="Unavailable"} 1`,
		"go_goroutines ",
		"process_start_time_seconds ",
	} {
		if !strings.Contains(body, expected) {
			t.Errorf("missing metric: %s", expected)
		}
	}
}

func TestConsumerLagMetrics(t *testing.T) {
	m := NewMetrics()

	scrape := func() string {
		response := httptest.NewRecorder()

		m.Handler().ServeHTTP(
			response,
			httptest.NewRequest(http.MethodGet, "/metrics", nil),
		)

		return response.Body.String()
	}

	if !strings.Contains(scrape(), "ticker_consumer_lag_available 0") {
		t.Fatal("unsampled lag must be unavailable")
	}

	offsets := map[int32]int64{0: 12, 1: 0}
	m.SetConsumerLag(offsets)
	offsets[0] = 999

	body := scrape()

	for _, expected := range []string{
		"ticker_consumer_lag_available 1",
		`ticker_consumer_lag{partition="0"} 12`,
		`ticker_consumer_lag{partition="1"} 0`,
	} {
		if !strings.Contains(body, expected) {
			t.Errorf("missing metric: %s", expected)
		}
	}

	m.SetConsumerLag(nil)

	body = scrape()

	if !strings.Contains(body, "ticker_consumer_lag_available 0") {
		t.Fatal("failed sample must be unavailable")
	}

	if strings.Contains(body, "ticker_consumer_lag{partition=") {
		t.Fatal("stale lag measurements were retained")
	}
}
