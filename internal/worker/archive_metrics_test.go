package worker

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"market-ticker-service/internal/observability"
)

type archiveMetricsSink struct {
	err error
}

func (s *archiveMetricsSink) StoreRecord(
	context.Context, []byte, []byte,
) error {
	return s.err
}

func TestArchiveDeliveryMetrics(t *testing.T) {
	ctx := t.Context()
	metrics := observability.NewArchiveMetrics()

	record := &kgo.Record{
		Topic:  "market-candles",
		Offset: 1,
	}

	client := &retryProbe{record: record}

	sink := &archiveMetricsSink{
		err: errors.New("storage unavailable"),
	}

	// Storage failure: no offset commit.
	if err := archiveRecord(ctx, client, sink, record, metrics); err == nil {
		t.Fatal("expected storage failure")
	}

	if client.commits != 0 {
		t.Fatal("committed before successful storage")
	}

	// Storage succeeds but the first Kafka commit fails.
	sink.err = nil

	if err := archiveRecord(ctx, client, sink, record, metrics); err == nil {
		t.Fatal("expected offset commit failure")
	}

	// Replay succeeds.
	if err := archiveRecord(ctx, client, sink, record, metrics); err != nil {
		t.Fatal(err)
	}

	metrics.SetConsumerLag(map[int32]int64{0: 12})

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
		`archive_operations_total{result="error",stage="store"} 1`,
		`archive_operations_total{result="ok",stage="store"} 2`,
		`archive_operations_total{result="error",stage="commit"} 1`,
		`archive_operations_total{result="ok",stage="commit"} 1`,
		`archive_operation_seconds_count{result="ok",stage="store"} 2`,
		`archive_consumer_lag{partition="0"} 12`,
		`archive_consumer_lag_available 1`,
	} {
		if !strings.Contains(body, expected+"\n") {
			t.Errorf("missing metric: %s", expected)
		}
	}

	metrics.SetConsumerLag(nil)

	body = scrape()

	if !strings.Contains(body, "archive_consumer_lag_available 0") ||
		strings.Contains(body, "archive_consumer_lag{partition=") {
		t.Fatal("stale archive lag remained available")
	}
}
