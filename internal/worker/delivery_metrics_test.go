package worker

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"market-ticker-service/internal/domain"
	"market-ticker-service/internal/observability"
)

func TestOutboxDeliveryMetrics(t *testing.T) {
	ctx := t.Context()
	metrics := observability.NewMetrics()

	store := &fakeOutboxStore{
		rows: []domain.Snapshot{outboxFixture()},
	}

	producer := &fakeCandleProducer{
		store: store,
		err:   errors.New("Kafka unavailable"),
	}

	publisher := OutboxPublisher{
		Store:    store,
		Producer: producer,
		Metrics:  metrics,
	}

	// First attempt: Kafka broker failure.
	if _, err := publisher.step(ctx); err == nil {
		t.Fatal("expected publication failure")
	}

	// Second attempt: Kafka accepts the record but the DB ack fails.
	producer.err = nil
	store.ackErr = errors.New("acknowledgement failed")

	if _, err := publisher.step(ctx); err == nil {
		t.Fatal("expected acknowledgement failure")
	}

	// Third attempt: replay succeeds.
	store.ackErr = nil

	if _, err := publisher.step(ctx); err != nil {
		t.Fatal(err)
	}

	if len(store.rows) != 0 || len(producer.sent) != 2 {
		t.Fatal("unexpected publication recovery result")
	}

	response := httptest.NewRecorder()

	metrics.Handler().ServeHTTP(
		response,
		httptest.NewRequest(http.MethodGet, "/metrics", nil),
	)

	body := response.Body.String()

	for _, expected := range []string{
		`ticker_outbox_operations_total{result="ok",stage="read"} 3`,
		`ticker_outbox_operations_total{result="error",stage="publish"} 1`,
		`ticker_outbox_operations_total{result="ok",stage="publish"} 2`,
		`ticker_outbox_operations_total{result="ok",stage="retry"} 1`,
		`ticker_outbox_operations_total{result="error",stage="acknowledge"} 1`,
		`ticker_outbox_operations_total{result="ok",stage="acknowledge"} 1`,
	} {
		if !strings.Contains(body, expected+"\n") {
			t.Errorf("missing or incorrect metric: %s", expected)
		}
	}
}
