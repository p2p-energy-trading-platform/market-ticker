package worker

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"market-ticker-service/internal/domain"
)

type fakeOutboxStore struct {
	rows   []domain.Snapshot
	ackErr error
	calls  []string
}

func (s *fakeOutboxStore) Pending(context.Context, int) ([]domain.Snapshot, error) {
	return s.rows, nil
}

func (s *fakeOutboxStore) Acknowledge(context.Context, domain.Snapshot) error {
	s.calls = append(s.calls, "acknowledge")

	if s.ackErr != nil {
		return s.ackErr
	}

	s.rows = s.rows[1:]
	return nil
}

func (s *fakeOutboxStore) Retry(context.Context, domain.Snapshot) error {
	s.calls = append(s.calls, "retry")
	return nil
}

type fakeCandleProducer struct {
	store *fakeOutboxStore
	sent  []domain.Snapshot
	err   error
}

func (p *fakeCandleProducer) Publish(_ context.Context, candle domain.Snapshot) error {
	p.store.calls = append(p.store.calls, "publish")

	if p.err != nil {
		return p.err
	}

	p.sent = append(p.sent, candle)
	return nil
}

func outboxFixture() domain.Snapshot {
	start := time.Date(2026, 12, 20, 10, 15, 0, 0, time.UTC)

	return domain.Snapshot{
		Interval:   "5m",
		OpenTime:   start,
		CloseTime:  start.Add(5 * time.Minute),
		Open:       4600,
		High:       4800,
		Low:        4500,
		Close:      4500,
		VolumeWh:   3700,
		TradeCount: 3,
		IsClosed:   true,
		Revision:   4,
	}
}

func TestOutboxRetriesBrokerFailure(t *testing.T) {
	candle := outboxFixture()
	failure := errors.New("broker unavailable")

	store := &fakeOutboxStore{
		rows: []domain.Snapshot{candle},
	}

	producer := &fakeCandleProducer{
		store: store,
		err:   failure,
	}

	worker := OutboxPublisher{
		Store:    store,
		Producer: producer,
	}

	if _, err := worker.step(context.Background()); !errors.Is(err, failure) {
		t.Fatalf("expected broker error, got %v", err)
	}

	if !slices.Equal(store.calls, []string{"publish", "retry"}) {
		t.Fatalf("unexpected operations: %v", store.calls)
	}

	if len(store.rows) != 1 {
		t.Fatal("failed publication was lost")
	}

	producer.err = nil

	if _, err := worker.step(context.Background()); err != nil {
		t.Fatal(err)
	}

	if len(store.rows) != 0 || len(producer.sent) != 1 {
		t.Fatal("publication did not recover")
	}
}

func TestOutboxReplaysAfterAcknowledgementFailure(t *testing.T) {
	candle := outboxFixture()
	failure := errors.New("database acknowledgement failed")

	store := &fakeOutboxStore{
		rows:   []domain.Snapshot{candle},
		ackErr: failure,
	}

	producer := &fakeCandleProducer{store: store}

	worker := OutboxPublisher{
		Store:    store,
		Producer: producer,
	}

	if _, err := worker.step(context.Background()); !errors.Is(err, failure) {
		t.Fatalf("expected acknowledgement error, got %v", err)
	}

	if len(store.rows) != 1 || len(producer.sent) != 1 {
		t.Fatal("expected delivered but unacknowledged snapshot")
	}

	store.ackErr = nil

	if _, err := worker.step(context.Background()); err != nil {
		t.Fatal(err)
	}

	if len(producer.sent) != 2 ||
		producer.sent[0] != producer.sent[1] ||
		len(store.rows) != 0 {
		t.Fatal("replay did not preserve the immutable revision")
	}

	if !slices.Equal(store.calls, []string{
		"publish", "acknowledge", "publish", "acknowledge",
	}) {
		t.Fatalf("unexpected operations: %v", store.calls)
	}
}
