package worker

import (
	"context"
	"errors"
	"testing"

	"market-ticker-service/internal/domain"
)

type pendingStore struct {
	LiveStore
	rows  []domain.Snapshot
	acked []int64
}

func (s *pendingStore) Pending(_ context.Context, limit int) ([]domain.Snapshot, error) {
	return s.rows[:min(limit, len(s.rows))], nil
}

func (s *pendingStore) Acknowledge(_ context.Context, row domain.Snapshot) error {
	s.acked = append(s.acked, row.Revision)
	return nil
}

type failingCache struct {
	LiveCache
	published []int64
	failure   error
}

func (c *failingCache) Publish(_ context.Context, row domain.Snapshot) error {
	c.published = append(c.published, row.Revision)
	if row.Revision == 2 {
		return c.failure
	}
	return nil
}

func TestLivePublisherStopsAtAmbiguousWrite(t *testing.T) {
	store := &pendingStore{rows: []domain.Snapshot{
		{Interval: "1m", Revision: 1},
		{Interval: "5m", Revision: 2},
		{Interval: "1h", Revision: 3},
	}}
	cache := &failingCache{failure: context.DeadlineExceeded}
	publisher := LivePublisher{Store: store, Cache: cache}
	_, err := publisher.drain(t.Context())
	if !errors.Is(err, cache.failure) || len(cache.published) != 2 || len(store.acked) != 1 || store.acked[0] != 1 {
		t.Fatalf("published %v, acknowledged %v, error %v", cache.published, store.acked, err)
	}
}
