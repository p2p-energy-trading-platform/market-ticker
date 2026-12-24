package service

import (
	"context"
	"testing"
	"time"

	"market-ticker-service/internal/domain"
)

type historyStub struct {
	limit int
	to    time.Time
}

func (s *historyStub) Latest(_ context.Context, _ domain.Interval, _ *time.Time, to time.Time, limit int) ([]domain.Snapshot, error) {
	s.limit, s.to = limit, to
	rows := make([]domain.Snapshot, limit)
	for i := range rows {
		rows[i].OpenTime = to.Add(-time.Duration(i+1) * time.Minute)
	}
	return rows, nil
}

func TestListCandles(t *testing.T) {
	now := time.Date(2026, 12, 20, 10, 15, 0, 0, time.UTC)
	s := &historyStub{}
	page, err := ListCandles(t.Context(), s, Query{Interval: "1m"}, now)
	if err != nil || s.limit != 73 || len(page.Candles) != 72 || !s.to.Equal(now.Add(time.Minute)) || page.NextTo == nil || !page.NextTo.Equal(page.Candles[0].OpenTime) || !page.Candles[71].OpenTime.Equal(now) {
		t.Fatal("invalid first page", err)
	}
	for _, limit := range []int32{0, -1, 500, 501} {
		_, err = ListCandles(t.Context(), s, Query{Interval: "1m", Limit: &limit}, now)
		if (err == nil) != (limit == 500) {
			t.Errorf("limit %d: %v", limit, err)
		}
	}
	for want, q := range map[error]Query{domain.ErrInvalidInterval: {Interval: "1w"}, domain.ErrInvalidRange: {Interval: "1m", From: &now, To: &now}} {
		if _, err = ListCandles(t.Context(), s, q, now); err != want {
			t.Error("accepted invalid query")
		}
	}
}
