package service

import (
	"context"
	"slices"
	"time"

	"market-ticker-service/internal/domain"
)

type Query struct {
	Interval domain.Interval
	From, To *time.Time
	Limit    *int32
}

type Page struct {
	Candles []domain.Snapshot
	NextTo  *time.Time
}

type History interface {
	Latest(context.Context, domain.Interval, *time.Time, time.Time, int) ([]domain.Snapshot, error)
}

func ListCandles(ctx context.Context, store History, q Query, now time.Time) (Page, error) {
	limit := 72
	if q.Limit != nil {
		limit = int(*q.Limit)
	}
	if q.Interval.Duration() == 0 {
		return Page{}, domain.ErrInvalidInterval
	}
	if limit < 1 || limit > 500 {
		return Page{}, domain.ErrInvalidLimit
	}
	to := q.Interval.Start(now).Add(q.Interval.Duration())
	if q.To != nil {
		to = *q.To
	}
	if q.From != nil && !q.From.Before(to) {
		return Page{}, domain.ErrInvalidRange
	}
	rows, err := store.Latest(ctx, q.Interval, q.From, to, limit+1)
	if err != nil {
		return Page{}, err
	}
	page := Page{Candles: rows}
	if len(rows) > limit {
		page.Candles = rows[:limit]
		oldest := rows[limit-1].OpenTime
		page.NextTo = &oldest
	}
	slices.Reverse(page.Candles)
	return page, nil
}
