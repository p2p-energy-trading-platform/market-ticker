package observability

import (
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
)

type BacklogSnapshot struct {
	LivePending          int64
	LiveOldestSeconds    int64
	OutboxPending        int64
	OutboxOldestSeconds  int64
	OutboxUnknownAge     int64
	OverdueCandles       int64
	OverdueOldestSeconds int64
}

type backlogCollector struct {
	current   atomic.Pointer[BacklogSnapshot]
	available *prometheus.Desc
	metrics   []*prometheus.Desc
}

func newBacklogCollector() *backlogCollector {
	return &backlogCollector{
		available: prometheus.NewDesc(
			"ticker_db_backlog_available",
			"Whether database backlog measurements are available.",
			nil, nil,
		),
		metrics: []*prometheus.Desc{
			prometheus.NewDesc("ticker_live_pending",
				"Pending live candle revisions.", nil, nil),
			prometheus.NewDesc("ticker_live_pending_oldest_seconds",
				"Age of the oldest pending live revision.", nil, nil),
			prometheus.NewDesc("ticker_outbox_pending",
				"Unpublished candle outbox revisions.", nil, nil),
			prometheus.NewDesc("ticker_outbox_oldest_seconds",
				"Age of the oldest unpublished outbox revision.", nil, nil),
			prometheus.NewDesc("ticker_outbox_unknown_age",
				"Unpublished revisions with unknown enqueue times.", nil, nil),
			prometheus.NewDesc("ticker_overdue_candles",
				"Open candles past their configured closing grace period.", nil, nil),
			prometheus.NewDesc("ticker_overdue_oldest_seconds",
				"Age beyond grace of the oldest overdue candle.", nil, nil),
		},
	}
}

func (c *backlogCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.available

	for _, desc := range c.metrics {
		ch <- desc
	}
}

func (c *backlogCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.current.Load()

	if s == nil {
		ch <- prometheus.MustNewConstMetric(
			c.available, prometheus.GaugeValue, 0,
		)
		return
	}

	ch <- prometheus.MustNewConstMetric(
		c.available, prometheus.GaugeValue, 1,
	)

	values := []int64{
		s.LivePending,
		s.LiveOldestSeconds,
		s.OutboxPending,
		s.OutboxOldestSeconds,
		s.OutboxUnknownAge,
		s.OverdueCandles,
		s.OverdueOldestSeconds,
	}

	for i, value := range values {
		// The true oldest age cannot be determined if any pending
		// revisions predate enqueue timestamp tracking.
		if i == 3 && s.OutboxUnknownAge > 0 {
			continue
		}

		ch <- prometheus.MustNewConstMetric(
			c.metrics[i], prometheus.GaugeValue, float64(value),
		)
	}
}

func (m *Metrics) SetBacklog(sample *BacklogSnapshot) {
	if m == nil {
		return
	}

	if sample == nil {
		m.backlog.current.Store(nil)
		return
	}

	snapshot := *sample
	m.backlog.current.Store(&snapshot)
}
