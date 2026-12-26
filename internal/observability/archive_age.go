package observability

import (
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type archiveAgeCollector struct {
	age       atomic.Pointer[time.Duration]
	available *prometheus.Desc
	oldest    *prometheus.Desc
}

func newArchiveAgeCollector() *archiveAgeCollector {
	return &archiveAgeCollector{
		available: prometheus.NewDesc(
			"archive_backlog_age_available",
			"Whether archive backlog age could be measured.",
			nil, nil,
		),
		oldest: prometheus.NewDesc(
			"archive_backlog_oldest_seconds",
			"Age of the oldest pending archive partition-head record.",
			nil, nil,
		),
	}
}

func (c *archiveAgeCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.available
	ch <- c.oldest
}

func (c *archiveAgeCollector) Collect(ch chan<- prometheus.Metric) {
	age := c.age.Load()

	if age == nil {
		ch <- prometheus.MustNewConstMetric(
			c.available, prometheus.GaugeValue, 0,
		)
		return
	}

	ch <- prometheus.MustNewConstMetric(
		c.available, prometheus.GaugeValue, 1,
	)

	ch <- prometheus.MustNewConstMetric(
		c.oldest, prometheus.GaugeValue, age.Seconds(),
	)
}

func (m *ArchiveMetrics) SetBacklogAge(age *time.Duration) {
	if m == nil {
		return
	}

	if age == nil {
		m.age.age.Store(nil)
		return
	}

	snapshot := *age
	m.age.age.Store(&snapshot)
}
