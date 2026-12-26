package observability

import (
	"maps"
	"strconv"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
)

type lagSnapshot struct {
	offsets map[int32]int64
}

type lagCollector struct {
	current   atomic.Pointer[lagSnapshot]
	lag       *prometheus.Desc
	available *prometheus.Desc
}

func newLagCollector(prefix string) *lagCollector {
	return &lagCollector{
		lag: prometheus.NewDesc(
			prefix+"_consumer_lag",
			"Consumer lag measured in Kafka offsets.",
			[]string{"partition"},
			nil,
		),
		available: prometheus.NewDesc(
			prefix+"_consumer_lag_available",
			"Whether consumer lag could be measured successfully.",
			nil,
			nil,
		),
	}
}

func (c *lagCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.lag
	ch <- c.available
}

func (c *lagCollector) Collect(ch chan<- prometheus.Metric) {
	snapshot := c.current.Load()

	if snapshot == nil {
		ch <- prometheus.MustNewConstMetric(
			c.available, prometheus.GaugeValue, 0,
		)
		return
	}

	ch <- prometheus.MustNewConstMetric(
		c.available, prometheus.GaugeValue, 1,
	)

	for partition, lag := range snapshot.offsets {
		ch <- prometheus.MustNewConstMetric(
			c.lag,
			prometheus.GaugeValue,
			float64(lag),
			strconv.FormatInt(int64(partition), 10),
		)
	}
}

func (c *lagCollector) set(offsets map[int32]int64) {
	if len(offsets) == 0 {
		c.current.Store(nil)
		return
	}

	c.current.Store(&lagSnapshot{
		offsets: maps.Clone(offsets),
	})
}

func (m *Metrics) SetConsumerLag(offsets map[int32]int64) {
	if m != nil {
		m.lag.set(offsets)
	}
}
