package observability

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type ArchiveMetrics struct {
	age        *archiveAgeCollector
	registry   *prometheus.Registry
	operations *prometheus.CounterVec
	duration   *prometheus.HistogramVec
	lag        *lagCollector
}

func NewArchiveMetrics() *ArchiveMetrics {
	m := &ArchiveMetrics{
		registry: prometheus.NewRegistry(),
		operations: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "archive_operations_total",
				Help: "Archive operation attempts by stage and result.",
			},
			[]string{"stage", "result"},
		),
		duration: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name: "archive_operation_seconds",
				Help: "Duration of archive operations.",
				Buckets: []float64{
					0.001, 0.005, 0.01, 0.05, 0.1,
					0.5, 1, 2, 5, 10, 20, 30,
				},
			},
			[]string{"stage", "result"},
		),
		lag: newLagCollector("archive"),
		age: newArchiveAgeCollector(),
	}

	m.registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(
			collectors.ProcessCollectorOpts{},
		),
		m.operations,
		m.duration,
		m.lag,
		m.age,
	)

	for _, stage := range []string{"fetch", "store", "commit"} {
		for _, result := range []string{"ok", "error"} {
			m.operations.WithLabelValues(stage, result)
			m.duration.WithLabelValues(stage, result)
		}
	}

	return m
}

func (m *ArchiveMetrics) Observe(
	stage string,
	err error,
	elapsed time.Duration,
) {
	if m == nil {
		return
	}

	result := "ok"

	if err != nil {
		result = "error"
	}

	m.operations.WithLabelValues(stage, result).Inc()
	m.duration.WithLabelValues(stage, result).Observe(elapsed.Seconds())
}

func (m *ArchiveMetrics) SetConsumerLag(offsets map[int32]int64) {
	if m != nil {
		m.lag.set(offsets)
	}
}

func (m *ArchiveMetrics) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.Handle("GET /metrics", promhttp.HandlerFor(
		m.registry,
		promhttp.HandlerOpts{},
	))

	return mux
}
