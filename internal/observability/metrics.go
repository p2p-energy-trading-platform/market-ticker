package observability

import (
	"net/http"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type LiveMetrics struct {
	Failures      atomic.Uint64
	Healthy       atomic.Bool
	Pending       atomic.Int64
	OldestSeconds atomic.Int64
}

type Metrics struct {
	delivery  deliveryMetrics
	backlog   *backlogCollector
	candles   candleMetrics
	lag       *lagCollector
	ingestion ingestionMetrics
	Live      LiveMetrics
	registry  *prometheus.Registry
	history   *prometheus.HistogramVec
}

func NewMetrics() *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		history: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name: "ticker_history_seconds",
				Help: "Duration of candle history RPCs in seconds.",
				Buckets: []float64{
					0.001, 0.005, 0.01, 0.025, 0.05,
					0.1, 0.25, 0.5, 1, 2, 5, 10,
				},
			},
			[]string{"code"},
		),
	}

	m.registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(
			collectors.ProcessCollectorOpts{},
		),
		m.history,
		prometheus.NewGaugeFunc(
			prometheus.GaugeOpts{
				Name: "ticker_live_healthy",
				Help: "Whether the live candle publisher is healthy.",
			},
			func() float64 {
				if m.Live.Healthy.Load() {
					return 1
				}
				return 0
			},
		),
	)

	m.ingestion = newIngestionMetrics(m.registry)
	m.candles = newCandleMetrics(m.registry)
	m.lag = newLagCollector("ticker")
	m.registry.MustRegister(m.lag)
	m.backlog = newBacklogCollector()
	m.registry.MustRegister(m.backlog)
	m.delivery = newDeliveryMetrics(m.registry, &m.Live)

	return m
}

func (m *Metrics) ObserveHistory(code string, elapsed time.Duration) {
	m.history.WithLabelValues(code).Observe(elapsed.Seconds())
}

func (m *Metrics) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.Handle("GET /metrics", promhttp.HandlerFor(
		m.registry,
		promhttp.HandlerOpts{},
	))

	return mux
}
