package observability

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"market-ticker-service/internal/domain"
)

type candleMetrics struct {
	closed      *prometheus.CounterVec
	closeDelay  *prometheus.HistogramVec
	corrections *prometheus.CounterVec
}

func newCandleMetrics(registry *prometheus.Registry) candleMetrics {
	m := candleMetrics{
		closed: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "ticker_candles_closed_total",
				Help: "Successfully finalized candles.",
			},
			[]string{"interval"},
		),
		closeDelay: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name: "ticker_close_delay_seconds",
				Help: "Delay between candle close time and successful finalization.",
				Buckets: []float64{
					0.1, 0.5, 1, 2, 5, 10, 15, 30,
					60, 120, 300, 600, 1800, 3600, 86400,
				},
			},
			[]string{"interval"},
		),
		corrections: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "ticker_corrections_total",
				Help: "Successfully committed late corrections to closed candles.",
			},
			[]string{"interval"},
		),
	}

	registry.MustRegister(m.closed, m.closeDelay, m.corrections)

	for _, interval := range domain.Intervals() {
		m.closed.WithLabelValues(string(interval))
		m.closeDelay.WithLabelValues(string(interval))
		m.corrections.WithLabelValues(string(interval))
	}

	return m
}

func (m *Metrics) ObserveCandleClosed(
	interval domain.Interval,
	delay time.Duration,
) {
	if m == nil {
		return
	}

	m.candles.closed.WithLabelValues(string(interval)).Inc()
	m.candles.closeDelay.WithLabelValues(string(interval)).
		Observe(max(0, delay.Seconds()))
}

func (m *Metrics) ObserveCorrection(interval domain.Interval) {
	if m == nil {
		return
	}

	m.candles.corrections.WithLabelValues(string(interval)).Inc()
}
