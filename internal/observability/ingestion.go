package observability

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type ingestionMetrics struct {
	trades       *prometheus.CounterVec
	quarantine   *prometheus.CounterVec
	offsetErrors prometheus.Counter
	transaction  *prometheus.HistogramVec
}

func newIngestionMetrics(registry *prometheus.Registry) ingestionMetrics {
	m := ingestionMetrics{
		trades: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "ticker_trades_total",
				Help: "Trade processing attempts by durable outcome.",
			},
			[]string{"result"},
		),
		quarantine: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "ticker_quarantine_total",
				Help: "Newly persisted quarantined records by stage.",
			},
			[]string{"stage"},
		),
		offsetErrors: prometheus.NewCounter(
			prometheus.CounterOpts{
				Name: "ticker_offset_errors_total",
				Help: "Failed Kafka offset acknowledgements.",
			},
		),
		transaction: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name: "ticker_transaction_seconds",
				Help: "Duration of trade persistence transactions.",
				Buckets: []float64{
					0.001, 0.005, 0.01, 0.025, 0.05,
					0.1, 0.25, 0.5, 1, 2, 5, 10,
				},
			},
			[]string{"result"},
		),
	}

	registry.MustRegister(
		m.trades,
		m.quarantine,
		m.offsetErrors,
		m.transaction,
	)

	return m
}

func (m *Metrics) ObserveTrade(result string, elapsed time.Duration) {
	if m == nil {
		return
	}

	m.ingestion.trades.WithLabelValues(result).Inc()
	m.ingestion.transaction.WithLabelValues(result).Observe(elapsed.Seconds())
}

func (m *Metrics) ObserveQuarantine(stage string) {
	if m == nil {
		return
	}

	switch stage {
	case "decode", "validation", "identity", "reconciliation":
	default:
		stage = "other"
	}

	m.ingestion.quarantine.WithLabelValues(stage).Inc()
}

func (m *Metrics) ObserveOffsetError() {
	if m != nil {
		m.ingestion.offsetErrors.Inc()
	}
}
