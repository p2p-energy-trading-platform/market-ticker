package observability

import "github.com/prometheus/client_golang/prometheus"

type deliveryMetrics struct {
	outbox *prometheus.CounterVec
}

func newDeliveryMetrics(
	registry *prometheus.Registry,
	live *LiveMetrics,
) deliveryMetrics {
	m := deliveryMetrics{
		outbox: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "ticker_outbox_operations_total",
				Help: "Outbox operation attempts by stage and result.",
			},
			[]string{"stage", "result"},
		),
	}

	registry.MustRegister(
		m.outbox,
		prometheus.NewCounterFunc(
			prometheus.CounterOpts{
				Name: "ticker_live_session_failures_total",
				Help: "Live candle publisher session interruptions.",
			},
			func() float64 {
				return float64(live.Failures.Load())
			},
		),
	)

	for _, stage := range []string{
		"read", "publish", "retry", "acknowledge",
	} {
		for _, result := range []string{"ok", "error"} {
			m.outbox.WithLabelValues(stage, result)
		}
	}

	return m
}

func (m *Metrics) ObserveOutbox(stage string, err error) {
	if m == nil {
		return
	}

	result := "ok"

	if err != nil {
		result = "error"
	}

	m.delivery.outbox.WithLabelValues(stage, result).Inc()
}
