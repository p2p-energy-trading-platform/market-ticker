package observability

import (
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"
)

type LiveMetrics struct {
	Healthy       atomic.Bool
	Pending       atomic.Int64
	OldestSeconds atomic.Int64
}

func MetricsHandler(live *LiveMetrics) http.Handler {
	started := time.Now().Unix()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		healthy := 0
		if live.Healthy.Load() {
			healthy = 1
		}
		if _, err := fmt.Fprintf(w, `# TYPE process_start_time_seconds gauge
process_start_time_seconds %d
# TYPE ticker_live_healthy gauge
ticker_live_healthy %d
# TYPE ticker_live_pending gauge
ticker_live_pending %d
# TYPE ticker_live_pending_oldest_seconds gauge
ticker_live_pending_oldest_seconds %d
`, started, healthy, live.Pending.Load(), live.OldestSeconds.Load()); err != nil {
			slog.Debug("failed to write metrics response", "error", err)
		}
	})
	return mux
}
