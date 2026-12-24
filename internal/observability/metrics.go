package observability

import (
	"fmt"
	"net/http"
	"time"
)

func MetricsHandler() http.Handler {
	started := time.Now().Unix()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintf(w, "# TYPE process_start_time_seconds gauge\nprocess_start_time_seconds %d\n", started)
	})
	return mux
}
