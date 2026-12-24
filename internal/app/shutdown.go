package app

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	tickergrpc "market-ticker-service/internal/transport/grpc"
)

func shutdown(rpc *tickergrpc.Server, servers ...*http.Server) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() { rpc.Stop(); close(done) }()
	for _, server := range servers {
		if err := server.Shutdown(ctx); err != nil {
			slog.Warn("forcing HTTP shutdown", "error", err)
			_ = server.Close()
		}
	}
	<-done
}
