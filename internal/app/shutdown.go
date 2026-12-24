package app

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"google.golang.org/grpc"
)

func shutdown(rpc *grpc.Server, servers ...*http.Server) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() { rpc.GracefulStop(); close(done) }()
	for _, server := range servers {
		if err := server.Shutdown(ctx); err != nil {
			slog.Warn("forcing HTTP shutdown", "error", err)
			_ = server.Close()
		}
	}
	select {
	case <-done:
	case <-ctx.Done():
		rpc.Stop()
	}
}
