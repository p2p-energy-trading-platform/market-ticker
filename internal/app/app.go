package app

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"time"

	"market-ticker-service/internal/config"
	"market-ticker-service/internal/observability"
	tickergrpc "market-ticker-service/internal/transport/grpc"
)

func Run(ctx context.Context, cfg *config.Config) error {
	rpc, err := net.Listen("tcp", cfg.GRPCAddress)
	if err != nil {
		return err
	}
	health, err := net.Listen("tcp", cfg.HealthAddress)
	if err != nil {
		_ = rpc.Close()
		return err
	}
	metrics, err := net.Listen("tcp", cfg.MetricsAddress)
	if err != nil {
		_ = health.Close()
		_ = rpc.Close()
		return err
	}

	return Serve(ctx, rpc, health, metrics)
}

// Serve takes ownership of the listeners and runs until cancellation or a listener failure.
func Serve(ctx context.Context, rpc, health, metrics net.Listener) error {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	healthServer := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	metricsServer := &http.Server{Handler: observability.MetricsHandler(), ReadHeaderTimeout: 5 * time.Second}
	grpcServer := tickergrpc.NewServer()

	failures := make(chan error, 3)
	go func() { failures <- grpcServer.Serve(rpc) }()
	go func() { failures <- healthServer.Serve(health) }()
	go func() { failures <- metricsServer.Serve(metrics) }()
	slog.Info("ticker listening", "grpc", rpc.Addr(), "health", health.Addr(), "metrics", metrics.Addr())
	var err error
	select {
	case err = <-failures:
	case <-ctx.Done():
	}
	shutdown(grpcServer, healthServer, metricsServer)
	return err
}
