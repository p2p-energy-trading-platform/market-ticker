package app

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"

	"market-ticker-service/internal/config"
	"market-ticker-service/internal/messaging/kafka"
	"market-ticker-service/internal/observability"
	"market-ticker-service/internal/store/postgres"
	"market-ticker-service/internal/store/redis"
	tickergrpc "market-ticker-service/internal/transport/grpc"
	"market-ticker-service/internal/transport/grpc/services"
	"market-ticker-service/internal/worker"
)

func Run(ctx context.Context, cfg *config.Config) error {
	pool, err := pgxpool.New(ctx, cfg.PostgresURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	store := &postgres.Store{Pool: pool, Group: cfg.Kafka.TradeConsumerGroup, VerifiedFrom: cfg.VerifiedFrom}
	startup, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err = store.CheckSchema(startup); err != nil {
		return err
	}
	consumer, err := kafka.NewConsumer(cfg.Kafka)
	if err != nil {
		return err
	}
	defer consumer.CloseAllowingRebalance()

	candleProducer, err := kafka.NewCandleProducer(cfg.Kafka)
	if err != nil {
		return err
	}
	defer candleProducer.Close()

	progress := worker.Progress{Admin: kadm.NewClient(consumer), Topic: cfg.Kafka.TradeExecutedTopic, Group: cfg.Kafka.TradeConsumerGroup}
	if err = progress.Initialize(startup, store); err != nil {
		return err
	}
	cancel()

	telemetry := observability.NewMetrics()
	store.Metrics = telemetry

	server := tickergrpc.New(cfg.GRPCAddress, slog.Default(), tickergrpc.Services{
		Market:         services.NewMarketHandler(store),
		ObserveHistory: telemetry.ObserveHistory,
	})
	rpc, err := server.Listen()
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

	finalizer := worker.Finalizer{Progress: progress, Store: store, Grace: cfg.CandleCloseGrace, Ready: server.SetReady}
	runCtx, stop := context.WithCancel(ctx)
	var workers sync.WaitGroup
	client := redis.NewClient(cfg.RedisAddress)
	defer func() {
		if err := client.Close(); err != nil {
			slog.Warn("close Redis client", "error", err)
		}
	}()
	live := &telemetry.Live
	publisher := worker.LivePublisher{
		Store:   postgres.NewLiveStore(pool),
		Cache:   redis.NewCandleCache(client, cfg.HotCandleCount),
		Depth:   cfg.HotCandleCount,
		Metrics: live,
	}
	outbox := worker.OutboxPublisher{
		Metrics:  telemetry,
		Store:    postgres.NewOutboxStore(pool),
		Producer: candleProducer,
	}
	workers.Go(func() { outbox.Run(runCtx) })
	workers.Go(func() { publisher.Run(runCtx) })
	workers.Go(func() { worker.Consume(runCtx, consumer, store, telemetry) })
	workers.Go(func() { finalizer.Run(runCtx) })
	workers.Go(func() {
		worker.RunBacklogMonitor(
			runCtx, store, cfg.CandleCloseGrace, telemetry,
		)
	})
	workers.Go(func() { worker.RunLagMonitor(runCtx, progress, telemetry) })
	err = Serve(runCtx, rpc, health, metrics, server, telemetry)
	stop()
	workers.Wait()
	return err
}

// Serve takes ownership of the listeners and runs until cancellation or a listener failure.
func Serve(ctx context.Context, rpc, health, metrics net.Listener, grpcServer *tickergrpc.Server, telemetry *observability.Metrics) error {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	healthServer := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	metricsServer := &http.Server{Handler: telemetry.Handler(), ReadHeaderTimeout: 5 * time.Second}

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
	grpcServer.SetReady(false)
	shutdown(grpcServer, healthServer, metricsServer)
	return err
}
