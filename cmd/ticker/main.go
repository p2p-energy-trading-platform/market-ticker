package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"market-ticker-service/internal/app"
	"market-ticker-service/internal/config"
	"market-ticker-service/internal/observability"
)

var (
	version = "dev"
	commit  = "unknown"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	log := observability.SetupLogger(cfg.ServiceName, cfg.ServiceEnv, cfg.LogLevel)
	log.Info("starting ticker", "version", version, "commit", commit)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := app.Run(ctx, cfg); err != nil {
		log.Error("ticker stopped", "error", err)
		os.Exit(1)
	}
}
