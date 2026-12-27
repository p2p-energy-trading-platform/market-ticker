package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"market-ticker-service/internal/archive"
	"market-ticker-service/internal/config"
	"market-ticker-service/internal/messaging/kafka"
	"market-ticker-service/internal/observability"
)

func main() {
	cfg, err := config.LoadArchive()
	if err != nil {
		slog.Error("invalid archive configuration", "error", err)
		os.Exit(1)
	}

	log := observability.SetupLogger(
		"market-candle-archive",
		cfg.ServiceEnv,
		cfg.LogLevel,
	)

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	objects, err := archive.NewMinIOStore(
		cfg.Endpoint, cfg.AccessKey, cfg.SecretKey, cfg.Bucket, cfg.Secure,
	)
	if err != nil {
		log.Error("archive storage initialization failed", "error", err)
		os.Exit(1)
	}

	sink := archive.NewArchive(objects)

	if len(os.Args) > 1 && (len(os.Args) != 2 || os.Args[1] != "run") {
		if err := runArchiveCommand(ctx, sink, os.Args[1:]); err != nil {
			log.Error("archive command failed", "error", err)
			os.Exit(1)
		}
		return
	}

	client, err := kafka.NewArchiveConsumer(cfg.Kafka, cfg.ConsumerGroup)
	if err != nil {
		log.Error("archive consumer initialization failed", "error", err)
		os.Exit(1)
	}
	defer client.CloseAllowingRebalance()

	log.Info("starting market candle archive",
		"topic", cfg.Kafka.CandleTopic,
		"group", cfg.ConsumerGroup,
		"bucket", cfg.Bucket,
	)

	if err := runArchive(ctx, cfg, client, sink); err != nil {
		log.Error("archive service failed", "error", err)
		client.CloseAllowingRebalance()
		os.Exit(1)
	}
}
