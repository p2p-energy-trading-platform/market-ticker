//go:build integration && performance

package integration_test

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	marketv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/market/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	"market-ticker-service/internal/domain"
	"market-ticker-service/internal/observability"
	tickergrpc "market-ticker-service/internal/transport/grpc"
	"market-ticker-service/internal/transport/grpc/services"
)

func reportLatency(t *testing.T, name string, samples []time.Duration) {
	t.Helper()

	if len(samples) == 0 {
		t.Errorf("%s: no samples", name)
		return
	}

	slices.Sort(samples)

	percentile := func(p int) time.Duration {
		return samples[(p*len(samples)+99)/100-1]
	}

	t.Logf(
		"%s: samples=%d p50=%s p95=%s p99=%s max=%s",
		name,
		len(samples),
		percentile(50),
		percentile(95),
		percentile(99),
		samples[len(samples)-1],
	)
}

func TestMarketTickerStoreLoad(t *testing.T) {
	t.Run("ingestion_only", func(t *testing.T) {
		runStoreLoad(t, 0)
	})

	t.Run("concurrent_history", func(t *testing.T) {
		runStoreLoad(t, 4)
	})
}

func runStoreLoad(t *testing.T, readers int) {
	t.Helper()

	const (
		trades    = 1000
		seedCount = 72
	)

	store := newStore(t, false)

	metrics := observability.NewMetrics()
	store.Metrics = metrics

	ctx, cancel := context.WithTimeout(
		t.Context(), 2*time.Minute,
	)
	defer cancel()

	at := time.Date(
		2026, 12, 20, 10, 15, 0, 0, time.UTC,
	)

	src := domain.Source{Topic: "performance-test"}

	if err := store.CheckPartition(
		ctx, src.Topic, 0, 0, seedCount+trades, -1,
	); err != nil {
		t.Fatal(err)
	}

	// Seed 72 historical windows for every interval.
	for i := range seedCount {
		trade := fill(
			at.AddDate(0, 0, i-seedCount),
			4600,
			100,
		)

		src.Offset = int64(i)

		if err := store.Process(
			ctx, src, &trade, "", "",
		); err != nil {
			t.Fatal(err)
		}
	}

	if err := store.CloseDue(ctx, at); err != nil {
		t.Fatal(err)
	}

	logger := slog.New(
		slog.NewTextHandler(io.Discard, nil),
	)

	server := tickergrpc.New(
		"127.0.0.1:0",
		logger,
		tickergrpc.Services{
			Market:         services.NewMarketHandler(store),
			ObserveHistory: metrics.ObserveHistory,
		},
	)

	listener, err := server.Listen()
	if err != nil {
		t.Fatal(err)
	}

	go func() { _ = server.Serve(listener) }()
	defer server.Stop()

	server.SetReady(true)

	conn, err := grpc.NewClient(
		listener.Addr().String(),
		grpc.WithTransportCredentials(
			insecure.NewCredentials(),
		),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	client := marketv1.NewMarketServiceClient(conn)
	intervals := domain.Intervals()

	query := func(interval domain.Interval) error {
		reply, err := client.ListCandles(
			ctx,
			&marketv1.ListCandlesRequest{
				Interval: string(interval),
				To:       timestamppb.New(at.Add(time.Hour)),
			},
		)

		if err != nil {
			return err
		}

		if len(reply.Candles) != seedCount {
			t.Errorf(
				"%s: expected %d history rows, got %d",
				interval,
				seedCount,
				len(reply.Candles),
			)
		}

		return nil
	}

	// Warm up the connection and queries before measurement.
	for _, interval := range intervals {
		if err := query(interval); err != nil {
			t.Fatal(err)
		}
	}

	// Generate fixtures outside the measured section.
	fixtures := make([]domain.TradeExecution, trades)

	for i := range fixtures {
		fixtures[i] = fill(
			at.Add(time.Duration(i)*time.Millisecond),
			4600+int64(i%20),
			100,
		)
	}

	type readResult struct {
		samples map[domain.Interval][]time.Duration
		err     error
	}

	done := make(chan struct{})
	start := make(chan struct{})
	results := make(chan readResult, readers)

	for r := range readers {
		go func(index int) {
			result := readResult{
				samples: make(
					map[domain.Interval][]time.Duration,
				),
			}

			defer func() { results <- result }()

			<-start

			for {
				select {
				case <-done:
					return
				default:
				}

				interval := intervals[index%len(intervals)]
				index++

				started := time.Now()

				if err := query(interval); err != nil {
					result.err = err
					return
				}

				result.samples[interval] = append(
					result.samples[interval],
					time.Since(started),
				)
			}
		}(r)
	}

	writeSamples := make([]time.Duration, 0, trades)

	started := time.Now()
	close(start)

	var writeErr error

	for i := range fixtures {
		src.Offset = int64(seedCount + i)

		begin := time.Now()

		writeErr = store.Process(
			ctx, src, &fixtures[i], "", "",
		)

		if writeErr != nil {
			break
		}

		writeSamples = append(
			writeSamples, time.Since(begin),
		)
	}

	elapsed := time.Since(started)
	close(done)

	historySamples := make(
		map[domain.Interval][]time.Duration,
	)

	for range readers {
		result := <-results

		if result.err != nil {
			t.Error(result.err)
		}

		for interval, samples := range result.samples {
			historySamples[interval] = append(
				historySamples[interval], samples...,
			)
		}
	}

	if writeErr != nil {
		t.Fatal(writeErr)
	}

	t.Logf(
		"ingestion: trades=%d readers=%d elapsed=%s throughput=%.2f trades/s",
		len(writeSamples),
		readers,
		elapsed,
		float64(len(writeSamples))/elapsed.Seconds(),
	)

	reportLatency(t, "trade commit", writeSamples)

	if readers > 0 {
		for _, interval := range intervals {
			reportLatency(
				t,
				"history "+string(interval),
				historySamples[interval],
			)
		}
	}

	// Verify that performance did not compromise correctness.
	assertCount(t, store, "processed_trades", seedCount+trades)
	assertCount(t, store, "trade_quarantine", 0)

	for _, interval := range intervals {
		rows, err := store.Latest(
			ctx, interval, nil, at.Add(time.Hour), 1,
		)

		if err != nil || len(rows) != 1 {
			t.Fatalf("%s: history error: %v", interval, err)
		}

		candle := rows[0]

		if candle.TradeCount != trades ||
			candle.VolumeWh != trades*100 ||
			candle.Revision != trades {

			t.Fatalf(
				"%s: incorrect final candle: %+v",
				interval,
				candle,
			)
		}
	}

	t.Log("All six candle intervals verified.")
}
