package integration_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"market-ticker-service/internal/app"
	"market-ticker-service/internal/observability"
	tickergrpc "market-ticker-service/internal/transport/grpc"
)

func listen(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}

func TestTickerLifecycle(t *testing.T) {
	rpc, health, metrics := listen(t), listen(t), listen(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- app.Serve(ctx, rpc, health, metrics, tickergrpc.New("", nil, tickergrpc.Services{}), &observability.LiveMetrics{})
	}()

	client := http.Client{Timeout: 3 * time.Second}
	for endpoint, want := range map[string]string{
		health.Addr().String() + "/healthz":  "",
		metrics.Addr().String() + "/metrics": "process_start_time_seconds ",
	} {
		resp, err := client.Get("http://" + endpoint)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		if closeErr := resp.Body.Close(); closeErr != nil {
			t.Errorf("close %s response: %v", endpoint, closeErr)
		}
		if err != nil || resp.StatusCode != http.StatusOK || !strings.Contains(string(body), want) {
			t.Fatalf("%s: %s %q (%v)", endpoint, resp.Status, body, err)
		}
	}

	conn, err := grpc.NewClient(rpc.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close gRPC connection: %v", err)
		}
	})
	checkCtx, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	reply, err := healthpb.NewHealthClient(conn).Check(checkCtx, &healthpb.HealthCheckRequest{})
	if err != nil || reply.GetStatus() != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("readiness = %v, %v", reply, err)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("shutdown timed out")
	}
}
