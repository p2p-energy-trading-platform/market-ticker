//go:build integration

package integration_test

import (
	"context"
	"testing"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"market-ticker-service/internal/store/redis"
)

func TestRedisConnectivity(t *testing.T) {
	ctx := t.Context()
	cache, err := testcontainers.Run(ctx, "redis:7-alpine",
		testcontainers.WithExposedPorts("6379/tcp"),
		testcontainers.WithWaitStrategy(wait.ForLog("Ready to accept connections")))
	if cache != nil {
		t.Cleanup(func() {
			if err := cache.Terminate(context.Background()); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	addr, err := cache.PortEndpoint(ctx, "6379/tcp", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := redis.Probe(ctx, addr); err != nil {
		t.Fatal(err)
	}
}
