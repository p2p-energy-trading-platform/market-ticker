package redis

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// Probe verifies cache connectivity independently of durable ingestion.
func Probe(ctx context.Context, address string) error {
	client := redis.NewClient(&redis.Options{Addr: address, ContextTimeoutEnabled: true})
	defer func() { _ = client.Close() }()
	check, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	return client.Ping(check).Err()
}
