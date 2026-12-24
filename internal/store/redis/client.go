package redis

import (
	"time"

	"github.com/redis/go-redis/v9"
)

// NewClient connects lazily so Redis availability never gates ticker startup.
func NewClient(address string) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:                  address,
		ContextTimeoutEnabled: true,
		DialTimeout:           2 * time.Second,
		ReadTimeout:           2 * time.Second,
		WriteTimeout:          2 * time.Second,
		// The publisher retries from committed state after an ambiguous write.
		MaxRetries: -1,
	})
}
