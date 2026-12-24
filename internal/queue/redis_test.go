//go:build integration

package queue

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// Run with: REDIS_ADDR=localhost:6379 go test -tags integration ./internal/queue/
func TestRedisBrokerContract(t *testing.T) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Skipf("redis not reachable at %s: %v", addr, err)
	}
	t.Cleanup(func() { rdb.Close() })

	runBrokerContract(t, func(t *testing.T) Broker {
		prefix := fmt.Sprintf("test:%d:", time.Now().UnixNano())
		b, err := NewRedisBroker(context.Background(), rdb, prefix, "g")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			keys, _ := rdb.Keys(context.Background(), prefix+"*").Result()
			if len(keys) > 0 {
				rdb.Del(context.Background(), keys...)
			}
		})
		return b
	})
}
