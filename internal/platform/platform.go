// Package platform holds process bootstrap helpers shared by the binaries.
package platform

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/d-kundariya/job-processor/internal/config"
)

// Logger returns a JSON slog logger at the configured level.
func Logger(level, service string) *slog.Logger {
	var l slog.Level
	switch strings.ToLower(level) {
	case "debug":
		l = slog.LevelDebug
	case "warn":
		l = slog.LevelWarn
	case "error":
		l = slog.LevelError
	default:
		l = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: l})).With("service", service)
}

// Redis connects and pings with retries so containers can start in any order.
func Redis(ctx context.Context, c config.Common, log *slog.Logger) (*redis.Client, error) {
	rdb := redis.NewClient(&redis.Options{
		Addr:         c.RedisAddr,
		Password:     c.RedisPassword,
		DB:           c.RedisDB,
		ReadTimeout:  10 * time.Second, // must exceed the XREADGROUP block window
		WriteTimeout: 3 * time.Second,
	})
	var err error
	for i := 0; i < 20; i++ {
		if err = rdb.Ping(ctx).Err(); err == nil {
			return rdb, nil
		}
		log.Warn("waiting for redis", "addr", c.RedisAddr, "err", err)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	return nil, fmt.Errorf("redis unreachable at %s: %w", c.RedisAddr, err)
}
