// Package config loads settings from environment variables (12-factor style).
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/d-kundariya/job-processor/internal/worker"
)

// Common holds settings shared by the API and worker binaries.
type Common struct {
	RedisAddr     string
	RedisPassword string
	RedisDB       int
	KeyPrefix     string
	Group         string
	LogLevel      string
}

func LoadCommon() Common {
	return Common{
		RedisAddr:     str("REDIS_ADDR", "localhost:6379"),
		RedisPassword: str("REDIS_PASSWORD", ""),
		RedisDB:       num("REDIS_DB", 0),
		KeyPrefix:     str("KEY_PREFIX", "jp:"),
		Group:         str("CONSUMER_GROUP", "workers"),
		LogLevel:      str("LOG_LEVEL", "info"),
	}
}

// LoadWorker reads worker settings, starting from worker.DefaultConfig.
func LoadWorker() (worker.Config, string, error) {
	host, _ := os.Hostname()
	c := worker.DefaultConfig(str("WORKER_ID", fmt.Sprintf("%s-%d", host, os.Getpid())))
	c.Concurrency = num("WORKER_CONCURRENCY", c.Concurrency)
	c.MaxAttempts = num("MAX_ATTEMPTS", c.MaxAttempts)
	c.MaxDeliveries = num("MAX_DELIVERIES", c.MaxDeliveries)
	c.JobTimeout = dur("JOB_TIMEOUT", c.JobTimeout)
	c.LeaseTTL = dur("LEASE_TTL", c.LeaseTTL)
	c.VisibilityTimeout = dur("VISIBILITY_TIMEOUT", c.VisibilityTimeout)
	c.PollWait = dur("POLL_WAIT", c.PollWait)
	c.ReclaimInterval = dur("RECLAIM_INTERVAL", c.ReclaimInterval)
	c.PromoteInterval = dur("PROMOTE_INTERVAL", c.PromoteInterval)
	c.ContendedDelay = dur("CONTENDED_DELAY", c.ContendedDelay)
	c.ShutdownGrace = dur("SHUTDOWN_GRACE", c.ShutdownGrace)
	c.Backoff.Base = dur("BACKOFF_BASE", c.Backoff.Base)
	c.Backoff.Max = dur("BACKOFF_MAX", c.Backoff.Max)
	metricsAddr := str("METRICS_ADDR", ":9102")
	return c, metricsAddr, c.Validate()
}

func str(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func num(k string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return v
	}
	return def
}

func dur(k string, def time.Duration) time.Duration {
	if v, err := time.ParseDuration(os.Getenv(k)); err == nil {
		return v
	}
	return def
}
