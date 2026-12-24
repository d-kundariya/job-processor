package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/d-kundariya/job-processor/internal/job"
	"github.com/d-kundariya/job-processor/internal/metrics"
	"github.com/d-kundariya/job-processor/internal/queue"
	"github.com/d-kundariya/job-processor/internal/store"
)

// fastConfig keeps the real timing invariants but shrinks them so tests run in milliseconds.
func fastConfig(consumer string) Config {
	return Config{
		Consumer:          consumer,
		Concurrency:       4,
		MaxAttempts:       3,
		MaxDeliveries:     5,
		JobTimeout:        500 * time.Millisecond,
		LeaseTTL:          600 * time.Millisecond,
		VisibilityTimeout: 800 * time.Millisecond,
		PollWait:          50 * time.Millisecond,
		ReclaimInterval:   50 * time.Millisecond,
		PromoteInterval:   10 * time.Millisecond,
		ContendedDelay:    50 * time.Millisecond,
		ShutdownGrace:     time.Second,
		Backoff:           Backoff{Base: 10 * time.Millisecond, Max: 50 * time.Millisecond},
	}
}

type env struct {
	broker *queue.MemoryBroker
	idem   *store.MemoryIdempotency
	status *store.MemoryStatus
	ledger *store.MemoryLedger
}

func newEnv() *env {
	return &env{
		broker: queue.NewMemoryBroker(),
		idem:   store.NewMemoryIdempotency(),
		status: store.NewMemoryStatus(),
		ledger: store.NewMemoryLedger(),
	}
}

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// startPool runs a pool in the background and returns its metrics and a stop func
// that performs a graceful shutdown and waits for Run to return.
func startPool(t *testing.T, cfg Config, b queue.Broker, idem store.Idempotency, st store.Status, reg Registry) (*metrics.Metrics, func()) {
	t.Helper()
	m := metrics.New(prometheus.NewRegistry())
	p, err := New(cfg, b, idem, st, reg, m, quietLogger())
	if err != nil {
		t.Fatalf("new pool: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = p.Run(ctx); close(done) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Errorf("pool did not stop")
			}
		})
	}
	t.Cleanup(stop)
	return m, stop
}

func enqueue(t *testing.T, b queue.Broker, typ string, payload any, key string) *job.Job {
	t.Helper()
	raw, _ := json.Marshal(payload)
	j := job.New(typ, raw, key)
	if err := b.Enqueue(context.Background(), j); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	return j
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for: %s", timeout, what)
}

func statusOf(e *env, id string) job.Status {
	rec, err := e.status.Get(context.Background(), id)
	if err != nil {
		return ""
	}
	return rec.Status
}

func stats(t *testing.T, b queue.Broker) queue.Stats {
	t.Helper()
	s, err := b.Stats(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func value(m prometheus.Metric) float64 {
	var d dto.Metric
	_ = m.Write(&d)
	switch {
	case d.Counter != nil:
		return d.Counter.GetValue()
	case d.Gauge != nil:
		return d.Gauge.GetValue()
	}
	return 0
}

// ---- crash simulation -------------------------------------------------------

var errProcessDead = errors.New("process is dead")

// severableBroker models the network view of a process: once severed (SIGKILL),
// every call fails, so the "dead" worker cannot ack, retry or release anything.
type severableBroker struct {
	queue.Broker
	dead atomic.Bool
}

func (s *severableBroker) Dequeue(ctx context.Context, c string, w time.Duration) (*queue.Delivery, error) {
	if s.dead.Load() {
		return nil, errProcessDead
	}
	return s.Broker.Dequeue(ctx, c, w)
}
func (s *severableBroker) Reclaim(ctx context.Context, c string, idle time.Duration, n int) ([]*queue.Delivery, error) {
	if s.dead.Load() {
		return nil, errProcessDead
	}
	return s.Broker.Reclaim(ctx, c, idle, n)
}
func (s *severableBroker) Ack(ctx context.Context, d *queue.Delivery) error {
	if s.dead.Load() {
		return errProcessDead
	}
	return s.Broker.Ack(ctx, d)
}
func (s *severableBroker) Retry(ctx context.Context, d *queue.Delivery, delay time.Duration) error {
	if s.dead.Load() {
		return errProcessDead
	}
	return s.Broker.Retry(ctx, d, delay)
}
func (s *severableBroker) DeadLetter(ctx context.Context, d *queue.Delivery, r string) error {
	if s.dead.Load() {
		return errProcessDead
	}
	return s.Broker.DeadLetter(ctx, d, r)
}
func (s *severableBroker) PromoteDelayed(ctx context.Context, now time.Time) (int, error) {
	if s.dead.Load() {
		return 0, errProcessDead
	}
	return s.Broker.PromoteDelayed(ctx, now)
}

type severableIdem struct {
	store.Idempotency
	dead *atomic.Bool
}

func (s severableIdem) Begin(ctx context.Context, k, o string, ttl time.Duration) (store.BeginResult, error) {
	if s.dead.Load() {
		return store.InProgress, errProcessDead
	}
	return s.Idempotency.Begin(ctx, k, o, ttl)
}
func (s severableIdem) Complete(ctx context.Context, k string) error {
	if s.dead.Load() {
		return errProcessDead
	}
	return s.Idempotency.Complete(ctx, k)
}
func (s severableIdem) Release(ctx context.Context, k, o string) error {
	if s.dead.Load() {
		return errProcessDead
	}
	return s.Idempotency.Release(ctx, k, o)
}
