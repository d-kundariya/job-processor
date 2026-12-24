package worker

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/d-kundariya/job-processor/internal/job"
	"github.com/d-kundariya/job-processor/internal/metrics"
	"github.com/d-kundariya/job-processor/internal/queue"
)

func TestJobSucceeds(t *testing.T) {
	e := newEnv()
	m, _ := startPool(t, fastConfig("w1"), e.broker, e.idem, e.status, DefaultRegistry(e.ledger))

	j := enqueue(t, e.broker, "payment.capture", PaymentPayload{Amount: 250}, "order-1")

	waitFor(t, 2*time.Second, "job succeeded", func() bool { return statusOf(e, j.ID) == job.StatusSucceeded })
	count, sum, _ := e.ledger.Totals(context.Background())
	if count != 1 || sum != 250 {
		t.Fatalf("ledger = (%d, %d), want (1, 250)", count, sum)
	}
	if s := stats(t, e.broker); s != (queue.Stats{}) {
		t.Fatalf("queue not empty: %+v", s)
	}
	if v := value(m.Processed.WithLabelValues("payment.capture", metrics.OutcomeSuccess)); v != 1 {
		t.Fatalf("success counter = %v, want 1", v)
	}
}

func TestTransientFailuresAreRetriedWithBackoff(t *testing.T) {
	e := newEnv()
	m, _ := startPool(t, fastConfig("w1"), e.broker, e.idem, e.status, DefaultRegistry(e.ledger))

	j := enqueue(t, e.broker, "demo", DemoPayload{FailTimes: 2}, "")

	waitFor(t, 3*time.Second, "job succeeded after retries", func() bool { return statusOf(e, j.ID) == job.StatusSucceeded })
	rec, _ := e.status.Get(context.Background(), j.ID)
	if rec.Attempt != 2 {
		t.Fatalf("attempt = %d, want 2 failed attempts before success", rec.Attempt)
	}
	if v := value(m.Processed.WithLabelValues("demo", metrics.OutcomeRetry)); v != 2 {
		t.Fatalf("retry counter = %v, want 2", v)
	}
	if v := value(m.Promoted); v < 2 {
		t.Fatalf("promoted counter = %v, want >= 2", v)
	}
}

func TestExhaustedRetriesGoToDLQ(t *testing.T) {
	e := newEnv()
	m, _ := startPool(t, fastConfig("w1"), e.broker, e.idem, e.status, DefaultRegistry(e.ledger))

	j := enqueue(t, e.broker, "demo", DemoPayload{FailTimes: 100}, "")

	waitFor(t, 3*time.Second, "job dead-lettered", func() bool { return statusOf(e, j.ID) == job.StatusDead })
	dead, _ := e.broker.ListDead(context.Background(), 10)
	if len(dead) != 1 || dead[0].Job.ID != j.ID {
		t.Fatalf("dlq = %+v, want exactly job %s", dead, j.ID)
	}
	if dead[0].Job.Attempt != 3 {
		t.Fatalf("attempts = %d, want MaxAttempts (3)", dead[0].Job.Attempt)
	}
	if !strings.Contains(dead[0].Reason, "failed after 3 attempt") {
		t.Fatalf("unexpected reason %q", dead[0].Reason)
	}
	if v := value(m.Processed.WithLabelValues("demo", metrics.OutcomeDead)); v != 1 {
		t.Fatalf("dead counter = %v, want 1", v)
	}
}

func TestPerJobMaxAttemptsOverride(t *testing.T) {
	e := newEnv()
	startPool(t, fastConfig("w1"), e.broker, e.idem, e.status, DefaultRegistry(e.ledger))

	j := job.New("demo", []byte(`{"fail_times":100}`), "")
	j.MaxAttempts = 1
	if err := e.broker.Enqueue(context.Background(), j); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, "job dead-lettered", func() bool { return statusOf(e, j.ID) == job.StatusDead })
	dead, _ := e.broker.ListDead(context.Background(), 1)
	if dead[0].Job.Attempt != 1 {
		t.Fatalf("attempts = %d, want 1", dead[0].Job.Attempt)
	}
}

func TestPermanentErrorSkipsRetries(t *testing.T) {
	e := newEnv()
	m, _ := startPool(t, fastConfig("w1"), e.broker, e.idem, e.status, DefaultRegistry(e.ledger))

	j := enqueue(t, e.broker, "payment.capture", PaymentPayload{Amount: -5}, "")

	waitFor(t, 2*time.Second, "job dead-lettered", func() bool { return statusOf(e, j.ID) == job.StatusDead })
	if v := value(m.Processed.WithLabelValues("payment.capture", metrics.OutcomeRetry)); v != 0 {
		t.Fatalf("permanent error was retried %v times", v)
	}
}

func TestUnknownJobTypeIsDeadLettered(t *testing.T) {
	e := newEnv()
	startPool(t, fastConfig("w1"), e.broker, e.idem, e.status, DefaultRegistry(e.ledger))
	j := enqueue(t, e.broker, "does.not.exist", map[string]any{}, "")
	waitFor(t, 2*time.Second, "job dead-lettered", func() bool { return statusOf(e, j.ID) == job.StatusDead })
}

func TestPanicIsRecoveredAndWorkerKeepsRunning(t *testing.T) {
	e := newEnv()
	startPool(t, fastConfig("w1"), e.broker, e.idem, e.status, DefaultRegistry(e.ledger))

	bad := enqueue(t, e.broker, "demo", DemoPayload{Panic: true}, "")
	waitFor(t, 3*time.Second, "panicking job dead-lettered", func() bool { return statusOf(e, bad.ID) == job.StatusDead })

	good := enqueue(t, e.broker, "demo", DemoPayload{}, "")
	waitFor(t, 2*time.Second, "next job still processed", func() bool { return statusOf(e, good.ID) == job.StatusSucceeded })
}

func TestHandlerTimeoutCountsAsFailedAttempt(t *testing.T) {
	e := newEnv()
	cfg := fastConfig("w1")
	cfg.MaxAttempts = 1
	startPool(t, cfg, e.broker, e.idem, e.status, DefaultRegistry(e.ledger))

	j := enqueue(t, e.broker, "demo", DemoPayload{SleepMS: 5000}, "")
	waitFor(t, 3*time.Second, "timed-out job dead-lettered", func() bool { return statusOf(e, j.ID) == job.StatusDead })
	dead, _ := e.broker.ListDead(context.Background(), 1)
	if !strings.Contains(dead[0].Reason, "deadline exceeded") {
		t.Fatalf("reason = %q, want deadline exceeded", dead[0].Reason)
	}
}

func TestDuplicateIdempotencyKeyIsProcessedOnce(t *testing.T) {
	e := newEnv()
	startPool(t, fastConfig("w1"), e.broker, e.idem, e.status, DefaultRegistry(e.ledger))

	// Producer retried its HTTP call: two different messages, same business key.
	for i := 0; i < 5; i++ {
		enqueue(t, e.broker, "payment.capture", PaymentPayload{Amount: 100, SleepMS: 20}, "invoice-42")
	}

	waitFor(t, 3*time.Second, "all copies settled", func() bool {
		s := stats(t, e.broker)
		return s.Ready == 0 && s.Pending == 0 && s.Delayed == 0
	})
	count, sum, _ := e.ledger.Totals(context.Background())
	if count != 1 || sum != 100 {
		t.Fatalf("ledger = (%d, %d), want charged exactly once (1, 100)", count, sum)
	}
}

func TestGracefulShutdownLetsInFlightJobFinish(t *testing.T) {
	e := newEnv()
	_, stop := startPool(t, fastConfig("w1"), e.broker, e.idem, e.status, DefaultRegistry(e.ledger))

	j := enqueue(t, e.broker, "demo", DemoPayload{SleepMS: 200}, "")
	waitFor(t, time.Second, "job started", func() bool { return statusOf(e, j.ID) == job.StatusProcessing })
	stop() // SIGTERM equivalent

	if got := statusOf(e, j.ID); got != job.StatusSucceeded {
		t.Fatalf("status after graceful shutdown = %s, want succeeded", got)
	}
}

func TestShutdownGraceExceededRequeuesWithoutBurningAttempt(t *testing.T) {
	e := newEnv()
	cfg := fastConfig("w1")
	cfg.JobTimeout, cfg.LeaseTTL, cfg.VisibilityTimeout = 5*time.Second, 6*time.Second, 7*time.Second
	cfg.ShutdownGrace = 50 * time.Millisecond
	m, stop := startPool(t, cfg, e.broker, e.idem, e.status, DefaultRegistry(e.ledger))

	j := enqueue(t, e.broker, "demo", DemoPayload{SleepMS: 3000}, "")
	waitFor(t, time.Second, "job started", func() bool { return statusOf(e, j.ID) == job.StatusProcessing })
	stop()

	s := stats(t, e.broker)
	if s.Ready+s.Delayed != 1 || s.Pending != 0 {
		t.Fatalf("job not re-queued: %+v", s)
	}
	if v := value(m.Processed.WithLabelValues("demo", metrics.OutcomeInterrupted)); v != 1 {
		t.Fatalf("interrupted counter = %v, want 1", v)
	}
	// Restart: the job runs again with its attempt counter untouched.
	e.broker.PromoteDelayed(context.Background(), time.Now())
	d, err := e.broker.Dequeue(context.Background(), "w2", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if d.Job.Attempt != 0 {
		t.Fatalf("attempt = %d, want 0 (shutdown must not count as failure)", d.Job.Attempt)
	}
}

func TestPoisonMessageExceedingMaxDeliveriesIsDeadLettered(t *testing.T) {
	e := newEnv()
	cfg := fastConfig("w1")
	m := metrics.New(prometheus.NewRegistry())
	p, err := New(cfg, e.broker, e.idem, e.status, DefaultRegistry(e.ledger), m, quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	j := enqueue(t, e.broker, "demo", DemoPayload{}, "")
	d, _ := e.broker.Dequeue(context.Background(), "w1", time.Second)
	d.DeliveryCount = cfg.MaxDeliveries + 1 // it has already crashed MaxDeliveries workers

	p.process(context.Background(), d)

	if statusOf(e, j.ID) != job.StatusDead {
		t.Fatalf("poison message not dead-lettered")
	}
	dead, _ := e.broker.ListDead(context.Background(), 1)
	if !strings.Contains(dead[0].Reason, "deliveries") {
		t.Fatalf("reason = %q", dead[0].Reason)
	}
}

func TestDLQReplayReprocessesJob(t *testing.T) {
	e := newEnv()
	startPool(t, fastConfig("w1"), e.broker, e.idem, e.status, DefaultRegistry(e.ledger))

	// The job fails once and has only one attempt, so it is dead-lettered.
	j := job.New("demo", []byte(`{"fail_times":1}`), "")
	j.MaxAttempts = 1
	_ = e.broker.Enqueue(context.Background(), j)
	waitFor(t, 2*time.Second, "dead", func() bool { return statusOf(e, j.ID) == job.StatusDead })

	replayed, err := e.broker.Replay(context.Background(), j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if replayed.Attempt != 0 {
		t.Fatalf("replay must reset attempts, got %d", replayed.Attempt)
	}
	if _, err := e.broker.Replay(context.Background(), j.ID); err != queue.ErrNotFound {
		t.Fatalf("second replay err = %v, want ErrNotFound", err)
	}
	// The replayed job is delivered to a worker again (and settles).
	waitFor(t, 2*time.Second, "replayed job settled", func() bool {
		s := stats(t, e.broker)
		return s.Ready == 0 && s.Pending == 0 && s.Delayed == 0
	})
}

func TestConfigValidateEnforcesTimingInvariants(t *testing.T) {
	c := fastConfig("w1")
	c.VisibilityTimeout = c.LeaseTTL
	if err := c.Validate(); err == nil {
		t.Fatal("visibility timeout <= lease ttl must be rejected")
	}
	c = fastConfig("w1")
	c.LeaseTTL = c.JobTimeout / 2
	if err := c.Validate(); err == nil {
		t.Fatal("lease ttl < job timeout must be rejected")
	}
}
