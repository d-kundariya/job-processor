package worker

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d-kundariya/job-processor/internal/job"
	"github.com/d-kundariya/job-processor/internal/metrics"
)

// These tests kill a worker in the middle of a job and check that another worker
// recovers it and that the side effect happens exactly once.
//
// "Killing" worker A means: its handler never returns (frozen/killed process) and
// every call it makes to the broker or idempotency store fails from that moment on,
// so it can't ack, retry or release anything. That is what a SIGKILL looks like
// to the rest of the system. test/integration has the same scenario with a real
// SIGKILL against Redis.

func TestWorkerKilledBeforeSideEffect_JobIsReclaimedAndCompletedOnce(t *testing.T) {
	runCrashScenario(t, false)
}

func TestWorkerKilledAfterSideEffectBeforeAck_NoDoubleCharge(t *testing.T) {
	runCrashScenario(t, true)
}

func runCrashScenario(t *testing.T, applyBeforeCrash bool) {
	e := newEnv()
	started := make(chan struct{})
	frozen := make(chan struct{})
	t.Cleanup(func() { close(frozen) })

	// Worker A: picks the job up and then "dies" mid-job.
	brokerA := &severableBroker{Broker: e.broker}
	idemA := severableIdem{Idempotency: e.idem, dead: &brokerA.dead}
	var startedOnce atomic.Bool
	regA := Registry{"payment.capture": func(ctx context.Context, j *job.Job) error {
		if applyBeforeCrash {
			var p PaymentPayload
			_ = json.Unmarshal(j.Payload, &p)
			_, _ = e.ledger.Apply(ctx, j.IdempotencyKey, p.Amount) // money moved...
		}
		if startedOnce.CompareAndSwap(false, true) {
			close(started)
		}
		// ...and the process dies before it can ack.
		select {
		case <-frozen:
		case <-ctx.Done():
		}
		return ctx.Err()
	}}
	_, stopA := startPool(t, fastConfig("worker-a"), brokerA, idemA, e.status, regA)

	j := enqueue(t, e.broker, "payment.capture", PaymentPayload{Amount: 700}, "order-crash-1")

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("worker A never started the job")
	}

	// SIGKILL worker A.
	brokerA.dead.Store(true)
	go stopA() // returns only after the grace period; nothing it does reaches the broker now
	killedAt := time.Now()

	if s := stats(t, e.broker); s.Pending != 1 {
		t.Fatalf("job should be stuck pending on the dead consumer, stats=%+v", s)
	}

	// Worker B: healthy, real handler.
	mB, _ := startPool(t, fastConfig("worker-b"), e.broker, e.idem, e.status, DefaultRegistry(e.ledger))

	waitFor(t, 5*time.Second, "job recovered by worker B", func() bool {
		return statusOf(e, j.ID) == job.StatusSucceeded
	})
	recoveredIn := time.Since(killedAt)

	count, sum, _ := e.ledger.Totals(context.Background())
	if count != 1 || sum != 700 {
		t.Fatalf("ledger = (%d, %d), want exactly one charge of 700", count, sum)
	}
	if s := stats(t, e.broker); s.Pending != 0 || s.Ready != 0 || s.Delayed != 0 || s.Dead != 0 {
		t.Fatalf("queue not clean after recovery: %+v", s)
	}
	if v := value(mB.Reclaimed); v != 1 {
		t.Fatalf("worker B reclaimed %v jobs, want 1", v)
	}
	if v := value(mB.Processed.WithLabelValues("payment.capture", metrics.OutcomeSuccess)); v != 1 {
		t.Fatalf("worker B success counter = %v, want 1", v)
	}
	// Recovery cannot happen before the visibility timeout (otherwise we'd steal live jobs).
	if min := fastConfig("x").VisibilityTimeout; recoveredIn < min-50*time.Millisecond {
		t.Fatalf("recovered after %s, before the visibility timeout %s", recoveredIn, min)
	}
	t.Logf("recovered %s after kill (visibility timeout %s)", recoveredIn.Round(time.Millisecond), fastConfig("x").VisibilityTimeout)
}

// A worker that crashes on every delivery of a message (e.g. OOM on a huge payload)
// must not take the fleet down forever: after MaxDeliveries it goes to the DLQ.
func TestCrashLoopingMessageEndsInDLQ(t *testing.T) {
	e := newEnv()
	cfg := fastConfig("x")
	cfg.MaxDeliveries = 2
	frozen := make(chan struct{})
	t.Cleanup(func() { close(frozen) })

	var kills int
	for kills = 0; kills < cfg.MaxDeliveries; kills++ {
		b := &severableBroker{Broker: e.broker}
		idem := severableIdem{Idempotency: e.idem, dead: &b.dead}
		started := make(chan struct{})
		var once atomic.Bool
		reg := Registry{"demo": func(ctx context.Context, j *job.Job) error {
			if once.CompareAndSwap(false, true) {
				close(started)
			}
			select {
			case <-frozen:
			case <-ctx.Done():
			}
			return ctx.Err()
		}}
		c := cfg
		c.Consumer = "crasher-" + string(rune('a'+kills))
		_, stop := startPool(t, c, b, idem, e.status, reg)
		if kills == 0 {
			enqueue(t, e.broker, "demo", DemoPayload{}, "poison")
		}
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatalf("crasher %d never got the job", kills)
		}
		b.dead.Store(true)
		go stop()
	}

	// A healthy worker reclaims it a third time and refuses to run it.
	startPool(t, cfg, e.broker, e.idem, e.status, DefaultRegistry(e.ledger))
	waitFor(t, 5*time.Second, "poison job dead-lettered", func() bool { return stats(t, e.broker).Dead == 1 })
}
