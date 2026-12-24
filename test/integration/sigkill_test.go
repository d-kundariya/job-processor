//go:build integration

// Package integration runs real worker processes against a real Redis and SIGKILLs
// one of them in the middle of a batch.
//
//	REDIS_ADDR=localhost:6379 go test -tags integration -v ./test/integration/
package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/d-kundariya/job-processor/internal/job"
	"github.com/d-kundariya/job-processor/internal/queue"
	"github.com/d-kundariya/job-processor/internal/store"
	"github.com/d-kundariya/job-processor/internal/worker"
)

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}
func (s *syncBuffer) String() string { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func TestSIGKILLWorkerMidBatch_AllJobsCompleteExactlyOnce(t *testing.T) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	ctx := context.Background()
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skipf("redis not reachable at %s: %v", addr, err)
	}
	defer rdb.Close()

	prefix := fmt.Sprintf("it:%d:", time.Now().UnixNano())
	t.Cleanup(func() {
		if keys, _ := rdb.Keys(ctx, prefix+"*").Result(); len(keys) > 0 {
			rdb.Del(ctx, keys...)
		}
	})

	// Build the real worker binary.
	bin := filepath.Join(t.TempDir(), "worker")
	build := exec.Command("go", "build", "-o", bin, "./cmd/worker")
	build.Dir = "../.."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build worker: %v\n%s", err, out)
	}

	startWorker := func(id string) (*exec.Cmd, *syncBuffer) {
		cmd := exec.Command(bin)
		cmd.Env = append(os.Environ(),
			"REDIS_ADDR="+addr, "KEY_PREFIX="+prefix, "WORKER_ID="+id,
			"WORKER_CONCURRENCY=4", "JOB_TIMEOUT=2s", "LEASE_TTL=2500ms", "VISIBILITY_TIMEOUT=3s",
			"RECLAIM_INTERVAL=200ms", "POLL_WAIT=200ms", "BACKOFF_BASE=50ms", "METRICS_ADDR=127.0.0.1:0",
		)
		out := &syncBuffer{}
		cmd.Stdout, cmd.Stderr = out, out
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		return cmd, out
	}

	broker, err := queue.NewRedisBroker(ctx, rdb, prefix, "workers")
	if err != nil {
		t.Fatal(err)
	}
	ledger := store.NewRedisLedger(rdb, prefix)

	victim, victimOut := startWorker("victim")
	survivor, survivorOut := startWorker("survivor")
	defer survivor.Process.Kill()

	const n = 40
	var wantSum int64
	for i := 1; i <= n; i++ {
		raw, _ := json.Marshal(worker.PaymentPayload{Amount: int64(i), SleepMS: 400})
		if err := broker.Enqueue(ctx, job.New("payment.capture", raw, fmt.Sprintf("pay-%d", i))); err != nil {
			t.Fatal(err)
		}
		wantSum += int64(i)
	}

	// Let the victim pick up work, then SIGKILL it: no defers, no graceful shutdown, no acks.
	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(victimOut.String(), "worker started") {
		if time.Now().After(deadline) {
			t.Fatalf("victim did not start:\n%s", victimOut.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond) // each job takes 400ms, so the victim is mid-flight now
	if err := victim.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	_ = victim.Wait()
	killedAt := time.Now()
	t.Logf("SIGKILLed victim worker")

	// Everything must still complete, each payment applied exactly once.
	waitDeadline := time.Now().Add(30 * time.Second)
	for {
		count, sum, _ := ledger.Totals(ctx)
		s, _ := broker.Stats(ctx)
		if count == n && s.Pending == 0 && s.Ready == 0 && s.Delayed == 0 {
			if sum != wantSum {
				t.Fatalf("ledger sum = %d, want %d (double or missing charge)", sum, wantSum)
			}
			if s.Dead != 0 {
				t.Fatalf("%d jobs dead-lettered", s.Dead)
			}
			break
		}
		if time.Now().After(waitDeadline) {
			t.Fatalf("not recovered: ledger count=%d/%d sum=%d stats=%+v\nsurvivor log:\n%s", count, n, sum, s, survivorOut.String())
		}
		time.Sleep(100 * time.Millisecond)
	}
	reclaimed := strings.Count(survivorOut.String(), "reclaimed job from dead/stuck consumer")
	t.Logf("all %d jobs done %s after kill; survivor reclaimed %d in-flight job(s) from the victim",
		n, time.Since(killedAt).Round(time.Millisecond), reclaimed)
	if reclaimed == 0 {
		t.Fatalf("expected the survivor to reclaim the victim's in-flight jobs")
	}

	// Graceful stop of the survivor.
	_ = survivor.Process.Signal(syscall.SIGTERM)
	_ = survivor.Wait()
}
