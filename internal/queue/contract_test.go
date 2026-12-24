package queue

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/d-kundariya/job-processor/internal/job"
)

// runBrokerContract checks the behaviour every Broker implementation must share.
// It runs against MemoryBroker here and against RedisBroker in redis_test.go.
func runBrokerContract(t *testing.T, newBroker func(t *testing.T) Broker) {
	ctx := context.Background()

	t.Run("dequeue times out when empty", func(t *testing.T) {
		b := newBroker(t)
		_, err := b.Dequeue(ctx, "c1", 50*time.Millisecond)
		if !errors.Is(err, ErrNoJob) {
			t.Fatalf("err = %v, want ErrNoJob", err)
		}
	})

	t.Run("enqueue, dequeue, ack", func(t *testing.T) {
		b := newBroker(t)
		j := job.New("demo", []byte(`{"x":1}`), "k1")
		if err := b.Enqueue(ctx, j); err != nil {
			t.Fatal(err)
		}
		d, err := b.Dequeue(ctx, "c1", time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if d.Job.ID != j.ID || d.DeliveryCount != 1 || d.Consumer != "c1" {
			t.Fatalf("bad delivery %+v", d)
		}
		if s, _ := b.Stats(ctx); s.Pending != 1 || s.Ready != 0 {
			t.Fatalf("stats after dequeue = %+v", s)
		}
		if err := b.Ack(ctx, d); err != nil {
			t.Fatal(err)
		}
		if s, _ := b.Stats(ctx); s != (Stats{}) {
			t.Fatalf("stats after ack = %+v", s)
		}
	})

	t.Run("rejects invalid jobs", func(t *testing.T) {
		b := newBroker(t)
		if err := b.Enqueue(ctx, &job.Job{ID: "x"}); err == nil {
			t.Fatal("expected validation error")
		}
	})

	t.Run("reclaim only after min idle and increments delivery count", func(t *testing.T) {
		b := newBroker(t)
		_ = b.Enqueue(ctx, job.New("demo", nil, ""))
		d1, _ := b.Dequeue(ctx, "dead-consumer", time.Second)

		got, err := b.Reclaim(ctx, "c2", time.Hour, 10)
		if err != nil || len(got) != 0 {
			t.Fatalf("reclaimed a live message: %v %v", got, err)
		}
		time.Sleep(60 * time.Millisecond)
		got, err = b.Reclaim(ctx, "c2", 50*time.Millisecond, 10)
		if err != nil || len(got) != 1 {
			t.Fatalf("reclaim = %v, %v; want 1 message", got, err)
		}
		if got[0].Job.ID != d1.Job.ID || got[0].Consumer != "c2" || got[0].DeliveryCount != 2 {
			t.Fatalf("bad reclaimed delivery %+v", got[0])
		}
		// A second reclaimer right after must not steal it again.
		again, _ := b.Reclaim(ctx, "c3", 50*time.Millisecond, 10)
		if len(again) != 0 {
			t.Fatalf("message double-claimed: %+v", again)
		}
	})

	t.Run("retry is delayed then promoted", func(t *testing.T) {
		b := newBroker(t)
		_ = b.Enqueue(ctx, job.New("demo", nil, ""))
		d, _ := b.Dequeue(ctx, "c1", time.Second)
		d.Job.Attempt = 1
		d.Job.LastError = "boom"
		if err := b.Retry(ctx, d, 200*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		if n, _ := b.PromoteDelayed(ctx, time.Now()); n != 0 {
			t.Fatalf("promoted %d before delay elapsed", n)
		}
		if s, _ := b.Stats(ctx); s.Delayed != 1 || s.Pending != 0 {
			t.Fatalf("stats = %+v", s)
		}
		if n, _ := b.PromoteDelayed(ctx, time.Now().Add(time.Second)); n != 1 {
			t.Fatalf("promoted %d, want 1", n)
		}
		d2, err := b.Dequeue(ctx, "c1", time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if d2.Job.Attempt != 1 || d2.Job.LastError != "boom" {
			t.Fatalf("retry lost job state: %+v", d2.Job)
		}
	})

	t.Run("dead letter, list, replay", func(t *testing.T) {
		b := newBroker(t)
		j := job.New("demo", nil, "")
		_ = b.Enqueue(ctx, j)
		d, _ := b.Dequeue(ctx, "c1", time.Second)
		d.Job.Attempt = 5
		if err := b.DeadLetter(ctx, d, "gave up"); err != nil {
			t.Fatal(err)
		}
		dead, err := b.ListDead(ctx, 10)
		if err != nil || len(dead) != 1 || dead[0].Reason != "gave up" || dead[0].Job.ID != j.ID {
			t.Fatalf("dlq = %+v, %v", dead, err)
		}
		if _, err := b.Replay(ctx, "nope"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("replay unknown err = %v", err)
		}
		r, err := b.Replay(ctx, j.ID)
		if err != nil || r.Attempt != 0 {
			t.Fatalf("replay = %+v, %v", r, err)
		}
		if s, _ := b.Stats(ctx); s.Dead != 0 || s.Ready != 1 {
			t.Fatalf("stats after replay = %+v", s)
		}
	})
}

func TestMemoryBrokerContract(t *testing.T) {
	runBrokerContract(t, func(*testing.T) Broker { return NewMemoryBroker() })
}

func TestMemoryBrokerDequeueWakesOnEnqueue(t *testing.T) {
	b := NewMemoryBroker()
	got := make(chan *Delivery, 1)
	go func() {
		d, _ := b.Dequeue(context.Background(), "c1", 5*time.Second)
		got <- d
	}()
	time.Sleep(20 * time.Millisecond)
	_ = b.Enqueue(context.Background(), job.New("demo", nil, ""))
	select {
	case d := <-got:
		if d == nil {
			t.Fatal("nil delivery")
		}
	case <-time.After(time.Second):
		t.Fatal("blocked dequeue was not woken by enqueue")
	}
}
