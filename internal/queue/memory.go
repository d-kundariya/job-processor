package queue

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/d-kundariya/job-processor/internal/job"
)

type pendingEntry struct {
	delivery      *Delivery
	lastDelivered time.Time
}

type delayedEntry struct {
	readyAt time.Time
	job     *job.Job
}

type readyEntry struct {
	msgID string
	job   *job.Job
}

// MemoryBroker is an in-process Broker with the same semantics as RedisBroker
// (consumer ownership, idle-based reclaim, delayed retries, DLQ). It is used by
// unit tests and for running the system without Redis.
type MemoryBroker struct {
	mu      sync.Mutex
	seq     int64
	ready   []readyEntry
	pending map[string]*pendingEntry
	delayed []delayedEntry
	dead    []DeadLetter
	notify  chan struct{}
	now     func() time.Time
}

// NewMemoryBroker returns an empty in-memory broker.
func NewMemoryBroker() *MemoryBroker {
	return &MemoryBroker{
		pending: make(map[string]*pendingEntry),
		notify:  make(chan struct{}),
		now:     time.Now,
	}
}

func (b *MemoryBroker) nextID() string {
	b.seq++
	return fmt.Sprintf("%d-0", b.seq)
}

// wake must be called with b.mu held.
func (b *MemoryBroker) wake() {
	close(b.notify)
	b.notify = make(chan struct{})
}

func (b *MemoryBroker) Enqueue(_ context.Context, j *job.Job) error {
	if err := j.Validate(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ready = append(b.ready, readyEntry{msgID: b.nextID(), job: j.Clone()})
	b.wake()
	return nil
}

func (b *MemoryBroker) Dequeue(ctx context.Context, consumer string, wait time.Duration) (*Delivery, error) {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	for {
		b.mu.Lock()
		if len(b.ready) > 0 {
			e := b.ready[0]
			b.ready = b.ready[1:]
			d := &Delivery{Job: e.job.Clone(), MessageID: e.msgID, Consumer: consumer, DeliveryCount: 1}
			b.pending[e.msgID] = &pendingEntry{delivery: d, lastDelivered: b.now()}
			b.mu.Unlock()
			return copyDelivery(d), nil
		}
		ch := b.notify
		b.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			return nil, ErrNoJob
		case <-ch:
		}
	}
}

func (b *MemoryBroker) Reclaim(_ context.Context, consumer string, minIdle time.Duration, max int) ([]*Delivery, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()

	ids := make([]string, 0, len(b.pending))
	for id := range b.pending {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	var out []*Delivery
	for _, id := range ids {
		if max > 0 && len(out) >= max {
			break
		}
		p := b.pending[id]
		if now.Sub(p.lastDelivered) < minIdle {
			continue
		}
		p.delivery.Consumer = consumer
		p.delivery.DeliveryCount++
		p.lastDelivered = now
		out = append(out, copyDelivery(p.delivery))
	}
	return out, nil
}

func (b *MemoryBroker) Ack(_ context.Context, d *Delivery) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.pending, d.MessageID)
	return nil
}

func (b *MemoryBroker) Retry(_ context.Context, d *Delivery, delay time.Duration) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.pending, d.MessageID)
	b.delayed = append(b.delayed, delayedEntry{readyAt: b.now().Add(delay), job: d.Job.Clone()})
	return nil
}

func (b *MemoryBroker) DeadLetter(_ context.Context, d *Delivery, reason string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.pending, d.MessageID)
	b.dead = append(b.dead, DeadLetter{Job: d.Job.Clone(), Reason: reason, FailedAt: b.now().UTC()})
	return nil
}

func (b *MemoryBroker) ListDead(_ context.Context, limit int) ([]DeadLetter, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]DeadLetter, 0, len(b.dead))
	for i := len(b.dead) - 1; i >= 0; i-- {
		if limit > 0 && len(out) >= limit {
			break
		}
		dl := b.dead[i]
		dl.Job = dl.Job.Clone()
		out = append(out, dl)
	}
	return out, nil
}

func (b *MemoryBroker) Replay(_ context.Context, jobID string) (*job.Job, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for i, dl := range b.dead {
		if dl.Job.ID != jobID {
			continue
		}
		b.dead = append(b.dead[:i], b.dead[i+1:]...)
		j := dl.Job.Clone()
		j.Attempt = 0
		j.LastError = ""
		b.ready = append(b.ready, readyEntry{msgID: b.nextID(), job: j})
		b.wake()
		return j.Clone(), nil
	}
	return nil, ErrNotFound
}

func (b *MemoryBroker) PromoteDelayed(_ context.Context, now time.Time) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	moved := 0
	kept := b.delayed[:0]
	for _, e := range b.delayed {
		if !e.readyAt.After(now) {
			b.ready = append(b.ready, readyEntry{msgID: b.nextID(), job: e.job})
			moved++
			continue
		}
		kept = append(kept, e)
	}
	b.delayed = kept
	if moved > 0 {
		b.wake()
	}
	return moved, nil
}

func (b *MemoryBroker) Stats(_ context.Context) (Stats, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return Stats{
		Ready:   int64(len(b.ready)),
		Pending: int64(len(b.pending)),
		Delayed: int64(len(b.delayed)),
		Dead:    int64(len(b.dead)),
	}, nil
}

func copyDelivery(d *Delivery) *Delivery {
	c := *d
	c.Job = d.Job.Clone()
	return &c
}
