// Package queue defines the broker abstraction used by the API and workers.
//
// Delivery semantics are at-least-once: a message stays "pending" for a consumer
// until it is acked, retried or dead-lettered. If the consumer dies, another
// consumer reclaims the message after it has been idle for the visibility timeout.
// Exactly-once *effects* are achieved on top of this with idempotent consumers.
package queue

import (
	"context"
	"errors"
	"time"

	"github.com/d-kundariya/job-processor/internal/job"
)

// ErrNoJob is returned by Dequeue when nothing arrived within the wait window.
var ErrNoJob = errors.New("queue: no job available")

// ErrNotFound is returned when a job is not present (e.g. replaying an unknown DLQ entry).
var ErrNotFound = errors.New("queue: not found")

// Delivery is one delivery of a job to one consumer.
type Delivery struct {
	Job           *job.Job
	MessageID     string // broker-specific message id (Redis stream id)
	Consumer      string
	DeliveryCount int // how many times this exact message has been delivered (1 = first time)
}

// DeadLetter is an entry in the dead-letter queue.
type DeadLetter struct {
	Job      *job.Job  `json:"job"`
	Reason   string    `json:"reason"`
	FailedAt time.Time `json:"failed_at"`
}

// Stats is a snapshot of queue depths, exported as Prometheus gauges.
type Stats struct {
	Ready   int64 `json:"ready"`
	Pending int64 `json:"pending"` // delivered, not yet acked
	Delayed int64 `json:"delayed"` // waiting for retry back-off
	Dead    int64 `json:"dead"`
}

// Broker is the queue contract. Implementations: MemoryBroker (tests/local) and RedisBroker (prod).
type Broker interface {
	Enqueue(ctx context.Context, j *job.Job) error
	// Dequeue blocks up to wait for a new message for consumer. Returns ErrNoJob on timeout.
	Dequeue(ctx context.Context, consumer string, wait time.Duration) (*Delivery, error)
	// Reclaim takes ownership of messages that have been pending longer than minIdle
	// (their consumer is presumed dead) and returns them to consumer.
	Reclaim(ctx context.Context, consumer string, minIdle time.Duration, max int) ([]*Delivery, error)
	// Ack marks the delivery as done and removes it.
	Ack(ctx context.Context, d *Delivery) error
	// Retry removes the delivery and re-enqueues d.Job (as mutated by the caller) after delay.
	Retry(ctx context.Context, d *Delivery, delay time.Duration) error
	// DeadLetter removes the delivery and moves the job to the DLQ.
	DeadLetter(ctx context.Context, d *Delivery, reason string) error
	// ListDead returns up to limit DLQ entries, newest first.
	ListDead(ctx context.Context, limit int) ([]DeadLetter, error)
	// Replay moves a dead job back to the main queue with its attempt counter reset.
	Replay(ctx context.Context, jobID string) (*job.Job, error)
	// PromoteDelayed moves due delayed retries into the ready queue. Safe to call concurrently.
	PromoteDelayed(ctx context.Context, now time.Time) (int, error)
	Stats(ctx context.Context) (Stats, error)
}
