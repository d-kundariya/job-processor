// Package store holds the small state stores the worker relies on:
//
//   - Idempotency: guarantees a job's side effects are committed at most once per key.
//   - Status: externally visible job state for GET /v1/jobs/{id}.
//   - Ledger: a demo "downstream system" (think payments) that dedupes by idempotency key,
//     used to prove effectively-once processing in the crash tests.
package store

import (
	"context"
	"time"

	"github.com/d-kundariya/job-processor/internal/job"
)

// BeginResult is the outcome of trying to start work on an idempotency key.
type BeginResult int

const (
	// Acquired: caller owns the key and must Complete or Release it.
	Acquired BeginResult = iota
	// AlreadyDone: the work was completed before; caller should just ack.
	AlreadyDone
	// InProgress: another live owner holds the lease; caller should back off.
	InProgress
)

func (r BeginResult) String() string {
	switch r {
	case Acquired:
		return "acquired"
	case AlreadyDone:
		return "already_done"
	default:
		return "in_progress"
	}
}

// Idempotency is a lease-based idempotency store. A lease that is never completed
// (because the worker crashed) expires after leaseTTL so another worker can take over.
type Idempotency interface {
	Begin(ctx context.Context, key, owner string, leaseTTL time.Duration) (BeginResult, error)
	Complete(ctx context.Context, key string) error
	Release(ctx context.Context, key, owner string) error
}

// Status stores the public lifecycle record of each job.
type Status interface {
	Set(ctx context.Context, rec job.Record) error
	Get(ctx context.Context, id string) (*job.Record, error)
}

// Ledger simulates an idempotent downstream API (e.g. a payment provider).
type Ledger interface {
	// Apply records amount under key exactly once. applied=false means it was a duplicate.
	Apply(ctx context.Context, key string, amount int64) (applied bool, err error)
	Totals(ctx context.Context) (count int64, sum int64, err error)
}
