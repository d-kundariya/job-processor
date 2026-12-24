package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/d-kundariya/job-processor/internal/job"
	"github.com/d-kundariya/job-processor/internal/store"
)

// Handler executes one job. Return job.Permanent(err) for failures that must not be retried.
// Handlers must respect ctx cancellation and must be idempotent with respect to
// j.IdempotencyKey for any external side effect.
type Handler func(ctx context.Context, j *job.Job) error

// Registry maps job types to handlers.
type Registry map[string]Handler

// ErrTransient is a generic retryable failure used by the demo handlers.
var ErrTransient = errors.New("transient failure")

// DemoPayload drives the "demo" job type so failure modes can be triggered on purpose.
type DemoPayload struct {
	SleepMS   int  `json:"sleep_ms"`
	FailTimes int  `json:"fail_times"` // fail while job.Attempt < FailTimes
	Permanent bool `json:"permanent"`
	Panic     bool `json:"panic"`
}

// PaymentPayload is the payload for "payment.capture".
type PaymentPayload struct {
	Amount   int64   `json:"amount"`
	SleepMS  int     `json:"sleep_ms"`
	FailRate float64 `json:"fail_rate"` // probability of a transient failure *before* the side effect
}

// DefaultRegistry wires the demo handlers. ledger is the idempotent downstream system.
func DefaultRegistry(ledger store.Ledger) Registry {
	return Registry{
		"demo":            demoHandler,
		"payment.capture": paymentHandler(ledger),
		"email.send":      emailHandler,
	}
}

func demoHandler(ctx context.Context, j *job.Job) error {
	var p DemoPayload
	if err := json.Unmarshal(j.Payload, &p); err != nil {
		return job.Permanent(fmt.Errorf("bad payload: %w", err))
	}
	if err := sleep(ctx, time.Duration(p.SleepMS)*time.Millisecond); err != nil {
		return err
	}
	switch {
	case p.Panic:
		panic("demo handler asked to panic")
	case p.Permanent:
		return job.Permanent(errors.New("demo permanent failure"))
	case j.Attempt < p.FailTimes:
		return fmt.Errorf("%w: attempt %d of %d planned failures", ErrTransient, j.Attempt+1, p.FailTimes)
	}
	return nil
}

func paymentHandler(ledger store.Ledger) Handler {
	return func(ctx context.Context, j *job.Job) error {
		var p PaymentPayload
		if err := json.Unmarshal(j.Payload, &p); err != nil {
			return job.Permanent(fmt.Errorf("bad payload: %w", err))
		}
		if p.Amount <= 0 {
			return job.Permanent(errors.New("amount must be positive"))
		}
		if err := sleep(ctx, time.Duration(p.SleepMS)*time.Millisecond); err != nil {
			return err
		}
		if p.FailRate > 0 && rand.Float64() < p.FailRate {
			return fmt.Errorf("%w: payment gateway timeout", ErrTransient)
		}
		// The downstream call carries the idempotency key, exactly like a Stripe
		// Idempotency-Key header. A replay after a crash cannot double-charge.
		_, err := ledger.Apply(ctx, j.IdempotencyKey, p.Amount)
		return err
	}
}

func emailHandler(ctx context.Context, j *job.Job) error {
	var p struct {
		To       string  `json:"to"`
		FailRate float64 `json:"fail_rate"`
	}
	if err := json.Unmarshal(j.Payload, &p); err != nil {
		return job.Permanent(fmt.Errorf("bad payload: %w", err))
	}
	if p.To == "" {
		return job.Permanent(errors.New("missing recipient"))
	}
	if err := sleep(ctx, time.Duration(20+rand.IntN(80))*time.Millisecond); err != nil {
		return err
	}
	if p.FailRate > 0 && rand.Float64() < p.FailRate {
		return fmt.Errorf("%w: smtp 421", ErrTransient)
	}
	return nil
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
