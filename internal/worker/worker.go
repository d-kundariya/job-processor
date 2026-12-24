// Package worker runs the consumer pool: fetch -> idempotency check -> handle ->
// ack | retry with back-off | dead-letter, plus crash recovery (reclaim) and
// delayed-retry promotion.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/d-kundariya/job-processor/internal/job"
	"github.com/d-kundariya/job-processor/internal/metrics"
	"github.com/d-kundariya/job-processor/internal/queue"
	"github.com/d-kundariya/job-processor/internal/store"
)

// Config controls the pool. See Validate for the timing invariants.
type Config struct {
	Consumer          string        // unique per process, e.g. hostname-pid
	Concurrency       int           // parallel jobs in this process
	MaxAttempts       int           // failed attempts before DLQ (job.MaxAttempts overrides)
	MaxDeliveries     int           // deliveries of one message before DLQ (crash-loop / poison guard)
	JobTimeout        time.Duration // hard deadline for a single handler run
	LeaseTTL          time.Duration // idempotency lease; must be >= JobTimeout
	VisibilityTimeout time.Duration // idle time before another worker reclaims; must be > LeaseTTL
	PollWait          time.Duration // blocking dequeue window
	ReclaimInterval   time.Duration
	PromoteInterval   time.Duration
	ContendedDelay    time.Duration // re-check delay when another worker holds the lease
	ShutdownGrace     time.Duration // time to let in-flight jobs finish on SIGTERM
	Backoff           Backoff
}

// DefaultConfig returns production-leaning defaults.
func DefaultConfig(consumer string) Config {
	return Config{
		Consumer:          consumer,
		Concurrency:       8,
		MaxAttempts:       5,
		MaxDeliveries:     10,
		JobTimeout:        30 * time.Second,
		LeaseTTL:          35 * time.Second,
		VisibilityTimeout: 60 * time.Second,
		PollWait:          2 * time.Second,
		ReclaimInterval:   5 * time.Second,
		PromoteInterval:   500 * time.Millisecond,
		ContendedDelay:    2 * time.Second,
		ShutdownGrace:     20 * time.Second,
		Backoff:           DefaultBackoff(),
	}
}

// Validate enforces the invariants that make crash recovery safe:
// a handler is always cancelled before its lease expires, and a message is only
// reclaimed after the previous owner's lease has expired.
func (c Config) Validate() error {
	switch {
	case c.Consumer == "":
		return errors.New("consumer name is required")
	case c.Concurrency < 1:
		return errors.New("concurrency must be >= 1")
	case c.MaxAttempts < 1:
		return errors.New("max attempts must be >= 1")
	case c.LeaseTTL < c.JobTimeout:
		return fmt.Errorf("lease ttl (%s) must be >= job timeout (%s)", c.LeaseTTL, c.JobTimeout)
	case c.VisibilityTimeout <= c.LeaseTTL:
		return fmt.Errorf("visibility timeout (%s) must be > lease ttl (%s)", c.VisibilityTimeout, c.LeaseTTL)
	}
	return nil
}

// Pool is a worker process.
type Pool struct {
	cfg      Config
	broker   queue.Broker
	idem     store.Idempotency
	status   store.Status
	handlers Registry
	m        *metrics.Metrics
	log      *slog.Logger
}

// New builds a pool. All dependencies are interfaces so tests can inject fakes.
func New(cfg Config, b queue.Broker, idem store.Idempotency, st store.Status, h Registry, m *metrics.Metrics, log *slog.Logger) (*Pool, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if log == nil {
		log = slog.Default()
	}
	return &Pool{cfg: cfg, broker: b, idem: idem, status: st, handlers: h, m: m, log: log.With("consumer", cfg.Consumer)}, nil
}

// Run blocks until ctx is cancelled, then drains in-flight jobs (up to ShutdownGrace).
func (p *Pool) Run(ctx context.Context) error {
	// hardCtx is cancelled only after the grace period, so in-flight handlers can finish.
	hardCtx, hardCancel := context.WithCancel(context.WithoutCancel(ctx))
	defer hardCancel()

	slots := make(chan struct{}, p.cfg.Concurrency)
	var inflight sync.WaitGroup
	var loops sync.WaitGroup

	dispatch := func(d *queue.Delivery) {
		inflight.Add(1)
		go func() {
			defer inflight.Done()
			defer func() { <-slots }()
			p.process(hardCtx, d)
		}()
	}

	loops.Add(3)
	go func() { defer loops.Done(); p.fetchLoop(ctx, slots, dispatch) }()
	go func() { defer loops.Done(); p.reclaimLoop(ctx, slots, dispatch) }()
	go func() { defer loops.Done(); p.promoteLoop(ctx) }()

	<-ctx.Done()
	loops.Wait()
	p.log.Info("shutting down, draining in-flight jobs", "grace", p.cfg.ShutdownGrace)

	done := make(chan struct{})
	go func() { inflight.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(p.cfg.ShutdownGrace):
		p.log.Warn("grace period elapsed, interrupting remaining jobs")
		hardCancel()
		<-done
	}
	p.log.Info("worker stopped")
	return nil
}

func (p *Pool) fetchLoop(ctx context.Context, slots chan struct{}, dispatch func(*queue.Delivery)) {
	errDelay := 100 * time.Millisecond
	for {
		select {
		case <-ctx.Done():
			return
		case slots <- struct{}{}: // only fetch when we have capacity to run the job
		}
		d, err := p.broker.Dequeue(ctx, p.cfg.Consumer, p.cfg.PollWait)
		if err != nil {
			<-slots
			if errors.Is(err, queue.ErrNoJob) || ctx.Err() != nil {
				continue
			}
			p.m.BrokerError.WithLabelValues("dequeue").Inc()
			p.log.Error("dequeue failed", "err", err)
			if sleep(ctx, errDelay) != nil {
				return
			}
			errDelay = min(errDelay*2, 5*time.Second)
			continue
		}
		errDelay = 100 * time.Millisecond
		dispatch(d)
	}
}

// reclaimLoop takes over messages whose consumer died mid-job (no ack within VisibilityTimeout).
func (p *Pool) reclaimLoop(ctx context.Context, slots chan struct{}, dispatch func(*queue.Delivery)) {
	t := time.NewTicker(p.cfg.ReclaimInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		// Grab as many free slots as are available right now.
		free := 0
	grab:
		for free < cap(slots) {
			select {
			case slots <- struct{}{}:
				free++
			default:
				break grab
			}
		}
		if free == 0 {
			continue
		}
		ds, err := p.broker.Reclaim(ctx, p.cfg.Consumer, p.cfg.VisibilityTimeout, free)
		if err != nil && ctx.Err() == nil {
			p.m.BrokerError.WithLabelValues("reclaim").Inc()
			p.log.Error("reclaim failed", "err", err)
		}
		for _, d := range ds {
			p.m.Reclaimed.Inc()
			p.log.Warn("reclaimed job from dead/stuck consumer", "job_id", d.Job.ID, "delivery", d.DeliveryCount)
			dispatch(d)
			free--
		}
		for ; free > 0; free-- {
			<-slots
		}
	}
}

func (p *Pool) promoteLoop(ctx context.Context) {
	t := time.NewTicker(p.cfg.PromoteInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		n, err := p.broker.PromoteDelayed(ctx, time.Now())
		if err != nil && ctx.Err() == nil {
			p.m.BrokerError.WithLabelValues("promote").Inc()
			p.log.Error("promote delayed failed", "err", err)
		}
		if n > 0 {
			p.m.Promoted.Add(float64(n))
		}
	}
}

// opCtx is used for broker/store bookkeeping so it still works while shutting down.
func opCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 5*time.Second)
}

func (p *Pool) process(hardCtx context.Context, d *queue.Delivery) {
	j := d.Job
	log := p.log.With("job_id", j.ID, "type", j.Type, "attempt", j.Attempt, "delivery", d.DeliveryCount)
	ctx, cancel := opCtx()
	defer cancel()

	// 1. Poison / crash-loop guard: a message that keeps killing workers never gets acked.
	if p.cfg.MaxDeliveries > 0 && d.DeliveryCount > p.cfg.MaxDeliveries {
		p.deadLetter(ctx, d, fmt.Sprintf("exceeded %d deliveries (worker crash loop?)", p.cfg.MaxDeliveries), log)
		return
	}

	// 2. Idempotency: skip work already committed, back off if someone else owns it.
	res, err := p.idem.Begin(ctx, j.IdempotencyKey, p.cfg.Consumer, p.cfg.LeaseTTL)
	if err != nil {
		// Leave the message pending; it will be reclaimed after the visibility timeout.
		p.m.BrokerError.WithLabelValues("idempotency_begin").Inc()
		log.Error("idempotency begin failed", "err", err)
		return
	}
	switch res {
	case store.AlreadyDone:
		p.m.Processed.WithLabelValues(j.Type, metrics.OutcomeDuplicate).Inc()
		log.Info("duplicate delivery, already processed; acking")
		p.ack(ctx, d, log)
		return
	case store.InProgress:
		p.m.Processed.WithLabelValues(j.Type, metrics.OutcomeContended).Inc()
		log.Info("another worker holds the lease; re-queueing", "delay", p.cfg.ContendedDelay)
		if err := p.broker.Retry(ctx, d, p.cfg.ContendedDelay); err != nil {
			p.m.BrokerError.WithLabelValues("retry").Inc()
		}
		return
	}

	// 3. Execute.
	p.setStatus(ctx, j, job.StatusProcessing)
	p.m.InFlight.Inc()
	start := time.Now()
	herr := p.runHandler(hardCtx, j)
	elapsed := time.Since(start).Seconds()
	p.m.InFlight.Dec()

	// 4. Settle.
	switch {
	case herr == nil:
		if err := p.idem.Complete(ctx, j.IdempotencyKey); err != nil {
			p.m.BrokerError.WithLabelValues("idempotency_complete").Inc()
			log.Error("idempotency complete failed", "err", err)
		}
		p.ack(ctx, d, log)
		p.setStatus(ctx, j, job.StatusSucceeded)
		p.m.Processed.WithLabelValues(j.Type, metrics.OutcomeSuccess).Inc()
		p.m.Duration.WithLabelValues(j.Type, metrics.OutcomeSuccess).Observe(elapsed)
		log.Info("job succeeded", "duration_s", elapsed)

	case hardCtx.Err() != nil:
		// Shutdown interrupted the job: not the job's fault, so don't burn an attempt.
		_ = p.idem.Release(ctx, j.IdempotencyKey, p.cfg.Consumer)
		if err := p.broker.Retry(ctx, d, 0); err != nil {
			p.m.BrokerError.WithLabelValues("retry").Inc()
		}
		p.setStatus(ctx, j, job.StatusQueued)
		p.m.Processed.WithLabelValues(j.Type, metrics.OutcomeInterrupted).Inc()
		log.Warn("job interrupted by shutdown; re-queued")

	default:
		_ = p.idem.Release(ctx, j.IdempotencyKey, p.cfg.Consumer)
		j.Attempt++
		j.LastError = herr.Error()
		maxAttempts := p.cfg.MaxAttempts
		if j.MaxAttempts > 0 {
			maxAttempts = j.MaxAttempts
		}
		if job.IsPermanent(herr) || j.Attempt >= maxAttempts {
			reason := fmt.Sprintf("failed after %d attempt(s): %v", j.Attempt, herr)
			p.m.Duration.WithLabelValues(j.Type, metrics.OutcomeDead).Observe(elapsed)
			p.deadLetter(ctx, d, reason, log)
			return
		}
		delay := p.cfg.Backoff.Delay(j.Attempt)
		if err := p.broker.Retry(ctx, d, delay); err != nil {
			p.m.BrokerError.WithLabelValues("retry").Inc()
			log.Error("schedule retry failed", "err", err)
			return
		}
		p.setStatus(ctx, j, job.StatusRetrying)
		p.m.Processed.WithLabelValues(j.Type, metrics.OutcomeRetry).Inc()
		p.m.Duration.WithLabelValues(j.Type, metrics.OutcomeRetry).Observe(elapsed)
		log.Warn("job failed, retry scheduled", "err", herr, "next_attempt", j.Attempt+1, "delay", delay)
	}
}

func (p *Pool) runHandler(hardCtx context.Context, j *job.Job) (err error) {
	h, ok := p.handlers[j.Type]
	if !ok {
		return job.Permanent(fmt.Errorf("no handler registered for type %q", j.Type))
	}
	ctx, cancel := context.WithTimeout(hardCtx, p.cfg.JobTimeout)
	defer cancel()
	defer func() {
		if r := recover(); r != nil {
			p.log.Error("handler panicked", "job_id", j.ID, "panic", r, "stack", string(debug.Stack()))
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return h(ctx, j)
}

func (p *Pool) ack(ctx context.Context, d *queue.Delivery, log *slog.Logger) {
	if err := p.broker.Ack(ctx, d); err != nil {
		p.m.BrokerError.WithLabelValues("ack").Inc()
		log.Error("ack failed (message will be redelivered and deduplicated)", "err", err)
	}
}

func (p *Pool) deadLetter(ctx context.Context, d *queue.Delivery, reason string, log *slog.Logger) {
	if err := p.broker.DeadLetter(ctx, d, reason); err != nil {
		p.m.BrokerError.WithLabelValues("dead_letter").Inc()
		log.Error("dead-letter failed", "err", err)
		return
	}
	d.Job.LastError = reason
	p.setStatus(ctx, d.Job, job.StatusDead)
	p.m.Processed.WithLabelValues(d.Job.Type, metrics.OutcomeDead).Inc()
	log.Error("job moved to DLQ", "reason", reason)
}

func (p *Pool) setStatus(ctx context.Context, j *job.Job, s job.Status) {
	if p.status == nil {
		return
	}
	rec := job.Record{ID: j.ID, Type: j.Type, Status: s, Attempt: j.Attempt, LastError: j.LastError, UpdatedAt: time.Now().UTC()}
	if err := p.status.Set(ctx, rec); err != nil {
		p.m.BrokerError.WithLabelValues("status").Inc()
	}
}
