// Package metrics defines the Prometheus instruments for the job processor.
package metrics

import (
	"context"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/d-kundariya/job-processor/internal/queue"
)

// Outcome labels for jobs_processed_total.
const (
	OutcomeSuccess     = "success"
	OutcomeRetry       = "retry"
	OutcomeDead        = "dead"
	OutcomeDuplicate   = "duplicate"
	OutcomeContended   = "contended"
	OutcomeInterrupted = "interrupted"
)

// Metrics groups all collectors. Use New with a dedicated registry in tests.
type Metrics struct {
	Enqueued    *prometheus.CounterVec
	Processed   *prometheus.CounterVec
	Duration    *prometheus.HistogramVec
	InFlight    prometheus.Gauge
	Reclaimed   prometheus.Counter
	Promoted    prometheus.Counter
	QueueDepth  *prometheus.GaugeVec
	Replayed    prometheus.Counter
	BrokerError *prometheus.CounterVec
}

// New creates and registers the collectors on reg.
func New(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		Enqueued: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "jobs_enqueued_total", Help: "Jobs accepted by the API.",
		}, []string{"type"}),
		Processed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "jobs_processed_total", Help: "Job deliveries handled by workers, by outcome.",
		}, []string{"type", "outcome"}),
		Duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "job_duration_seconds",
			Help:    "Handler execution time.",
			Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30},
		}, []string{"type", "outcome"}),
		InFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "jobs_in_flight", Help: "Jobs currently executing in this process.",
		}),
		Reclaimed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "jobs_reclaimed_total", Help: "Messages reclaimed from dead or stuck consumers.",
		}),
		Promoted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "jobs_retry_promoted_total", Help: "Delayed retries moved back to the ready queue.",
		}),
		QueueDepth: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "queue_depth", Help: "Messages per queue state (ready, pending, delayed, dead).",
		}, []string{"state"}),
		Replayed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "dlq_replayed_total", Help: "Dead jobs replayed through the API.",
		}),
		BrokerError: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "broker_errors_total", Help: "Errors talking to the broker/stores, by operation.",
		}, []string{"op"}),
	}
	reg.MustRegister(m.Enqueued, m.Processed, m.Duration, m.InFlight, m.Reclaimed,
		m.Promoted, m.QueueDepth, m.Replayed, m.BrokerError)
	return m
}

// PollQueueDepth refreshes the queue_depth gauge until ctx is cancelled.
func (m *Metrics) PollQueueDepth(ctx context.Context, b queue.Broker, every time.Duration, log *slog.Logger) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if s, err := b.Stats(ctx); err == nil {
			m.QueueDepth.WithLabelValues("ready").Set(float64(s.Ready))
			m.QueueDepth.WithLabelValues("pending").Set(float64(s.Pending))
			m.QueueDepth.WithLabelValues("delayed").Set(float64(s.Delayed))
			m.QueueDepth.WithLabelValues("dead").Set(float64(s.Dead))
		} else if ctx.Err() == nil {
			log.Warn("queue stats failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
