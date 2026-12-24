package worker

import (
	"math"
	"math/rand/v2"
	"time"
)

// Backoff computes exponential retry delays with jitter.
//
//	delay(n) = min(Max, Base * 2^n) * (1 - Jitter*rand[0,1))
//
// Jitter spreads retries of jobs that failed together (e.g. during a downstream
// outage) so they don't come back as a synchronized thundering herd.
type Backoff struct {
	Base   time.Duration
	Max    time.Duration
	Jitter float64 // 0 = deterministic, 1 = full jitter
	rand   func() float64
}

// DefaultBackoff: 1s, 2s, 4s, ... capped at 5m, with 20% jitter.
func DefaultBackoff() Backoff {
	return Backoff{Base: time.Second, Max: 5 * time.Minute, Jitter: 0.2}
}

// Delay returns the wait before retry number attempt (attempt starts at 1).
func (b Backoff) Delay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	exp := float64(b.Base) * math.Pow(2, float64(attempt-1))
	if exp > float64(b.Max) || math.IsInf(exp, 0) {
		exp = float64(b.Max)
	}
	r := b.rand
	if r == nil {
		r = rand.Float64
	}
	j := math.Min(math.Max(b.Jitter, 0), 1)
	return time.Duration(exp * (1 - j*r()))
}
