package worker

import (
	"testing"
	"time"
)

func TestBackoffIsExponentialAndCapped(t *testing.T) {
	b := Backoff{Base: 100 * time.Millisecond, Max: time.Second}
	want := []time.Duration{100, 200, 400, 800, 1000, 1000}
	for i, w := range want {
		if got := b.Delay(i + 1); got != w*time.Millisecond {
			t.Errorf("Delay(%d) = %s, want %s", i+1, got, w*time.Millisecond)
		}
	}
}

func TestBackoffJitterStaysInRange(t *testing.T) {
	b := Backoff{Base: time.Second, Max: time.Minute, Jitter: 0.5}
	for i := 0; i < 1000; i++ {
		d := b.Delay(3) // nominal 4s
		if d < 2*time.Second || d > 4*time.Second {
			t.Fatalf("jittered delay %s outside [2s, 4s]", d)
		}
	}
}

func TestBackoffHandlesHugeAttempts(t *testing.T) {
	b := Backoff{Base: time.Second, Max: 5 * time.Minute}
	if got := b.Delay(10_000); got != 5*time.Minute {
		t.Fatalf("Delay(10000) = %s, want cap", got)
	}
	if got := b.Delay(0); got != time.Second {
		t.Fatalf("Delay(0) = %s, want base", got)
	}
}
