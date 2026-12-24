package store

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/d-kundariya/job-processor/internal/job"
)

// ErrNotFound is returned when a record does not exist.
var ErrNotFound = errors.New("store: not found")

type idemEntry struct {
	done      bool
	owner     string
	expiresAt time.Time
}

// MemoryIdempotency is an in-process Idempotency store.
type MemoryIdempotency struct {
	mu  sync.Mutex
	m   map[string]idemEntry
	now func() time.Time
}

func NewMemoryIdempotency() *MemoryIdempotency {
	return &MemoryIdempotency{m: make(map[string]idemEntry), now: time.Now}
}

func (s *MemoryIdempotency) Begin(_ context.Context, key, owner string, leaseTTL time.Duration) (BeginResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.m[key]
	if ok && e.done {
		return AlreadyDone, nil
	}
	if ok && s.now().Before(e.expiresAt) {
		return InProgress, nil
	}
	s.m[key] = idemEntry{owner: owner, expiresAt: s.now().Add(leaseTTL)}
	return Acquired, nil
}

func (s *MemoryIdempotency) Complete(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[key] = idemEntry{done: true}
	return nil
}

func (s *MemoryIdempotency) Release(_ context.Context, key, owner string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.m[key]; ok && !e.done && e.owner == owner {
		delete(s.m, key)
	}
	return nil
}

// MemoryStatus is an in-process Status store.
type MemoryStatus struct {
	mu sync.RWMutex
	m  map[string]job.Record
}

func NewMemoryStatus() *MemoryStatus { return &MemoryStatus{m: make(map[string]job.Record)} }

func (s *MemoryStatus) Set(_ context.Context, rec job.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec.UpdatedAt.IsZero() {
		rec.UpdatedAt = time.Now().UTC()
	}
	s.m[rec.ID] = rec
	return nil
}

func (s *MemoryStatus) Get(_ context.Context, id string) (*job.Record, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.m[id]
	if !ok {
		return nil, ErrNotFound
	}
	return &rec, nil
}

// MemoryLedger is an in-process Ledger.
type MemoryLedger struct {
	mu    sync.Mutex
	seen  map[string]int64
	count int64
	sum   int64
}

func NewMemoryLedger() *MemoryLedger { return &MemoryLedger{seen: make(map[string]int64)} }

func (l *MemoryLedger) Apply(_ context.Context, key string, amount int64) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, dup := l.seen[key]; dup {
		return false, nil
	}
	l.seen[key] = amount
	l.count++
	l.sum += amount
	return true, nil
}

func (l *MemoryLedger) Totals(_ context.Context) (int64, int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.count, l.sum, nil
}
