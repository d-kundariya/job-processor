package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/d-kundariya/job-processor/internal/job"
)

const doneValue = "done"

// beginScript: returns 0 acquired, 1 already done, 2 in progress.
var beginScript = redis.NewScript(`
local v = redis.call('GET', KEYS[1])
if v == ARGV[3] then return 1 end
if v then return 2 end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
return 0
`)

// releaseScript deletes the lease only if the caller still owns it (compare-and-delete).
var releaseScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`)

// RedisIdempotency stores leases as "<owner>" with a TTL and completions as "done".
type RedisIdempotency struct {
	rdb     *redis.Client
	prefix  string
	doneTTL time.Duration
}

func NewRedisIdempotency(rdb *redis.Client, prefix string, doneTTL time.Duration) *RedisIdempotency {
	return &RedisIdempotency{rdb: rdb, prefix: prefix + "idem:", doneTTL: doneTTL}
}

func (s *RedisIdempotency) Begin(ctx context.Context, key, owner string, leaseTTL time.Duration) (BeginResult, error) {
	n, err := beginScript.Run(ctx, s.rdb, []string{s.prefix + key}, "lease:"+owner, leaseTTL.Milliseconds(), doneValue).Int()
	if err != nil {
		return InProgress, err
	}
	return BeginResult(n), nil
}

func (s *RedisIdempotency) Complete(ctx context.Context, key string) error {
	return s.rdb.Set(ctx, s.prefix+key, doneValue, s.doneTTL).Err()
}

func (s *RedisIdempotency) Release(ctx context.Context, key, owner string) error {
	return releaseScript.Run(ctx, s.rdb, []string{s.prefix + key}, "lease:"+owner).Err()
}

// RedisStatus stores job records as JSON strings with a TTL.
type RedisStatus struct {
	rdb    *redis.Client
	prefix string
	ttl    time.Duration
}

func NewRedisStatus(rdb *redis.Client, prefix string, ttl time.Duration) *RedisStatus {
	return &RedisStatus{rdb: rdb, prefix: prefix + "status:", ttl: ttl}
}

func (s *RedisStatus) Set(ctx context.Context, rec job.Record) error {
	if rec.UpdatedAt.IsZero() {
		rec.UpdatedAt = time.Now().UTC()
	}
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return s.rdb.Set(ctx, s.prefix+rec.ID, data, s.ttl).Err()
}

func (s *RedisStatus) Get(ctx context.Context, id string) (*job.Record, error) {
	raw, err := s.rdb.Get(ctx, s.prefix+id).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var rec job.Record
	if err := json.Unmarshal(raw, &rec); err != nil {
		return nil, err
	}
	return &rec, nil
}

// applyScript records an amount once per key and keeps running totals.
var applyScript = redis.NewScript(`
if redis.call('SETNX', KEYS[1], ARGV[1]) == 1 then
  redis.call('HINCRBY', KEYS[2], 'count', 1)
  redis.call('HINCRBY', KEYS[2], 'sum', ARGV[1])
  return 1
end
return 0
`)

// RedisLedger is the Redis-backed demo downstream system.
type RedisLedger struct {
	rdb    *redis.Client
	prefix string
}

func NewRedisLedger(rdb *redis.Client, prefix string) *RedisLedger {
	return &RedisLedger{rdb: rdb, prefix: prefix + "ledger:"}
}

func (l *RedisLedger) Apply(ctx context.Context, key string, amount int64) (bool, error) {
	n, err := applyScript.Run(ctx, l.rdb, []string{l.prefix + "entry:" + key, l.prefix + "totals"}, amount).Int()
	return n == 1, err
}

func (l *RedisLedger) Totals(ctx context.Context) (int64, int64, error) {
	vals, err := l.rdb.HMGet(ctx, l.prefix+"totals", "count", "sum").Result()
	if err != nil {
		return 0, 0, err
	}
	return toInt(vals[0]), toInt(vals[1]), nil
}

func toInt(v any) int64 {
	s, ok := v.(string)
	if !ok {
		return 0
	}
	var n int64
	_ = json.Unmarshal([]byte(s), &n)
	return n
}
