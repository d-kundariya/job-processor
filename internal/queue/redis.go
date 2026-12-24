package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/d-kundariya/job-processor/internal/job"
)

// RedisBroker implements Broker on Redis Streams + consumer groups.
//
//	<prefix>stream    main stream (XADD / XREADGROUP / XACK / XCLAIM)
//	<prefix>delayed   ZSET of retries, score = ready-at unix ms
//	<prefix>dlq:z     ZSET of dead job ids, score = failed-at unix ms (ordering)
//	<prefix>dlq:h     HASH job id -> DeadLetter JSON
type RedisBroker struct {
	rdb        *redis.Client
	group      string
	stream     string
	delayedKey string
	dlqZ       string
	dlqH       string
}

// promoteScript atomically moves due delayed jobs into the stream, so many workers can
// run the promoter concurrently without double-enqueueing.
var promoteScript = redis.NewScript(`
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
for _, member in ipairs(due) do
  redis.call('XADD', KEYS[2], '*', 'job', member)
  redis.call('ZREM', KEYS[1], member)
end
return #due
`)

// NewRedisBroker creates the consumer group if needed.
func NewRedisBroker(ctx context.Context, rdb *redis.Client, prefix, group string) (*RedisBroker, error) {
	b := &RedisBroker{
		rdb:        rdb,
		group:      group,
		stream:     prefix + "stream",
		delayedKey: prefix + "delayed",
		dlqZ:       prefix + "dlq:z",
		dlqH:       prefix + "dlq:h",
	}
	err := rdb.XGroupCreateMkStream(ctx, b.stream, group, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return nil, fmt.Errorf("create consumer group: %w", err)
	}
	return b, nil
}

func (b *RedisBroker) Enqueue(ctx context.Context, j *job.Job) error {
	if err := j.Validate(); err != nil {
		return err
	}
	data, err := json.Marshal(j)
	if err != nil {
		return err
	}
	return b.rdb.XAdd(ctx, &redis.XAddArgs{Stream: b.stream, Values: map[string]any{"job": data}}).Err()
}

func (b *RedisBroker) Dequeue(ctx context.Context, consumer string, wait time.Duration) (*Delivery, error) {
	res, err := b.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    b.group,
		Consumer: consumer,
		Streams:  []string{b.stream, ">"},
		Count:    1,
		Block:    wait,
	}).Result()
	if errors.Is(err, redis.Nil) {
		return nil, ErrNoJob
	}
	if err != nil {
		return nil, err
	}
	for _, s := range res {
		for _, m := range s.Messages {
			d, err := decodeMessage(m, consumer, 1)
			if err != nil {
				// Undecodable message: drop it so it can't block the group forever.
				_ = b.Ack(ctx, &Delivery{MessageID: m.ID})
				return nil, err
			}
			return d, nil
		}
	}
	return nil, ErrNoJob
}

func (b *RedisBroker) Reclaim(ctx context.Context, consumer string, minIdle time.Duration, max int) ([]*Delivery, error) {
	if max <= 0 {
		max = 10
	}
	pending, err := b.rdb.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: b.stream, Group: b.group, Idle: minIdle, Start: "-", End: "+", Count: int64(max),
	}).Result()
	if err != nil || len(pending) == 0 {
		return nil, err
	}
	counts := make(map[string]int64, len(pending))
	ids := make([]string, 0, len(pending))
	for _, p := range pending {
		counts[p.ID] = p.RetryCount
		ids = append(ids, p.ID)
	}
	// XCLAIM re-checks MinIdle atomically, so two workers can't both win the same message.
	msgs, err := b.rdb.XClaim(ctx, &redis.XClaimArgs{
		Stream: b.stream, Group: b.group, Consumer: consumer, MinIdle: minIdle, Messages: ids,
	}).Result()
	if err != nil {
		return nil, err
	}
	out := make([]*Delivery, 0, len(msgs))
	for _, m := range msgs {
		if len(m.Values) == 0 { // entry was deleted but still in the PEL
			_ = b.rdb.XAck(ctx, b.stream, b.group, m.ID).Err()
			continue
		}
		d, err := decodeMessage(m, consumer, int(counts[m.ID])+1)
		if err != nil {
			continue
		}
		out = append(out, d)
	}
	return out, nil
}

func (b *RedisBroker) Ack(ctx context.Context, d *Delivery) error {
	_, err := b.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.XAck(ctx, b.stream, b.group, d.MessageID)
		p.XDel(ctx, b.stream, d.MessageID)
		return nil
	})
	return err
}

func (b *RedisBroker) Retry(ctx context.Context, d *Delivery, delay time.Duration) error {
	data, err := json.Marshal(d.Job)
	if err != nil {
		return err
	}
	readyAt := time.Now().Add(delay).UnixMilli()
	_, err = b.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.XAck(ctx, b.stream, b.group, d.MessageID)
		p.XDel(ctx, b.stream, d.MessageID)
		p.ZAdd(ctx, b.delayedKey, redis.Z{Score: float64(readyAt), Member: data})
		return nil
	})
	return err
}

func (b *RedisBroker) DeadLetter(ctx context.Context, d *Delivery, reason string) error {
	dl := DeadLetter{Job: d.Job, Reason: reason, FailedAt: time.Now().UTC()}
	data, err := json.Marshal(dl)
	if err != nil {
		return err
	}
	_, err = b.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.XAck(ctx, b.stream, b.group, d.MessageID)
		p.XDel(ctx, b.stream, d.MessageID)
		p.HSet(ctx, b.dlqH, d.Job.ID, data)
		p.ZAdd(ctx, b.dlqZ, redis.Z{Score: float64(dl.FailedAt.UnixMilli()), Member: d.Job.ID})
		return nil
	})
	return err
}

func (b *RedisBroker) ListDead(ctx context.Context, limit int) ([]DeadLetter, error) {
	if limit <= 0 {
		limit = 100
	}
	ids, err := b.rdb.ZRevRange(ctx, b.dlqZ, 0, int64(limit-1)).Result()
	if err != nil || len(ids) == 0 {
		return nil, err
	}
	vals, err := b.rdb.HMGet(ctx, b.dlqH, ids...).Result()
	if err != nil {
		return nil, err
	}
	out := make([]DeadLetter, 0, len(vals))
	for _, v := range vals {
		s, ok := v.(string)
		if !ok {
			continue
		}
		var dl DeadLetter
		if err := json.Unmarshal([]byte(s), &dl); err == nil {
			out = append(out, dl)
		}
	}
	return out, nil
}

func (b *RedisBroker) Replay(ctx context.Context, jobID string) (*job.Job, error) {
	raw, err := b.rdb.HGet(ctx, b.dlqH, jobID).Result()
	if errors.Is(err, redis.Nil) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var dl DeadLetter
	if err := json.Unmarshal([]byte(raw), &dl); err != nil {
		return nil, err
	}
	j := dl.Job
	j.Attempt = 0
	j.LastError = ""
	data, err := json.Marshal(j)
	if err != nil {
		return nil, err
	}
	_, err = b.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.HDel(ctx, b.dlqH, jobID)
		p.ZRem(ctx, b.dlqZ, jobID)
		p.XAdd(ctx, &redis.XAddArgs{Stream: b.stream, Values: map[string]any{"job": data}})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return j, nil
}

func (b *RedisBroker) PromoteDelayed(ctx context.Context, now time.Time) (int, error) {
	n, err := promoteScript.Run(ctx, b.rdb, []string{b.delayedKey, b.stream}, now.UnixMilli(), 100).Int()
	return n, err
}

func (b *RedisBroker) Stats(ctx context.Context) (Stats, error) {
	var (
		xlen, delayed, dead *redis.IntCmd
		pend                *redis.XPendingCmd
	)
	_, err := b.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		xlen = p.XLen(ctx, b.stream)
		pend = p.XPending(ctx, b.stream, b.group)
		delayed = p.ZCard(ctx, b.delayedKey)
		dead = p.ZCard(ctx, b.dlqZ)
		return nil
	})
	if err != nil && !errors.Is(err, redis.Nil) {
		return Stats{}, err
	}
	var pending int64
	if pr, e := pend.Result(); e == nil && pr != nil {
		pending = pr.Count
	}
	ready := xlen.Val() - pending
	if ready < 0 {
		ready = 0
	}
	return Stats{Ready: ready, Pending: pending, Delayed: delayed.Val(), Dead: dead.Val()}, nil
}

func decodeMessage(m redis.XMessage, consumer string, count int) (*Delivery, error) {
	raw, ok := m.Values["job"].(string)
	if !ok {
		return nil, fmt.Errorf("message %s has no job field", m.ID)
	}
	var j job.Job
	if err := json.Unmarshal([]byte(raw), &j); err != nil {
		return nil, fmt.Errorf("decode job %s: %w", m.ID, err)
	}
	return &Delivery{Job: &j, MessageID: m.ID, Consumer: consumer, DeliveryCount: count}, nil
}
