package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// Job is a unit of scrape work routed to a single retailer.
type Job struct {
	ID         string    `json:"id"`
	Retailer   string    `json:"retailer"`
	Query      string    `json:"query"`
	Attempt    int       `json:"attempt"`
	MaxRetries int       `json:"max_retries"`
	EnqueuedAt time.Time `json:"enqueued_at"`
	DedupeKey  string    `json:"dedupe_key"`
}

// Queue is a Redis-backed multi-list queue with per-retailer routing,
// dedupe via SETNX keys, scheduled retries via a sorted set, and a
// dead-letter list per retailer.
//
// Keys:
//
//	prox:q:<retailer>          (list)  immediate work
//	prox:scheduled             (zset)  delayed retries scored by ready-at unix ms
//	prox:dlq:<retailer>        (list)  exhausted jobs
//	prox:dedupe:<retailer>:<q> (str)   "1" while in-flight; SETNX
type Queue struct {
	rdb       *redis.Client
	dedupeTTL time.Duration
}

func New(rdb *redis.Client, dedupeTTL time.Duration) *Queue {
	return &Queue{rdb: rdb, dedupeTTL: dedupeTTL}
}

func dedupeKey(retailer, query string) string {
	return "prox:dedupe:" + retailer + ":" + query
}

func queueKey(retailer string) string {
	return "prox:q:" + retailer
}

func dlqKey(retailer string) string {
	return "prox:dlq:" + retailer
}

const scheduledKey = "prox:scheduled"

// ErrDuplicate signals that an identical job is already in flight.
var ErrDuplicate = errors.New("duplicate job suppressed")

// Enqueue places a new job onto its retailer queue, suppressing duplicates.
// Returns ErrDuplicate (without enqueueing) when an identical job is in
// flight; many concurrent users searching the same item will collapse to
// a single scrape execution.
func (q *Queue) Enqueue(ctx context.Context, j *Job) error {
	ok, err := q.rdb.SetNX(ctx, dedupeKey(j.Retailer, j.Query), "1", q.dedupeTTL).Result()
	if err != nil {
		return fmt.Errorf("dedupe setnx: %w", err)
	}
	if !ok {
		return ErrDuplicate
	}
	j.DedupeKey = dedupeKey(j.Retailer, j.Query)
	if j.EnqueuedAt.IsZero() {
		j.EnqueuedAt = time.Now()
	}
	raw, err := json.Marshal(j)
	if err != nil {
		return err
	}
	return q.rdb.RPush(ctx, queueKey(j.Retailer), raw).Err()
}

// EnqueueRaw bypasses dedupe; used internally for retries (we want the
// dedupe lock to remain held until retries are exhausted).
func (q *Queue) enqueueRaw(ctx context.Context, retailer string, raw []byte) error {
	return q.rdb.RPush(ctx, queueKey(retailer), raw).Err()
}

// Pop blocks for up to timeout waiting on a job for the given retailer.
// Returns nil, nil when no job arrives in the window.
func (q *Queue) Pop(ctx context.Context, retailer string, timeout time.Duration) (*Job, error) {
	res, err := q.rdb.BLPop(ctx, timeout, queueKey(retailer)).Result()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(res) < 2 {
		return nil, nil
	}
	var j Job
	if err := json.Unmarshal([]byte(res[1]), &j); err != nil {
		return nil, err
	}
	return &j, nil
}

// Complete clears the dedupe lock so the next refresh can proceed.
func (q *Queue) Complete(ctx context.Context, j *Job) error {
	if j.DedupeKey == "" {
		return nil
	}
	return q.rdb.Del(ctx, j.DedupeKey).Err()
}

// Fail handles a failed job:
//   - if attempts remain, schedules a delayed retry (caller supplies delay)
//   - otherwise pushes the job to the retailer DLQ and clears dedupe
func (q *Queue) Fail(ctx context.Context, j *Job, delay time.Duration) error {
	j.Attempt++
	if j.Attempt > j.MaxRetries {
		raw, _ := json.Marshal(j)
		if err := q.rdb.RPush(ctx, dlqKey(j.Retailer), raw).Err(); err != nil {
			return err
		}
		return q.Complete(ctx, j)
	}
	raw, _ := json.Marshal(j)
	score := float64(time.Now().Add(delay).UnixMilli())
	return q.rdb.ZAdd(ctx, scheduledKey, redis.Z{Score: score, Member: raw}).Err()
}

// PromoteScheduled moves jobs whose ready-at has passed back into their
// retailer queue. Designed to be called periodically by a single goroutine.
func (q *Queue) PromoteScheduled(ctx context.Context) (int, error) {
	now := float64(time.Now().UnixMilli())
	res, err := q.rdb.ZRangeByScore(ctx, scheduledKey, &redis.ZRangeBy{
		Min: "-inf", Max: fmt.Sprintf("%f", now), Count: 64,
	}).Result()
	if err != nil {
		return 0, err
	}
	moved := 0
	for _, raw := range res {
		var j Job
		if err := json.Unmarshal([]byte(raw), &j); err != nil {
			_ = q.rdb.ZRem(ctx, scheduledKey, raw).Err()
			continue
		}
		removed, err := q.rdb.ZRem(ctx, scheduledKey, raw).Result()
		if err != nil || removed == 0 {
			continue
		}
		if err := q.enqueueRaw(ctx, j.Retailer, []byte(raw)); err != nil {
			return moved, err
		}
		moved++
	}
	return moved, nil
}

// Depth returns the current depth of a retailer queue.
func (q *Queue) Depth(ctx context.Context, retailer string) (int64, error) {
	return q.rdb.LLen(ctx, queueKey(retailer)).Result()
}

func (q *Queue) DLQDepth(ctx context.Context, retailer string) (int64, error) {
	return q.rdb.LLen(ctx, dlqKey(retailer)).Result()
}

func (q *Queue) ScheduledDepth(ctx context.Context) (int64, error) {
	return q.rdb.ZCard(ctx, scheduledKey).Result()
}
