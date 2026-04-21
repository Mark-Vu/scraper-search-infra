package ratelimit

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// Limiter is a simple per-retailer fixed-window limiter implemented in
// Redis (INCR + EXPIRE). For the prototype scale (single worker pool)
// this is sufficient; for production we would switch to a token bucket
// using a Lua script for true atomic refill.
type Limiter struct {
	rdb    *redis.Client
	rpsMap map[string]int
}

func New(rdb *redis.Client, rps map[string]int) *Limiter {
	return &Limiter{rdb: rdb, rpsMap: rps}
}

// Allow returns true if a request to retailer is permitted in the current
// 1-second window.
func (l *Limiter) Allow(ctx context.Context, retailer string) (bool, error) {
	rps, ok := l.rpsMap[retailer]
	if !ok || rps <= 0 {
		return true, nil
	}
	bucket := time.Now().Unix()
	key := "rl:" + retailer + ":" + itoa(bucket)
	pipe := l.rdb.TxPipeline()
	incr := pipe.Incr(ctx, key)
	pipe.Expire(ctx, key, 2*time.Second)
	if _, err := pipe.Exec(ctx); err != nil {
		return false, err
	}
	return incr.Val() <= int64(rps), nil
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}
