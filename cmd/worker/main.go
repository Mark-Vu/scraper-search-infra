package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/proxtest/prox/internal/cache"
	"github.com/proxtest/prox/internal/config"
	"github.com/proxtest/prox/internal/observability"
	"github.com/proxtest/prox/internal/queue"
	"github.com/proxtest/prox/internal/ratelimit"
	"github.com/proxtest/prox/internal/scraper"
	"github.com/proxtest/prox/internal/worker"
)

func main() {
	cfg := config.Load()
	log := observability.NewLogger("worker")

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	pingCtx, cancelPing := context.WithTimeout(context.Background(), 3*time.Second)
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		cancelPing()
		log.Error("redis unreachable; start it with `make redis`", "addr", cfg.RedisAddr, "err", err)
		os.Exit(1)
	}
	cancelPing()

	metrics := observability.NewMetrics()
	c := cache.New(rdb, cfg.CacheTTL, cfg.StaleAfter)
	q := queue.New(rdb, cfg.JobDedupeTTL)
	scr := scraper.New()
	limiter := ratelimit.New(rdb, cfg.RetailerRPS)
	breakers := observability.NewRegistry(func() *observability.Breaker {
		return observability.NewBreaker(cfg.BreakerWindow, cfg.BreakerMinSamples, cfg.BreakerFailureRate, cfg.BreakerCooldown)
	})

	pool := worker.NewPool(cfg, q, c, scr, limiter, breakers, metrics, log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Info("worker starting", "retailers", cfg.RetailerConcurrency)
	done := make(chan struct{})
	go func() {
		pool.Run(ctx)
		close(done)
	}()

	<-ctx.Done()
	log.Info("worker shutdown signal received; draining")
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		log.Warn("worker drain timeout")
	}
	_ = rdb.Close()
	log.Info("worker shutdown complete")
}
