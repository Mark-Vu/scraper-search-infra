package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/proxtest/prox/internal/api"
	"github.com/proxtest/prox/internal/cache"
	"github.com/proxtest/prox/internal/config"
	"github.com/proxtest/prox/internal/observability"
	"github.com/proxtest/prox/internal/queue"
)

func main() {
	cfg := config.Load()
	log := observability.NewLogger("api")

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
	breakers := observability.NewRegistry(func() *observability.Breaker {
		return observability.NewBreaker(cfg.BreakerWindow, cfg.BreakerMinSamples, cfg.BreakerFailureRate, cfg.BreakerCooldown)
	})

	srv := api.NewServer(cfg, c, q, breakers, metrics, log)

	httpSrv := &http.Server{
		Addr:              cfg.APIAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Info("listening", "addr", cfg.APIAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server stopped", "err", err)
			stop()
		}
	}()

	<-ctx.Done()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdown)
	_ = rdb.Close()
	log.Info("api shutdown complete")
}
