package worker

import (
	"context"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/proxtest/prox/internal/cache"
	"github.com/proxtest/prox/internal/config"
	"github.com/proxtest/prox/internal/observability"
	"github.com/proxtest/prox/internal/queue"
	"github.com/proxtest/prox/internal/ratelimit"
	"github.com/proxtest/prox/internal/scraper"
)

// Pool runs N goroutines per retailer, isolating concurrency so a slow
// or broken retailer cannot starve the others. Per-retailer breakers
// short-circuit work when a retailer is consistently failing.
type Pool struct {
	cfg      config.Config
	q        *queue.Queue
	cache    *cache.Cache
	scraper  *scraper.Scraper
	limiter  *ratelimit.Limiter
	breakers *observability.Registry
	metrics  *observability.Metrics
	log      *slog.Logger
}

func NewPool(cfg config.Config, q *queue.Queue, c *cache.Cache, s *scraper.Scraper, lim *ratelimit.Limiter, br *observability.Registry, m *observability.Metrics, log *slog.Logger) *Pool {
	return &Pool{cfg: cfg, q: q, cache: c, scraper: s, limiter: lim, breakers: br, metrics: m, log: log}
}

// Run launches workers for every configured retailer plus a single
// scheduler goroutine that promotes due retries. Returns when ctx is done.
func (p *Pool) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for retailer, n := range p.cfg.RetailerConcurrency {
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(r string, idx int) {
				defer wg.Done()
				p.runWorker(ctx, r, idx)
			}(retailer, i)
		}
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		p.runScheduler(ctx)
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		p.runMetricsSampler(ctx)
	}()
	wg.Wait()
}

func (p *Pool) runWorker(ctx context.Context, retailer string, idx int) {
	log := p.log.With("retailer", retailer, "worker", idx)
	for {
		if ctx.Err() != nil {
			return
		}
		j, err := p.q.Pop(ctx, retailer, p.cfg.WorkerPollTimeout)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Error("queue pop failed", "err", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}
		if j == nil {
			continue
		}
		p.execute(ctx, log, j)
	}
}

func (p *Pool) execute(ctx context.Context, log *slog.Logger, j *queue.Job) {
	start := time.Now()
	labels := map[string]string{"retailer": j.Retailer}

	br := p.breakers.Get(j.Retailer)
	if !br.Allow() {
		p.metrics.Inc("prox_jobs_short_circuited_total", labels)
		log.Warn("circuit open; routing to DLQ", "query", j.Query, "attempt", j.Attempt)
		_ = p.q.Fail(ctx, j, 0)
		// Force DLQ regardless of attempts when breaker is open.
		_ = p.q.Complete(ctx, j)
		return
	}

	allowed, err := p.limiter.Allow(ctx, j.Retailer)
	if err != nil {
		log.Error("rate limiter error", "err", err)
	}
	if !allowed {
		p.metrics.Inc("prox_jobs_rate_limited_total", labels)
		_ = p.q.Fail(ctx, j, p.backoff(j.Attempt))
		return
	}

	products, err := p.scraper.Fetch(ctx, j.Retailer, j.Query)
	dur := time.Since(start)
	p.metrics.ObserveSince("prox_job_duration_seconds", labels, start)

	if err != nil {
		br.Record(false)
		p.metrics.Inc("prox_jobs_failed_total", labels)
		log.Error("job failed", "query", j.Query, "attempt", j.Attempt, "err", err, "dur_ms", dur.Milliseconds())
		_ = p.q.Fail(ctx, j, p.backoff(j.Attempt))
		if j.Attempt+1 > j.MaxRetries {
			p.metrics.Inc("prox_jobs_dlq_total", labels)
		} else {
			p.metrics.Inc("prox_jobs_retried_total", labels)
		}
		return
	}

	br.Record(true)
	entry := &cache.Entry{
		Retailer:  j.Retailer,
		Query:     j.Query,
		Products:  products,
		FetchedAt: time.Now(),
		Source:    "fresh",
	}
	if err := p.cache.Set(ctx, entry); err != nil {
		log.Error("cache set failed", "err", err)
	}
	if err := p.cache.Notify(ctx, j.Retailer, j.Query); err != nil {
		log.Debug("cache notify failed", "err", err)
	}
	if err := p.q.Complete(ctx, j); err != nil {
		log.Error("complete failed", "err", err)
	}
	p.metrics.Inc("prox_jobs_succeeded_total", labels)
	log.Info("job ok", "query", j.Query, "attempt", j.Attempt, "products", len(products), "dur_ms", dur.Milliseconds())
}

func (p *Pool) backoff(attempt int) time.Duration {
	d := time.Duration(float64(p.cfg.BaseBackoff) * math.Pow(2, float64(attempt)))
	if d > p.cfg.MaxBackoff {
		d = p.cfg.MaxBackoff
	}
	return d
}

func (p *Pool) runScheduler(ctx context.Context) {
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if _, err := p.q.PromoteScheduled(ctx); err != nil {
				p.log.Error("scheduler promote failed", "err", err)
			}
		}
	}
}

func (p *Pool) runMetricsSampler(ctx context.Context) {
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			for retailer := range p.cfg.RetailerConcurrency {
				if d, err := p.q.Depth(ctx, retailer); err == nil {
					p.metrics.SetGauge("prox_queue_depth", map[string]string{"retailer": retailer}, float64(d))
				}
				if d, err := p.q.DLQDepth(ctx, retailer); err == nil {
					p.metrics.SetGauge("prox_dlq_depth", map[string]string{"retailer": retailer}, float64(d))
				}
				st := p.breakers.Get(retailer).State()
				p.metrics.SetGauge("prox_breaker_state", map[string]string{"retailer": retailer}, float64(st))
			}
			if d, err := p.q.ScheduledDepth(ctx); err == nil {
				p.metrics.SetGauge("prox_scheduled_depth", nil, float64(d))
			}
		}
	}
}
