# Prox Search & Scrape Prototype

Reliable, cost-aware grocery search infrastructure prototype for the Prox
technical assessment (Track A primary, Track B operational layer included).

The prototype is a Go service split into an HTTP API (stdlib `net/http`)
and a worker pool, coordinated through Redis. It demonstrates:

- Cached search reads with TTL and a separate freshness window.
- Per-(retailer, query) job dedupe so many users searching the same item
  collapse to a single scrape execution.
- Per-retailer queues, concurrency caps, rate limiting, retries with
  exponential backoff, dead-letter queue, and circuit breakers.
- Structured logs, in-process Prometheus-format `/metrics`, and `/breakers`.

## Architecture (1-minute version)

```
client -> /search -> cache lookup
                      |  fresh  -> return immediately
                      |  stale  -> return + async refresh (degraded marker)
                      \  miss   -> enqueue + briefly wait for first hit

worker pool (N goroutines per retailer)
   pop job -> breaker check -> rate limit -> scrape -> cache write + notify
            -> on failure: backoff retry, then DLQ
```

Redis holds the cache, dedupe locks, work queues, scheduled-retry zset,
DLQs, and rate-limit counters. See [`docs/architecture.md`](docs/architecture.md).

## Install

Required:

- Go 1.22 or newer
- Docker (or any Redis 7 server reachable on `127.0.0.1:6379`)

```
git clone <this repo>   # or just open this folder
cd prox
make deps               # go mod tidy
```

## Run

In three terminals:

```
# 1) start Redis
make redis

# 2) start the API on :8080
make api

# 3) start the worker pool
make worker
```

Try it:

```
curl -s 'http://localhost:8080/search?q=milk' | jq .
curl -s 'http://localhost:8080/search?q=milk' | jq .   # second call hits cache
curl -s 'http://localhost:8080/search?q=eggs&retailers=fastmart,slowfresh' | jq .
curl -s 'http://localhost:8080/metrics' | head -n 40
curl -s 'http://localhost:8080/breakers' | jq .
curl -s -X POST 'http://localhost:8080/scrape' \
  -H 'content-type: application/json' \
  -d '{"retailer":"flakybox","query":"bread"}'
```

`make demo` runs a small scripted demo against a running stack.

Stop everything with `Ctrl-C` in each terminal and `make down`.

## Layout

- [`cmd/api`](cmd/api) — HTTP server entrypoint
- [`cmd/worker`](cmd/worker) — worker pool entrypoint
- [`internal/api`](internal/api) — handlers, middleware, request flow
- [`internal/queue`](internal/queue) — Redis-backed queue, dedupe, retries, DLQ
- [`internal/worker`](internal/worker) — per-retailer workers, scheduler, sampler
- [`internal/cache`](internal/cache) — TTL cache + freshness + pubsub
- [`internal/scraper`](internal/scraper) — mock retailers (latency, failure)
- [`internal/ratelimit`](internal/ratelimit) — per-retailer fixed-window limit
- [`internal/observability`](internal/observability) — slog logger, metrics, circuit breaker
- [`docs/`](docs) — architecture, runbook, scale/reliability/cost strategy
