# Architecture

## Goals

Support fast, scalable, cost-efficient product search across a growing set
of grocery retailers (6 today, 10+ planned) for ~5,000 active users at 3
searches each per day. Avoid redundant scraping, return search results
quickly, and isolate retailer failures.

## High-level diagram

```
                +-----------------------+
                |        Clients        |
                +-----------+-----------+
                            |
                            v
                  +---------+---------+
                  |    Search API     |   stdlib net/http
                  |   (cmd/api)       |
                  +----+-------+------+
                       |       |
            cache reads|       | enqueue refresh (deduped)
                       v       v
+----------------+  +---------------+   +------------------+
|   Redis cache  |  |  Redis queue  |   |  Pub/Sub channel |
|   cache:<r>:<q>|  |  prox:q:<r>   |   |  refresh:<key>   |
+--------+-------+  +-------+-------+   +---------+--------+
         ^                  |                     ^
         |                  v                     |
         |         +--------+---------+           |
         |         |  Worker pool     |  cmd/worker
         |         |  N per retailer  |
         |         +---+----+----+----+
         |             |    |    |
         |   rate limit|    |    |breaker
         |             v    v    v
         |          +-----------------+
         |          | Mock retailers  |  scraper.New()
         |          +--------+--------+
         |                   |
         | success: cache.Set + Notify
         +--------------------+
```

Failure paths:

- Retry with exponential backoff via `prox:scheduled` ZSET.
- Exhausted retries land in `prox:dlq:<retailer>`.
- Per-retailer circuit breaker shorts work to DLQ when failure rate
  crosses threshold; degraded reads still serve cached results.

## Preloaded vs on-demand

| Class | What | How |
| --- | --- | --- |
| Preloaded nightly | Top N popular queries per retailer, staples, category landing pages | A nightly job (cron / EventBridge schedule) calls `/scrape` for each (retailer, query) |
| Preloaded weekly | Slow-changing catalog metadata, retailer/store metadata | Lower-frequency scheduled job |
| On-demand | Long-tail searches, stale entries needing refresh | Triggered automatically by API on `Stale` or `Missing` cache reads |

## Queueing / orchestration

- One **Redis list per retailer** (`prox:q:<retailer>`) so a slow or broken
  retailer cannot starve other retailers' workers.
- One **scheduled-retry ZSET** (`prox:scheduled`) holding delayed retries
  scored by ready-at time; a single goroutine promotes due items every
  500ms back into the per-retailer list.
- One **DLQ list per retailer** (`prox:dlq:<retailer>`) for visibility and
  manual replay.
- **Dedupe key** (`prox:dedupe:<retailer>:<query>`) acquired with `SETNX`
  + TTL ensures only one in-flight job per (retailer, query) regardless of
  how many users trigger it.

In production this maps cleanly to:

- API: API Gateway + ECS/Fargate (or Lambda).
- Queue: SQS standard queues per retailer.
- Scheduled retries: SQS message timers / SQS delay queues / EventBridge
  Scheduler.
- DLQ: native SQS DLQ.
- Cache and dedupe lock: ElastiCache Redis (or DynamoDB with TTL for the
  cache; SQS message-group keys for dedupe).

## Secret and credential management

- Local: env vars (see `internal/config/config.go`). No secrets are needed
  for the mock scraper.
- Production: AWS Secrets Manager for retailer credentials, proxy keys,
  and any signed-URL tokens; loaded at task startup via the AWS SDK and
  cached in-process. SSM Parameter Store for non-secret configuration.
- Workers and API run with separate IAM roles; the worker role is the
  only role with permission to read scraping credentials.

## Logging and monitoring

- All logs are JSON via `log/slog` so they can be ingested into CloudWatch
  Logs / Loki / Datadog without re-parsing.
- Metrics exposed in Prometheus text on `GET /metrics`. Examples:
  - `prox_jobs_succeeded_total{retailer="..."}` / `prox_jobs_failed_total`
  - `prox_jobs_retried_total`, `prox_jobs_dlq_total`
  - `prox_job_duration_seconds_bucket{...}` (histogram)
  - `prox_queue_depth{retailer="..."}`, `prox_dlq_depth{...}`,
    `prox_scheduled_depth`
  - `prox_search_cache_hits_total{kind="fresh|stale"}`, `..._misses_total`
  - `prox_refresh_enqueued_total`, `prox_refresh_deduped_total`
  - `prox_breaker_state{retailer="..."}` (0=closed, 1=open, 2=half-open)
  - `prox_http_requests_total`, `prox_http_request_duration_seconds`
- Health: `/healthz`, `/readyz`. Breaker introspection: `/breakers`.

## Failure isolation

- **Per-retailer queues + concurrency caps** limit the blast radius of a
  single retailer being slow or unavailable.
- **Per-retailer rate limit** prevents bursty queries from getting the
  account banned and from inflating proxy spend.
- **Per-retailer circuit breaker** opens after a configurable failure rate
  and short-circuits new work to DLQ until cooldown; serves degraded
  cached results in the meantime.
- **Dedupe lock** prevents thundering-herd from duplicating scrape work
  during incidents.
- **Bounded API wait** (`API_WAIT_FOR_FRESH`, default 800ms) prevents
  worker latency from leaking into user-visible search latency.

## Why Redis for the prototype

For a 5,000-user prototype Redis is cheap, fast, and provides every
primitive needed (lists, ZSETs, SETNX, pub/sub, INCR/EXPIRE) in a single
service. The interfaces in `internal/queue` and `internal/cache` are
narrow and could be backed by SQS+ElastiCache, or DynamoDB+SQS, without
changing call sites.
