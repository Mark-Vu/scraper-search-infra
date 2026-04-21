# Scale, Reliability & Cost Strategy

Target: 5,000 active users * 3 searches/day = ~15,000 searches/day, with
6 retailers today and 10+ planned. Each user-visible search may fan out
to multiple retailers, so the worst-case raw scrape demand is on the
order of 90,000 retailer calls/day (~1/s average, peaky). The whole
strategy below is built around making the actual scrape volume an order
of magnitude lower than the search volume.

## What is preloaded

- **Nightly:** the top-N most-searched queries per retailer (covers the
  long tail of repeat searches), category landing pages, and known
  staples (milk, eggs, bread, etc.). This is a cron / EventBridge
  Scheduler job that POSTs to `/scrape` for each (retailer, query).
- **Weekly:** slow-moving catalog metadata, retailer/store coverage
  metadata, and any seed data that rarely changes.

## What is on-demand

- Long-tail / unique searches not covered by preload.
- Stale cache entries (older than `STALE_AFTER`) — served immediately,
  refreshed in the background.
- Targeted refreshes triggered by callers via `POST /scrape`.

## Preventing duplicate execution

When many users search the same item the system collapses the work:

1. API normalizes the query (lowercase, trim) so semantically identical
   queries hash to the same key.
2. Cache lookup; a fresh hit returns without touching the queue.
3. On miss/stale, the API enqueues a job. The queue uses a
   `SETNX prox:dedupe:<retailer>:<query>` lock with TTL; concurrent
   enqueues for the same key get `ErrDuplicate` and silently no-op.
4. The lock is held until the worker finishes (success or DLQ), so the
   next refresh can start after.

Net effect: a thundering herd of 500 users searching "milk" produces at
most one scrape job per retailer.

## Caching

- TTL-based cache in Redis with a separate freshness window:
  - Within `STALE_AFTER` (default 2m): serve as `Fresh`, no refresh.
  - Past `STALE_AFTER` but within `CACHE_TTL` (default 10m): serve as
    `Stale` and trigger an async refresh; user gets a `degraded` marker.
  - Past `CACHE_TTL`: treated as `Missing`; API briefly waits
    (`API_WAIT_FOR_FRESH`, default 800ms) for the first refresh result
    via Redis pub/sub before responding.
- TTLs can be tuned per retailer based on volatility (volatile retailers
  get a shorter `STALE_AFTER`).

## Keeping search latency low

- Cache reads are O(1) Redis GETs in parallel across retailers.
- Async refresh means stale reads are immediate — users never wait for a
  scrape unless we have literally nothing for that query.
- The bounded `API_WAIT_FOR_FRESH` puts an upper bound on tail latency
  even on cold caches.
- Per-retailer worker pools mean one slow retailer cannot block others
  from filling the cache for the same search.

## Scaling to 5,000+ users

- The API and worker are stateless Go binaries — scale horizontally with
  ECS service desired-count or Kubernetes HPA based on `prox_queue_depth`
  and `prox_http_request_duration_seconds`.
- Redis ElastiCache (small instance) easily handles the read/write rates
  at this scale; switch to cluster mode only if cache hit rates push us
  past a single primary.
- Replace per-retailer Redis lists with SQS queues per retailer when we
  outgrow a single Redis (each SQS queue has effectively unlimited
  throughput) — the `internal/queue` package abstraction is the only
  change point.
- Search store: keep results in cache for the prototype; introduce
  OpenSearch / Postgres only when we need cross-retailer ranking or
  history.

## Where to focus to minimize cloud spend

- **Cache aggressively, expire smartly.** Every fresh hit is a scrape
  call and proxy egress we did not pay for. Tune `STALE_AFTER` per
  retailer and per query class (volatile vs evergreen).
- **Dedupe upstream.** The `SETNX` job lock prevents N duplicate scrapes
  for popular queries — the single biggest spend reducer.
- **Cap concurrency per retailer.** Bounded worker concurrency stops
  runaway worker scale-out from inflating proxy bills, especially during
  incidents.
- **Per-retailer rate limit.** Keeps us under each retailer's free tier
  / friendly thresholds and prevents account bans (which would cost
  much more than throttling).
- **Circuit breakers + degraded mode.** When a retailer is down, we stop
  paying to retry and instead serve cached results. Saves both compute
  and proxy spend during partial outages.
- **Preload only what users actually search.** Drive nightly preload
  from real search-frequency data, not full catalog crawls.
- **Right-size everything.** ECS Fargate Spot for workers (interruptible
  is fine because the queue makes them safely retryable), reserved
  capacity for the API, smallest ElastiCache that fits the working set.
- **Metrics-driven cost watch.** Alert on `prox_refresh_enqueued_total`
  spikes — they are a leading indicator of either a cache regression or
  a traffic anomaly that will translate directly into proxy spend.
