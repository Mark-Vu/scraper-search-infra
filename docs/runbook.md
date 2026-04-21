# Runbook

## Deploy (local prototype)

1. Install Go 1.22+ and Docker.
2. `make deps` to fetch modules.
3. `make redis` to bring up Redis on `127.0.0.1:6379`.
4. `make api` in one terminal, `make worker` in another.
5. Hit `http://localhost:8080/healthz` to confirm liveness.

For a real deployment, build with `go build -o bin/api ./cmd/api && go
build -o bin/worker ./cmd/worker`, ship two container images, run them
behind ALB / Service Discovery, and point `REDIS_ADDR` at ElastiCache.

## Configuration

All settings are env-driven (defaults are fine for local). See
`internal/config/config.go` for the full list. Notable knobs:

- `CACHE_TTL` — total cache lifetime (default `10m`).
- `STALE_AFTER` — soft freshness window; older entries return immediately
  but trigger background refresh (default `2m`).
- `JOB_DEDUPE_TTL` — how long the dedupe lock is held (default `30s`).
- `MAX_RETRIES`, `BASE_BACKOFF`, `MAX_BACKOFF` — retry policy.
- `API_WAIT_FOR_FRESH` — max time API blocks waiting for the first worker
  result on a pure cache miss (default `800ms`).
- `BREAKER_*` — circuit breaker tuning per retailer.

## Day-2 operations

### Inspect queues / DLQs

```
docker exec -it prox-redis redis-cli LLEN prox:q:flakybox
docker exec -it prox-redis redis-cli LRANGE prox:dlq:flakybox 0 -1
docker exec -it prox-redis redis-cli ZCARD prox:scheduled
```

Or `curl localhost:8080/metrics | grep prox_queue_depth`.

### Replay a DLQ entry

```
docker exec -it prox-redis redis-cli LPOP prox:dlq:flakybox
# inspect, then re-POST it via /scrape if you want to retry.
```

### See breaker state

```
curl -s localhost:8080/breakers | jq .
```

A retailer in `open` is being short-circuited; new jobs land in DLQ and
search reads serve degraded (stale) results.

### Disable a retailer

Set `RETAILER_CONCURRENCY` for that retailer to 0 in `config.go` (or
extend `Config` to accept a `DISABLED_RETAILERS` env), restart workers.
The API still serves cached entries for that retailer.

## Incident triage flow

1. **Page received** — start from `/metrics` and `/breakers`.
2. **Identify scope** — is it one retailer (per-retailer counters /
   breaker open) or platform-wide (all retailers failing, queue depths
   climbing)?
3. **Confirm safety nets** — DLQ depth bounded? Breaker actually open?
   Scheduled-retry depth not pathological?
4. **Mitigate** — for a single bad retailer, lower `RETAILER_CONCURRENCY`
   and let the breaker handle the rest. For platform issues, drop API
   `API_WAIT_FOR_FRESH` to 0 to fully degrade to cache and stop pressuring
   workers.
5. **Investigate** — grep structured logs by `retailer` and `req_id`. The
   API log line per request includes `req_id`; worker logs include
   `retailer` + query so a join across log streams is trivial.
6. **Recover** — replay DLQ contents once root cause is fixed.
7. **Postmortem** — record breaker open events, DLQ counts, and any
   config changes.

## Alert examples (suggested wiring)

These are the alerts I would wire first; thresholds are starting points
and should be tuned against real volume:

- `rate(prox_jobs_failed_total[5m]) / rate(prox_jobs_succeeded_total[5m]) > 0.2`
  for any retailer for 10m.
- `prox_breaker_state == 1` (open) for any retailer for 5m.
- `prox_dlq_depth > 50` for 10m.
- `prox_queue_depth > 500` for 5m (worker pool stalled).
- `histogram_quantile(0.95, rate(prox_http_request_duration_seconds_bucket[5m])) > 1`
  for `/search` for 10m.
- Synthetic check on `/healthz` + `/search?q=milk`.

Route the first three to a low-noise channel (paging) and the rest to a
team channel (informational). Avoid paging on a single failed scrape;
pages should fire on patterns the on-call can act on.

## Debugging tips

- Reproduce fast by hitting `/scrape` directly with `curl -X POST`.
- Logs include `dur_ms` for both HTTP requests and worker jobs.
- Cache and queue Redis keys are namespaced (`cache:`, `prox:q:`,
  `prox:dlq:`, `prox:scheduled`, `prox:dedupe:`) so a `KEYS prox:*` is
  cheap during local debugging.
- The mock scraper simulates retailer failure rates configured in
  `internal/scraper/scraper.go`; bump `flakybox` to `1.0` to force
  breaker opens during demos.
