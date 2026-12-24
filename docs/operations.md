# Operations & Testing

## Health Probes

OxidePHP serves built-in health endpoints with zero PHP execution:

- **Main listener**: `GET` and `HEAD` on `/healthz` and `/up` return `200 OK` (`{"status":"ok"}`) when ready, or `503 Service Unavailable` while starting, draining, or when no PHP worker has been running for 3 seconds (`{"status":"unhealthy"}`).
- **Admin listener** (`127.0.0.1:9090` by default): `GET /healthz` checks runtime readiness and that PHP workers are running. In AMQP mode, it also verifies an active broker connection.

## Admin Stats & Prometheus Metrics

The isolated admin server (`OXIDE_ADMIN_LISTEN`) exposes:

- `GET /_oxide/stats`: JSON snapshot of request counts, status classes, cache hits/misses, active connections, worker health, PHP memory, process RSS, and AMQP stats.
- `GET /metrics`: Prometheus exposition format.

Key Prometheus metrics include:

- `oxide_up`, `oxide_info{php_version}`
- `oxide_requests_total`, `oxide_http_responses_total{status_class}`
- `oxide_request_duration_seconds{source}`: time until the response headers are ready, by who answered: `php`, `cache` (edge cache) or `static` (static files and the public `/_oxide/stats`). Health checks and rejected requests are not included.
- `oxide_php_queue_wait_seconds`, `oxide_php_execution_seconds`: how long requests waited for a free worker, and how long PHP then worked on them. For streams, execution lasts until the last chunk. In Fiber workers it includes the time a request was suspended.
- `oxide_php_queue_depth`, `oxide_php_workers_busy`: requests waiting for a worker right now, and workers that have at least one request or AMQP message
- `oxide_active_connections`, `oxide_in_flight_requests`
- `oxide_edge_hits_total`, `oxide_cache_hits_total`, `oxide_cache_misses_total`
- `oxide_compressed_responses_total`, `oxide_streamed_responses_total`
- `oxide_timed_out_requests_total`: requests ended by `OXIDE_REQUEST_TIMEOUT`. A `504` your application returns is not included.
- `oxide_rejected_requests_total{reason}`: requests answered without PHP: `overloaded` (the PHP queue is full), `shutting_down`, `body_too_large`, `headers_too_large`, `request_timeout`, `unsupported`, `bad_request`. `oxide_rejected_body_too_large_total` is kept for existing dashboards.
- `oxide_rejected_connections_total`: connections closed because of `OXIDE_MAX_CONNECTIONS`
- `oxide_client_aborts_total{phase}`: clients that disconnected while `waiting` for the response or while it was `streaming`
- `oxide_php_errors_total`: uncaught exceptions and fatal errors. Exceptions that Laravel or a Fiber worker script catches and turns into a response are not included.
- `oxide_php_workers_active`, `oxide_php_worker_recycles_total`, `oxide_php_worker_restarts_total`, `oxide_php_gc_runs_total`
- `oxide_php_memory_bytes`, `oxide_php_peak_memory_bytes`, `oxide_process_resident_memory_bytes`
- `oxide_log_lines_dropped_total`: log lines lost because stderr was read too slowly. Should stay at 0.
- AMQP metrics (when enabled): `oxide_amqp_connected`, `oxide_amqp_messages_received_total`, `oxide_amqp_messages_handled_total{outcome}`, `oxide_amqp_processing_seconds` (time PHP worked on a message, consumers only), `oxide_amqp_in_flight`, `oxide_amqp_reconnects_total`, `oxide_amqp_published_total`, `oxide_amqp_publish_errors_total`

All `_seconds` metrics are histograms with 16 buckets from 0.1 ms to 10 s.

Every request ends up in exactly one place, so `oxide_requests_total` equals the sum of `oxide_http_responses_total` plus `oxide_client_aborts_total{phase="waiting"}` plus the requests still in flight. Health checks on the main listener are included. In the same way, a settled AMQP message counts under exactly one `outcome`.

### Grafana Dashboard & Alerts

- [`monitoring/grafana-dashboard.json`](monitoring/grafana-dashboard.json): import it in Grafana under **Dashboards > New > Import** and pick your Prometheus data source.
- [`monitoring/prometheus-alerts.yml`](monitoring/prometheus-alerts.yml): example alert rules. Add the file to `rule_files` in `prometheus.yml` and adjust the thresholds.

Prometheus has to reach the admin listener, which only accepts local connections by default. Set `OXIDE_ADMIN_LISTEN=0.0.0.0:9090` in a container, and do not publish that port to the internet.

### Slow Application or Too Few Workers?

- **Execution time is high, queue wait is low**: the application itself is slow. Profile it.
- **Queue wait is high**: all workers are busy. Add workers (`OXIDE_WORKERS`) if there is CPU left, or use Fiber workers if requests mostly wait for I/O.
- **`oxide_rejected_requests_total{reason="overloaded"}` rises**: the queue is full too, and clients get `503`. A larger `OXIDE_MAX_QUEUE` only helps with short bursts.

```promql
# 95th percentile of the time spent waiting for a worker
histogram_quantile(0.95, sum by (le) (rate(oxide_php_queue_wait_seconds_bucket[5m])))
```

## Logs

OxidePHP logs to stderr. Set `OXIDE_LOG_FORMAT=json` in production: every line is then one JSON object, including PHP errors with line breaks in them.

```json
{"timestamp":"2026-01-31T12:00:00.123Z","level":"ERROR","event":"php","message":"PHP request handler: Uncaught ...","worker":3,"request_id":"5f1c02aa-1f","trace_id":"0af7651916cd43dd8448eb211c80319c"}
{"timestamp":"2026-01-31T12:00:00.124Z","level":"ERROR","event":"http_access","method":"GET","path":"/orders","status":500,"latency_ms":12.40,"client_ip":"10.0.0.7","request_id":"5f1c02aa-1f","trace_id":"0af7651916cd43dd8448eb211c80319c"}
```

| `event` | Content |
| --- | --- |
| `http_access` | One request. See [Access Log](#access-log) |
| `php` | PHP errors, warnings and `error_log()`. Fatal errors and uncaught exceptions are `ERROR`, warnings `WARN`, everything else `INFO` |
| `runtime`, `amqp` | Startup, worker restarts, broker connection |
| `overloaded` | Number of requests `rejected` with `503` since the last such line |
| `log_dropped` | Number of log lines lost because stderr was read too slowly |

- Messages longer than about 15 KB are cut and marked with `"truncated":true`, because Docker splits lines at 16 KB.
- Lines are written by a background thread, so a slow log collector does not slow down requests. If it falls more than 1 MB behind, lines are dropped, access log lines first. `oxide_log_lines_dropped_total` counts them.

### Access Log

`OXIDE_ACCESS_LOG=all` logs every request except health checks, including static files, edge cache hits and rejected requests. A client that disconnected before its response is logged with status `499`. With `errors` (the default), only `5xx` responses are logged, and requests rejected because of overload are summed up in one line per second instead of one line each.

### Request IDs

Each request that reaches PHP has one ID, which is the same in the access log, in the PHP log lines, in the `X-Request-Id` response header and in the `X-Request-Id` request header that PHP sees. A valid ID sent by the client is kept (up to 128 letters, digits, `-`, `_` and `.`). Otherwise OxidePHP generates one. If the client sends a W3C `traceparent` header, its trace ID is logged as `trace_id`.

- With `OXIDE_ACCESS_LOG=off` no IDs are generated, except in gateway mode.
- Static files and edge cache hits log the client's ID, but do not generate one.
- In AMQP mode, PHP log lines have the `correlation_id` of the message as `request_id`, and the trace ID from its `traceparent` header.

### Laravel

Laravel's `stderr` channel writes to stderr itself, so OxidePHP does not format those lines. Give them JSON and the request ID in two steps:

1. Set `LOG_CHANNEL=stderr` and `LOG_STDERR_FORMATTER=Monolog\Formatter\JsonFormatter`. If you use `php artisan config:cache`, set them before it runs.
2. Add the ID to Laravel's log context in a global middleware (Laravel 11 or later):

```php
public function handle(Request $request, Closure $next): Response
{
    Context::add('request_id', $request->header('X-Request-Id'));

    return $next($request);
}
```

### Your Own Metrics

PHP code running in the server or a RabbitMQ consumer can add counters and gauges to `/metrics`:

```php
oxide_metric_inc('app_orders_total', ['channel' => 'web']);        // add 1
oxide_metric_inc('app_revenue_cents_total', [], $order->total);    // add more
oxide_metric_set('app_import_queue_size', $waiting);               // set a gauge
```

Values are shared by all workers and start at zero when the container starts. Use labels with few distinct values: the runtime keeps at most 2,000 combinations and refuses new ones with a warning. Names starting with `oxide_` are reserved, apart from the `oxide_events_*` metrics of the `oxidephp/laravel` package.

## Worker Lifecycle & Hardening

- **Container CPU detection**: Automatically reads cgroup v1 and v2 quotas so `OXIDE_WORKERS` and `OXIDE_HTTP_THREADS` do not oversubscribe container CPU limits.
- **Auto-respawn**: A PHP worker that dies while serving is restarted at once. One that fails while booting is retried forever, with a delay growing from 100 ms to 10 s (`oxide_php_worker_restarts_total`).
- **Memory & request recycling**: Workers recycle cleanly when exceeding `OXIDE_MAX_MEMORY_MB` or `OXIDE_MAX_REQUESTS`, and run cycle GC every `OXIDE_GC_INTERVAL` requests.
- **Watchdog timeout**: `OXIDE_REQUEST_TIMEOUT` aborts runaway PHP requests and returns `504 Gateway Timeout` without per-request syscalls. For streamed responses the timeout restarts with every chunk.
- **Graceful shutdown**: On `SIGTERM` or `SIGINT`, `/healthz` switches to `503` (`draining`) and OxidePHP waits up to `OXIDE_DRAIN_TIMEOUT` seconds for in-flight HTTP requests or AMQP deliveries to finish.

## Repository Layout

```text
src/       Blood HTTP engine, edge cache, static files, CLI parser, proxy/logging, FFI, tests
csrc/      Embedded ZTS libphp SAPI bridge, Vyukov worker pool, Laravel hydration, Fiber async I/O, AMQP host
php/       Persistent HTTP, Fiber async, and RabbitMQ/AMQP worker scripts (plain PHP and Laravel)
docker/    Multi-stage runtime Dockerfile, Laravel examples, Docker Compose harness
scripts/   Extension installer, verification matrix, AMQP tests, soak tests, benchmark comparison
tools/     PGO training workload, request parser fuzz target
```

## Verification & Test Suite

All builds and tests run inside Docker with no local Blood or PHP toolchain required:

```bash
# Blood type/effect check and unit tests (for any supported PHP version)
docker build -f docker/Dockerfile.runtime --build-arg PHP_VERSION=<version> --build-arg ENABLE_PGO=0 --target test .

# Full compatibility matrix: PHP 8.2 to 8.6 and Laravel 12 to 13
./scripts/verify-matrix.sh

# Single-version quick check (filter PHP_VERSIONS and LARAVEL_MATRIX as needed)
PHP_VERSIONS="<version>" LARAVEL_MATRIX="13:<version>" ./scripts/verify-matrix.sh

# Live RabbitMQ consumer, publisher confirms, heartbeats, timeouts, DLX, and drain tests
./scripts/verify-amqp.sh

# Regression checks: streaming, disconnects, worker recovery, cache safety, limits (needs Python 3.9+)
./scripts/verify-regressions.py oxidephp:php<version>

# Everything CI runs against an already built image, side by side
./scripts/verify-all.sh <php-version> <laravel-version> amqp

# Mixed-workload stability and memory-leak soak test
./scripts/soak-test.sh
```

### CI Caching

Compiling PHP is by far the slowest step, so the `toolchain` stage of `docker/Dockerfile.runtime` (PHP, phpredis, Blood) is cached in GHCR under a hash of its inputs (`scripts/ci-toolchain-key.sh`). The `Warm toolchain cache` workflow builds missing entries daily and after toolchain changes on `main`. Keep things that change often below the `END OF TOOLCHAIN` line.
