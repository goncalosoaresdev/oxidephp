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
- `oxide_request_duration_seconds` (12-bucket histogram from 1 ms to 10 s)
- `oxide_active_connections`, `oxide_in_flight_requests`
- `oxide_edge_hits_total`, `oxide_cache_hits_total`, `oxide_cache_misses_total`
- `oxide_compressed_responses_total`, `oxide_streamed_responses_total`
- `oxide_timed_out_requests_total`, `oxide_rejected_body_too_large_total`
- `oxide_php_workers_active`, `oxide_php_worker_recycles_total`, `oxide_php_worker_restarts_total`, `oxide_php_gc_runs_total`
- `oxide_php_memory_bytes`, `oxide_php_peak_memory_bytes`, `oxide_process_resident_memory_bytes`
- AMQP metrics (when enabled): `oxide_amqp_connected`, `oxide_amqp_messages_received_total`, `oxide_amqp_messages_handled_total{outcome}`, `oxide_amqp_in_flight`, `oxide_amqp_reconnects_total`, `oxide_amqp_published_total`, `oxide_amqp_publish_errors_total`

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
- **Structured logging**: Use `OXIDE_LOG_FORMAT=json` and `OXIDE_ACCESS_LOG=all` (or `errors` for 5xx only) in production.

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
