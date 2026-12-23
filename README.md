<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/oxidephp-logo-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="assets/oxidephp-logo-light.svg" />
    <img alt="OxidePHP" src="assets/oxidephp-logo-light.svg" width="380" />
  </picture>
</p>

<p align="center">
  <a href="https://github.com/goncalosoaresdev/oxidephp/actions/workflows/ci.yml"><img src="https://github.com/goncalosoaresdev/oxidephp/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT" /></a>
  <a href="#supported-versions--bundled-extensions"><img src="https://img.shields.io/badge/PHP-8.2%20--%208.6-777BB4.svg" alt="PHP Versions" /></a>
</p>

High-performance HTTP & RabbitMQ/AMQP application server for **PHP** and **Laravel**, built in **[Blood](https://github.com/anomalyco/blood)** (`v0.0.19`, full LTO + 2-pass LLVM PGO) with an embedded, PGO-optimized **ZTS `libphp`** engine.

No PHP-FPM, no Nginx/Caddy sidecar, and no Laravel Octane required — a single ~1.3 MB container binary handles RFC-9112 HTTP/1.1 parsing, static assets, zero-copy L1 edge caching, compression, streaming, non-blocking Fiber I/O, RabbitMQ consumers/publishers, and persistent PHP worker threads in-process.

> **Note:** The previous Rust implementation (`Tokio` + `Hyper`) is archived on the [`legacy/rust-runtime`](../../tree/legacy/rust-runtime) branch.

---

## Key Features

- **In-Process Embedded ZTS `libphp` + Lock-Free Vyukov Rings** — Dedicated OS worker threads running persistent PHP workers compiled with Profile-Guided Optimization (PGO), OPcache, and 64 MB tracing JIT. Requests cross between epoll HTTP shards and PHP workers through cache-line-padded, 100% lock-free Vyukov ring buffers with sleep-boundary Dekker wakeups.
- **Zero-Octane Laravel Integration** — Hydrates `Illuminate\Http\Request` lazily in C (including percent-decoded query strings, cookies, `x-www-form-urlencoded`, `multipart/form-data` file uploads with `mkstemp` + `SG(rfc1867_uploaded_files)` registration + automatic cleanup, and `Host`-derived server variables) and flushes per-request state (`auth`, `session`, `cookie`, `view`, `url`, `locale`, scoped instances, and uncommitted DB transactions) automatically.
- **Native Streaming Downloads & SSE** — `BinaryFileResponse` (`response()->download()->deleteFileAfterSend()`), `StreamedResponse` (`response()->streamDownload()`), and `oxide_stream_start()` / `oxide_stream_chunk()` stream directly through the runtime.
- **PHP Fiber + Non-Blocking Async I/O** — Optional async worker mode (`laravel-async-worker.php` / `async-bench-worker.php`) multiplexing concurrent PHP Fibers over a shared epoll event loop (`oxide_submit_sleep()`, `libcurl` `curl_multi` HTTP/2+HTTPS `oxide_submit_http()`, and pooled binary-safe RESP2 Redis `oxide_submit_redis()` / `OXIDE_ASYNC_REDIS=true`).
- **Native RabbitMQ / AMQP 0-9-1 Runtime** — Run the same `oxidephp` binary as a dedicated AMQP consumer (`OXIDE_MODE=amqp`) with background heartbeats, automatic reconnect/backoff, `basic.qos` prefetch, channel-scoped `ack`/`nack`/`requeue`/`reject`, poison-pill redelivery caps, graceful `SIGTERM` drain, `/healthz` + `/metrics`, and a dedicated pooled `oxide_amqp_publish()` bridge available in both HTTP and AMQP modes.
- **Direct Zero-Copy Edge Layer**
  - Zero-alloc pre-formatted `/healthz` & `/up` probes (`GET` and `HEAD`).
  - Hardened static file serving (`OXIDE_PUBLIC_DIR`) with `realpath` containment, dotfile/symlink/`.php` blocking (allowing `/.well-known/`), `ETag` / `304 Not Modified`, HTTP `Range` (`206 Partial Content` / `416`), and on-the-fly `zstd`/`gzip` compression.
  - RFC-aware in-memory response cache with shard-local L1 pre-serialized wire buffers (Host-partitioned, `Authorization` / `Cookie` / `Set-Cookie` / `Vary` / `Cache-Control` safe, pre-compressed `zstd` & `gzip` variants).
- **Production Hardening**
  - Runs as non-root user `oxide` (`uid=1000`) by default; auto-respawning PHP worker supervisor with exponential backoff (`oxide_php_worker_restarts_total`).
  - Strict RFC 9112 parsing & request-smuggling rejection, response CRLF/hop-by-hop header sanitization, bounded connections (`OXIDE_MAX_CONNECTIONS`), body size cap (`413`), header/body read timeouts (`408`), and zero-syscall atomic per-request execution watchdog (`504`).
  - Isolated admin listener (`127.0.0.1:9090` by default) exposing JSON `/_oxide/stats` and Prometheus `/metrics` (with status-class counters and 12-bucket request latency histograms).
  - Automatic `X-Request-Id` generation/propagation, W3C `traceparent` forwarding, `OXIDE_TRUSTED_PROXIES` CIDR anti-spoofing client IP resolution, optional `--gateway-mode` & `--unix-socket` listener, and configurable structured access logging (`OXIDE_ACCESS_LOG=off|errors|all`, `pretty` or `json`).
  - Fail-fast worker startup barrier and graceful `SIGTERM`/`SIGINT` connection draining.
  - Automatic cgroup v1/v2 CPU detection to prevent thread oversubscription in containers.

---

## Supported Versions & Bundled Extensions

| Stack | Supported Versions |
|---|---|
| **PHP (ZTS)** | `8.2`, `8.3`, `8.4`, `8.5`, `8.6` |
| **Laravel** | `12.x` (PHP `8.2–8.5`), `13.x` (PHP `8.3–8.6`) |

**Bundled PHP Extensions:** `pdo_mysql`, `mysqli` (`mysqlnd`), `pdo_sqlite`, `redis` (`phpredis`), `sodium` (+ `argon2i`/`argon2id` password hashing), `zip`, `soap`, `intl`, `exif`, `sockets`, `bcmath`, `curl`, `mbstring`, `openssl`, `fileinfo`, `xml`, `dom`, `simplexml`, `pcntl`, `session`, `zlib`, `Zend OPcache`.

### Installing Additional PHP Extensions

Every OxidePHP image ships with `install-oxide-extensions` (plus `phpize`, `php-config`, and ZTS PHP headers) so downstream Dockerfiles can add bundled PHP core extensions or PECL extensions in a single slim layer — temporary build tools and `-dev` headers are automatically purged while keeping only minimal runtime shared libraries:

```dockerfile
FROM ghcr.io/goncalosoaresdev/oxidephp:php8.3

# OxidePHP runs as non-root `oxide` (uid=1000) by default; switch to root briefly to build extensions
USER root
RUN install-oxide-extensions pdo_pgsql gd amqp igbinary

# Pin a specific PECL version or pass custom compile/configure flags:
RUN OXIDE_EXT_CFLAGS="-O3" \
    OXIDE_EXT_CONFIGURE_FLAGS="--with-webp --with-jpeg" \
    install-oxide-extensions amqp-2.1.2
USER oxide
```

Run `install-oxide-extensions --list` to inspect the built-in extension catalog, or pass `OXIDE_EXT_APT_BUILD_DEPS` / `OXIDE_EXT_APT_RUNTIME_DEPS` for arbitrary third-party PECL packages needing custom system libraries.

---

## Quick Start

### 1. Build the OxidePHP Image

```bash
# Build for PHP 8.3 (change PHP_VERSION to 8.2, 8.3, 8.4, 8.5, or 8.6)
docker build \
  -f docker/Dockerfile.runtime \
  --build-arg PHP_VERSION=8.3 \
  -t oxidephp:php8.3 .
```

### 2. Run an Existing Laravel App Locally (Docker Compose)

```bash
# Verify extensions and Laravel CLI
docker run --rm -v /path/to/your-laravel-app:/var/www/app -w /var/www/app \
  --entrypoint /usr/local/bin/php oxidephp:php8.3 artisan about

# Start OxidePHP on :8080 (admin stats on 127.0.0.1:9090/_oxide/stats)
APP_DIR=/path/to/your-laravel-app \
  docker compose -f docker/docker-compose.laravel.example.yml up
```

For standalone container builds, see [`docker/Dockerfile.laravel-app.example`](docker/Dockerfile.laravel-app.example).

Custom PHP INI overrides can be mounted or copied into `/usr/local/etc/php/conf.d/99-custom.ini` (for example `memory_limit=512M` or `opcache.validate_timestamps=1` during local development).

---

## Configuration

All flags can be configured via CLI arguments (`oxidephp --help`) or environment variables:

| Environment Variable | Default | Description |
|---|---|---|
| `OXIDE_LISTEN` | `0.0.0.0:8080` | Public HTTP/1.1 bind address |
| `OXIDE_ADMIN_LISTEN` | `127.0.0.1:9090` | Internal admin listener (`/_oxide/stats`, `/metrics`, `/healthz`; set `off` to disable) |
| `OXIDE_EXPOSE_STATS` | `false` | Also expose `/_oxide/stats` on the main listener |
| `OXIDE_UNIX_SOCKET` | *(unset)* | Optional Unix domain socket path for serving HTTP/1.1 alongside TCP |
| `OXIDE_GATEWAY_MODE` | `false` | Emit `X-Oxide-Load`/`X-Oxide-Draining`, preserve `X-Oxide-Cache-Tags`/`X-Oxide-Purge-Tags`, honor `X-Oxide-Deadline-Ms` |
| `OXIDE_SCRIPT` | `/app/worker.php` | Persistent PHP worker script (use `/app/laravel-worker.php` for Laravel) |
| `LARAVEL_APP_DIR` | current dir | Path to Laravel application root |
| `OXIDE_PUBLIC_DIR` | *(unset)* | Serve static files directly from the Blood edge layer (e.g. `/var/www/app/public`) |
| `OXIDE_WORKERS` | cgroup vCPUs | Dedicated ZTS PHP worker OS threads |
| `OXIDE_HTTP_THREADS` | `min(vCPUs, 2)` | Dedicated epoll HTTP shard threads |
| `OXIDE_MAX_CONNECTIONS` | `4096` | Max concurrent TCP connections |
| `OXIDE_MAX_BODY_BYTES` | `10485760` (10 MiB) | Max HTTP request body size (`413` if exceeded) |
| `OXIDE_HEADER_READ_TIMEOUT` | `10` | HTTP/1.1 header read timeout (seconds) |
| `OXIDE_BODY_READ_TIMEOUT` | `15` | Request body read timeout in seconds (`408`) |
| `OXIDE_REQUEST_TIMEOUT` | `30` | Per-request PHP execution timeout in seconds (`504`; `0` = disabled) |
| `OXIDE_MAX_MEMORY_MB` | `128` | Recycle worker when Zend memory exceeds threshold (`0` = unlimited) |
| `OXIDE_MAX_REQUESTS` | `0` | Recycle worker after N requests (`0` = unlimited) |
| `OXIDE_GC_INTERVAL` | `250` | Out-of-band cycle GC + Zend heap trim cadence per worker |
| `OXIDE_CACHE_PREFIXES` | `/api/cached` | Comma-separated GET path prefixes eligible for edge caching (set `""` to disable) |
| `OXIDE_CACHE_TTL` | `10` | Default edge cache TTL (seconds) |
| `OXIDE_DRAIN_TIMEOUT` | `25` | Graceful `SIGTERM` connection drain timeout (seconds) |
| `OXIDE_EXPOSE_ERRORS` | `false` | Return raw PHP exception message in 500 body (`false` recommended in production) |
| `OXIDE_LOG_FORMAT` | `pretty` | `pretty` or `json` structured logging |
| `OXIDE_ACCESS_LOG` | `errors` | Structured HTTP access logs (`off`, `errors` for 5xx only, or `all`) |
| `OXIDE_TRUSTED_PROXIES` | *(unset)* | Comma-separated proxy IPs/CIDRs for `X-Forwarded-For` client IP resolution (supports `private` and `*`) |
| `OXIDE_FLUSH_HOOK` | *(unset)* | Optional PHP file returning `callable(Application): void` run after each Laravel request to reset custom singletons |
| `OXIDE_SYNC_SUPERGLOBALS` | `false` | Opt-in per-request `$_SERVER`/`$_GET`/`$_POST`/`$_COOKIE`/`$_FILES` sync in `laravel-worker.php` for legacy SDKs |
| `OXIDE_REDIS_URL` | *(unset)* | Default Redis URI (`redis://[user:pass@]host:port/db`) for `oxide_submit_redis()` / `oxide_async_redis()` |
| `OXIDE_ASYNC_REDIS` | `false` | Automatically route Laravel's `Redis` / `Cache` facade through the Fiber-suspending async Redis driver (`laravel-async-worker.php`) |
| `OXIDE_MODE` | `auto` | Runtime mode: `auto` (`amqp` if `OXIDE_AMQP_QUEUE` is set, else `http`), `http`, or `amqp` |
| `OXIDE_AMQP_URL` | *(unset)* | RabbitMQ/AMQP URI (`amqp://` or `amqps://`); enables `oxide_amqp_publish()` in HTTP mode and consuming in AMQP mode |
| `OXIDE_AMQP_QUEUE` | *(unset)* | Comma-separated queue name(s) to consume in AMQP mode |
| `OXIDE_AMQP_PREFETCH` | `workers * 2` | AMQP `basic.qos` prefetch count |
| `OXIDE_AMQP_HEARTBEAT` | `30` | AMQP heartbeat interval in seconds (managed asynchronously on the consumer thread) |
| `OXIDE_AMQP_DECLARE_QUEUE` | `false` | Declare durable queue(s) (and optional exchange/bindings/DLX) on connect |
| `OXIDE_AMQP_QUEUE_TYPE` | `classic` | Queue type when declaring (`classic` or `quorum`) |
| `OXIDE_AMQP_EXCHANGE` | *(unset)* | Optional exchange to declare and bind when `OXIDE_AMQP_DECLARE_QUEUE=true` |
| `OXIDE_AMQP_EXCHANGE_TYPE` | `topic` | Exchange type when declaring (`topic`, `direct`, `fanout`, `headers`) |
| `OXIDE_AMQP_ROUTING_KEYS` | *(unset)* | Comma-separated routing keys to bind when declaring |
| `OXIDE_AMQP_DLX` | *(unset)* | Optional `x-dead-letter-exchange` argument when declaring |
| `OXIDE_AMQP_ON_ERROR` | `nack` | Disposition on uncaught PHP exception/fatal (`nack`, `requeue`, `reject`) |
| `OXIDE_AMQP_ON_TIMEOUT` | `nack` | Disposition on PHP watchdog timeout (`nack`, `requeue`, `reject`) |
| `OXIDE_AMQP_MAX_REDELIVERIES` | `0` | Poison-pill cap: force `requeue=false` once `x-delivery-count`/`x-death` >= N (`0` = disabled) |
| `OXIDE_AMQP_PUBLISH_TIMEOUT` | `10` | Publisher confirm timeout in seconds for `oxide_amqp_publish()` |

### RabbitMQ / AMQP Mode & Publishing

Run the same OxidePHP container as a dedicated RabbitMQ consumer (separate deployment from HTTP pods for clean autoscaling):

```bash
docker run --rm \
  -v /path/to/your-laravel-app:/var/www/app \
  -e OXIDE_MODE=amqp \
  -e OXIDE_SCRIPT=/app/laravel-amqp-worker.php \
  -e LARAVEL_APP_DIR=/var/www/app \
  -e OXIDE_AMQP_URL="amqp://user:pass@rabbitmq:5672/%2f" \
  -e OXIDE_AMQP_QUEUE="orders.events" \
  -e OXIDE_AMQP_HANDLER="App\Amqp\OrderEventHandler" \
  -e OXIDE_ADMIN_LISTEN="0.0.0.0:9090" \
  oxidephp:php8.3
```

Publish confirmed events from any HTTP or AMQP PHP worker when `OXIDE_AMQP_URL` is configured:

```php
$ok = oxide_amqp_publish('domain.events', 'order.created', json_encode($event), [
    'content_type'   => 'application/json',
    'correlation_id' => $requestId,
    'type'           => 'OrderCreated',
    'headers'        => ['x-service' => 'checkout'],
    'delivery_mode'  => 2,    // persistent (default)
    'confirm'        => true, // wait for broker publisher confirm (default)
]);
if (!$ok) {
    throw new \RuntimeException(oxide_amqp_last_error());
}
```

---

## Project Layout

```text
package.blood            # Blood package manifest (deps, capabilities, C/libphp FFI links)
package.lock             # Locked Blood dependency graph
src/
  main.blood             # Entrypoint, HTTP/AMQP runtime orchestration, admin /_oxide/stats & /metrics
  fast_http.blood        # Direct zero-copy RFC-9112 HTTP/1.1 epoll shard engine & L1 wire cache
  edge_cache.blood       # RFC-safe sharded edge cache, pre-serialized wire buffers, compression helpers
  static_files.blood     # Hardened static file server (ETag 304, Range 206/416, gzip/zstd)
  cli.blood              # Full CLI flags & OXIDE_* env parser, built-in --mock-upstream-delay-ms server
  proxy_log.blood        # TrustedProxies CIDR resolver, X-Request-Id, structured access log, latency histogram
  php_ffi.blood          # Blood extern service FFI bindings to the embedded ZTS libphp host
  runtime_tests.blood    # Blood unit tests
csrc/
  sapi_bridge.{h,c}      # Embedded libphp C SAPI bridge, interned strings, atomic timeout watchdog
  blood_php_host.{h,c}   # Lock-free Vyukov ring worker pool, wire formatter, compression, static resolver
  php_hydration.{h,c}    # Zero-copy arena Laravel CGI, query, cookie, urlencoded & multipart/form-data parser
  async_io.{h,c}         # Epoll Fiber event loop: min-heap sleep, libcurl curl_multi HTTP/2, pooled RESP2 Redis
  amqp_host.{h,c}        # librabbitmq dedicated confirmed publisher pool & AMQP 0-9-1 consumer supervisor
tools/
  pgo_train.c            # Multi-threaded PGO training workload for 2-pass Blood LLVM PGO builds
php/
  laravel-worker.php       # Zero-Octane persistent Laravel HTTP worker (streaming + state resets)
  laravel-async-worker.php # Concurrent PHP Fiber + async I/O Laravel worker
  laravel-amqp-worker.php  # Zero-Octane persistent Laravel RabbitMQ/AMQP consumer worker
  amqp-worker.php          # Pure PHP persistent RabbitMQ/AMQP consumer worker
  bench-worker.php         # Pure PHP persistent HTTP worker
  async-bench-worker.php   # Pure PHP Fiber + async I/O worker
docker/
  Dockerfile.runtime                  # Multi-stage PGO ZTS libphp + Blood (LTO + 2-pass PGO) runtime image
  Dockerfile.laravel                  # Laravel integration test image builder
  Dockerfile.laravel-app.example      # Drop-in Dockerfile for existing Laravel apps
  docker-compose.laravel.example.yml  # Local Docker Compose test harness
scripts/
  install-oxide-extensions  # Single-layer core & PECL PHP extension installer for app Dockerfiles
  soak-test.sh              # Mixed-workload stability, RSS memory-bound & temp-file leak soak test
  verify-matrix.sh          # End-to-end PHP (8.2–8.6), hardening & Laravel (12–13) verification
  verify-amqp.sh            # Live RabbitMQ publisher confirms, heartbeats, timeouts, DLX & drain verification
  bench-compare.sh          # Head-to-head benchmark harness (Blood main vs legacy/rust-runtime)
```

---

## Verification & Testing

All builds and tests run inside Docker (no local Blood or PHP toolchain required):

```bash
# Run Blood type/effect check & unit tests against PHP 8.3
docker build -f docker/Dockerfile.runtime --build-arg PHP_VERSION=8.3 --build-arg ENABLE_PGO=0 --target test .

# Verify PHP 8.3 (sync, SSE, Fiber, hardening) + Laravel 13
PHP_VERSIONS="8.3" LARAVEL_MATRIX="13:8.3" ./scripts/verify-matrix.sh

# Verify full PHP 8.2–8.6 and Laravel 12–13 compatibility matrix
./scripts/verify-matrix.sh

# Verify RabbitMQ/AMQP consumer, publisher confirms, heartbeats, timeouts, DLX & graceful drain
./scripts/verify-amqp.sh
```

---

## Contributing & Community

Contributions are welcome! Please read [CONTRIBUTING.md](CONTRIBUTING.md) and our [Code of Conduct](CODE_OF_CONDUCT.md) before opening a pull request.

- **Security issues**: Please report vulnerabilities privately per [SECURITY.md](SECURITY.md).
- **Changelog**: See [CHANGELOG.md](CHANGELOG.md).

## License

Licensed under the [MIT License](LICENSE).
