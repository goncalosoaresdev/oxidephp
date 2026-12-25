# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.0.11] - 2026-12-25

### Security
- **Laravel async worker: concurrent requests no longer share login, session, database connection or singletons.** While one request waited for I/O, another could run as its user. Every concurrent request now has an application of its own. Only `laravel-async-worker.php` was affected.
- **Laravel: the default guard no longer carries over to the next request.** After a request passed `auth:admin`, for example, the plain `auth` middleware also checked the `admin` guard for later requests of the same worker. Customers appeared logged out, and an admin could open customer pages under the admin's own ID. This affects apps with more than one guard, on both Laravel HTTP workers.
- **Laravel: a guard injected as `Illuminate\Contracts\Auth\Guard` no longer keeps the user of an earlier request.** Once a user had logged in, code that gets the guard this way saw that user for all later requests of the worker, also for guests. `Auth::`, `auth()` and the `auth` middleware were not affected. This was in all three Laravel workers, for AMQP messages too.
- **Laravel with Inertia: data from `Inertia::share()` no longer reaches other visitors.** What a request shared stayed for later requests of the worker, unless they shared the same key again. Data shared in a service provider stays, as before.
- **Laravel with `spatie/laravel-permission`: the team of a request no longer applies to later ones**, and a permission that is taken away from a role is gone at the next request. Before, HTTP workers that had loaded the roles kept them until they restarted.
- **A `Range` header with a very large number no longer stops the server.** Any client could send one for a static file. The same applied to a very large `max-age` from the application, and to `X-Forwarded-For` from a trusted proxy.
- **Edge cache: a response for a logged-in user is no longer stored when `Authorization` or `Cookie` is the only header of the request.** The next visitor could get that response. This needs a path in `OXIDE_CACHE_PREFIXES` and an HTTP/1.0 request without `Host`.
- **Clients can no longer choose their IP by sending their own `X-Forwarded-For` header** when the trusted proxy adds a second header line instead of extending the first. Only the first line was read.
- **Uploads can no longer fill the disk.** With more than 64 files in one request, the rest stayed in `/tmp` forever.
- **Async HTTP client: only `http` and `https` addresses work, also after a redirect.** Before, an address chosen by a user could read local files with `file://`. Request headers with a line break are left out, and the size of response headers is limited.
- The binaries are built with stack protection and other hardening flags, and the Docker build checks the compiler that it downloads.
- Laravel: a header such as `X_Real_IP` or `X_Forwarded_For` can no longer replace the one that a proxy sets with dashes.

### Added
- A Laravel compiler (experimental). `php /app/compiler/compile.php`, run when you build your image, writes copies of some Laravel classes that need less CPU for each request. See [the guide](docs/laravel.md#compile-laravel-for-less-cpu-per-request).
- `oxide build` (experimental) packs your app, PHP and OxidePHP into one file that runs on Linux without Docker or an installed PHP. See [Your App as One File](docs/one-file.md).
- Async HTTP client: `SSL_CERT_FILE` sets the file with trusted certificates.
- Static files: content types for `gif`, `avif`, `pdf`, `mp4`, `webm`, `mp3`, `ogg`, `wav`, `woff`, `ttf`, `otf`, `wasm`, `webmanifest`, `csv` and `zip`.

### Changed
- `laravel-async-worker.php` boots the application more than once per worker, and limits concurrent requests when memory is short. See [Isolation Between Concurrent Requests](docs/laravel.md#isolation-between-concurrent-requests), also for the number of database connections.
- Laravel: settings that a request changes return to their startup values when it ends. Before, they stayed until the worker restarted. The full list is under [Automatic State Cleanup](docs/laravel.md#automatic-state-cleanup). Deferred service providers of packages now load at startup.

### Fixed
- The edge cache stored responses with `max-age=0` or `s-maxage=0` for the default lifetime.
- Laravel uploads: a file name with a `;` was cut off, and a file with a name of 512 or more characters arrived as a form field.
- Laravel: jobs sent with `dispatchAfterResponse()`, and callbacks registered with `app()->terminating()` during a request, ran again after every later request of the worker.
- Laravel: changes to the config, `URL::defaults()`, `View::share()`, `array` cache stores, the timezone and more leaked into later requests.
- Laravel: `DB::whenQueryingForLongerThan()` added up the queries of all requests, or AMQP messages, and called its handler only once per worker.
- Laravel: after the first write on a connection with `sticky`, all later requests of the worker read from the primary database.
- Laravel: without `php artisan view:cache`, PHP compiled every Blade view again for each page, until the next restart. OPcache now keeps them.
- Laravel: files behind `php artisan storage:link` were answered with `404`.
- Laravel: every request with a login left its guard and user in memory, and Laravel went through all of them again for each new request.
- Laravel with Socialite: social logins used the request of the first visitor of each worker, so they failed for others.
- Laravel with Pennant: workers kept the value of a feature until they restarted, also after it changed.
- Laravel with Filament: render hooks, colors, icons and assets of one page also applied to later pages of the worker, also in other panels. Pages became slower and used more memory with every request.
- Laravel with Livewire or Filament: after a page with a table, `paginate()` elsewhere could use the page number of that table, and made links without the domain.
- Laravel with Livewire or Filament: only the first page of each worker had Livewire's script, so components on later pages did not react.
- Laravel async worker: components of Livewire pages that were made at the same time could be mixed up.
- Laravel: values remembered with `once()` and shared log context leaked into later requests, or AMQP messages.
- Laravel async worker: `Http::` middleware, `beforeSending()` callbacks and events were ignored.
- Laravel async worker: with `OXIDE_ASYNC_REDIS=true`, Redis sessions and caches that were created while the application booted still used the blocking client.

## [0.0.10] - 2026-12-24

### Added
- Latency of edge cache hits and static files, RabbitMQ processing time (`oxide_amqp_processing_seconds`), and a `HELP` text for every metric.
- A Grafana dashboard and example Prometheus alerts in `docs/monitoring`.
- Metrics that tell a slow application from a lack of workers: `oxide_php_queue_wait_seconds`, `oxide_php_execution_seconds`, `oxide_php_queue_depth` and `oxide_php_workers_busy`.
- Metrics `oxide_rejected_requests_total{reason}`, `oxide_rejected_connections_total`, `oxide_client_aborts_total{phase}` and `oxide_php_errors_total`, also in `/_oxide/stats`.
- PHP sees the request ID in the `X-Request-Id` header, also when OxidePHP generated it. PHP log lines have the request ID and the worker, and all lines have the trace ID of a W3C `traceparent` header.
- Metric `oxide_log_lines_dropped_total`, also in `/_oxide/stats`.
- Overload is logged: one summary line per second at the default `OXIDE_ACCESS_LOG=errors`, one line per request with `all`.
- `oxide_metric_inc()` and `oxide_metric_set()` let PHP code add its own counters and gauges to `/metrics`.
- `oxide_amqp_publish()`, `oxide_amqp_publish_delayed()` and `oxide_amqp_last_error()` work in the plain `php` CLI, so `artisan` commands and the scheduler can publish.

### Fixed
- **Laravel: `Context` data no longer leaks into later requests.** The `Context` facade, and facades of an application's own scoped bindings, kept the object of an earlier request or message in all three Laravel workers. With `laravel-async-worker.php`, a request that waited for I/O could also continue with the object of another request.
- **Metrics add up.** Every request is now counted under exactly one response status or as a client abort. Existing dashboards can shift: health checks now count as responses, and requests rejected with `400`, `408`, `413` or `431` now count as requests.
- `oxide_timed_out_requests_total` no longer counts a `504` that the application returned itself.
- `php_errors` in `/_oxide/stats` was always `0`.
- Requests that PHP could not abort in time were missing from the latency histogram and the access log. Very fast requests could be measured as 0 ms.
- Edge cache hits, client disconnects and rejected requests are in the access log. Static files are logged with their real method, client IP, latency and request ID.
- `oxide_amqp_messages_handled_total` counts a message once: a poison message that failed was counted as `error` and as `poison_pill`. Messages whose ack failed only count in `oxide_amqp_ack_errors_total`. `oxide_amqp_reconnects_total` no longer counts the first connection.
- With `OXIDE_LOG_FORMAT=json` every line is JSON with a timestamp and a level. Before, PHP errors, AMQP messages and startup lines were plain text, and multi-line PHP errors were split into several log entries.
- A failure to bind the admin listener is reported on stderr instead of being ignored.
- The first delayed message to a new quorum delay queue could be refused by RabbitMQ. It is now sent again for up to 1.5 seconds.
- Edge cache hits served with gzip or zstd now have a current `Date` header. Before, they repeated the date from when the response was cached.

### Changed
- `oxide_request_duration_seconds` has a `source` label (`php`, `cache`, `static`) and four more buckets, three of them below 1 ms. Before, it only covered PHP responses: add `source="php"` to existing queries to keep their meaning.
- An idle PHP worker gives the HTTP threads one chance to queue the next request before it goes to sleep. This saves most of the thread wake-ups under load. Fiber workers are not affected.
- Log lines are written by a background thread, so a slow log collector no longer blocks requests. Lines that do not fit into its buffer are dropped and counted.
- JSON logs: `5xx` access log lines have the level `ERROR` instead of `INFO`, and the startup line goes to stderr like the rest of the log.
- An invalid `X-Request-Id` from a client is replaced before PHP sees it.
- `laravel-amqp-worker.php` hands over to the `oxidephp/laravel` package when the app has a version with event retries, which adds queued jobs, `#[Consume]` handlers and retries. `OXIDE_AMQP_HANDLER` and event listeners still receive the delivery as an array.
- Blood toolchain and packages updated from 0.0.20 to 0.0.22.
- The Unix socket, connection accept, `sendfile()`, static file lookup and process memory helpers are now written in Blood instead of C. Behavior is unchanged.
- Gzip compression of static files and edge cache entries uses Blood's own encoder, which is faster and usually produces smaller output. PHP responses are still compressed with zlib.

## [0.0.9] - 2026-12-24

### Added
- `oxide_amqp_publish_delayed()` publishes AMQP messages with a delay on stock RabbitMQ. The runtime declares the delay queues itself.
- `scripts/verify-regressions.py`, an end-to-end regression suite run in CI, and `tools/fuzz_hydration.c`, a libFuzzer target for the request parser.

### Fixed
- **Streaming is now real streaming.** Chunks reach the client as PHP produces them, with backpressure at 256 KB. Before, the whole response was buffered in memory and sent when the handler returned.
- Client disconnects are visible to PHP (`oxide_stream_chunk()` returns `false`, `connection_aborted()` works), and failed streams no longer look complete. HTTP/1.0 clients no longer receive chunked encoding.
- A fatal error (for example out of memory) no longer leaves a synchronous worker answering `500` to every later request.
- Fiber workers that die are always restarted. Before, a few fatal errors could permanently stop all workers while `/healthz` still returned `200`.
- An endless loop in a Fiber now hits `OXIDE_REQUEST_TIMEOUT` instead of blocking its worker forever. A timeout that fires just as a request ends can no longer abort the next one.
- Requests no longer fail at random some seconds after a worker recycle (`OXIDE_MAX_REQUESTS`, `OXIDE_MAX_MEMORY_MB`): PHP's own execution timer stayed armed. It is now reset between requests, also after `set_time_limit()`.
- `exit()`, `die()` and `dd()` end the request with the output so far instead of a `500`.
- `HEAD` requests can no longer store an empty response in the edge cache.
- Uploaded files in Fiber workers are kept until their own request finishes, not until the next request arrives.
- Requests could wait behind a busy worker while others were idle (lost wakeups with several HTTP threads).
- Large static files are sent with `sendfile()` instead of being read into memory on the event loop.
- `TRACE` and unknown methods return `501` instead of reaching PHP as `GET`. Generated request IDs are unique across HTTP threads. A `Date` header set by PHP is no longer duplicated.
- AMQP consumers send acks as soon as a job finishes. Before, a full prefetch window held them back for up to 100 ms, which capped short jobs at about `prefetch * 10` per second.
- AMQP: a broker that stops answering can no longer block a publishing worker forever.
- AMQP: `mandatory` messages that cannot be routed are reported as errors, and publisher connections idle for longer than the heartbeat are reopened before use.

### Security
- **`X-Forwarded-Proto` is ignored unless the peer is in `OXIDE_TRUSTED_PROXIES`.** Deployments that end TLS at a proxy must set it, or Laravel will generate `http://` URLs.
- Laravel hydration enforces `max_input_vars`. Crafted keys could make a small `POST` body use seconds of CPU.

### Changed
- `/healthz` and `/up` return `503` when no PHP worker has been running for 3 seconds.
- Very small streamed responses have a lower peak throughput (about 210k instead of 340k req/s in `/api/stream`), because chunks are really sent one by one. Other responses are unaffected.
- `OXIDE_REQUEST_TIMEOUT` measures the time between chunks for streamed responses.
- Request header limits raised from 8 KB / 64 headers to 32 KB / 100 headers.
- AMQP publishing uses up to 8 connections per container instead of 1.
- On-the-fly compression of static files is limited to 1 MiB (was 4 MiB), because it runs on the event loop.
- The `php` CLI in the image uses the shared `libphp.so` instead of containing a second copy of the engine. This removes about 20 MB from the image.
- `oxidephp --version` and the PHP extension report the release version. Before, they always said `0.1.0`.

### Removed
- The previous Rust implementation: the `legacy/rust-runtime` branch and `scripts/bench-compare.sh`. The source stays available in the git history and in the tags up to `v0.0.7`.

## [0.0.8] - 2026-12-23

### Changed
- **Primary runtime migrated from Rust to Blood (`v0.0.20`)**:
  - Replaced Tokio/Hyper runtime with a direct zero-copy RFC-9112 HTTP/1.1 epoll shard engine (`src/fast_http.blood`), lock-free Vyukov ring buffers, sleep-boundary Dekker wakeups, shard-local pre-serialized L1 wire cache, full LTO, and 2-pass LLVM PGO (`tools/pgo_train.c`).
  - Ported full OxidePHP feature parity to Blood + C: lazy zero-copy Laravel & `multipart/form-data` hydration (`csrc/php_hydration.c`), epoll Fiber async I/O with `libcurl` HTTP/2 & pooled RESP2 Redis (`csrc/async_io.c`), hardened static files (`src/static_files.blood`), `TrustedProxies` / `X-Request-Id` / `--gateway-mode` / `--unix-socket` / structured access logs / 12-bucket Prometheus latency histograms, and full `librabbitmq` AMQP 0-9-1 consumer & confirmed publisher (`csrc/amqp_host.c`).
  - Reduced stripped binary size by ~7.5x (~1.3 MB vs ~9.7 MB) and container RSS by ~33%, with 60–292% throughput gains across HTTP, PHP, edge cache, compression, and SSE benchmarks.

### Added
- Embedded PGO-optimized ZTS `libphp` HTTP & RabbitMQ/AMQP runtime.
- Multi-version support for PHP `8.2`, `8.3`, `8.4`, `8.5`, and `8.6`, and Laravel `12.x` / `13.x`.
- Bundled production PHP extensions: `pdo_mysql`, `mysqli`, `pdo_sqlite`, `redis` (`phpredis`), `sodium` (+ Argon2id), `zip`, `soap`, `intl`, `exif`, `sockets`, and `Zend OPcache`.
- Persistent Laravel workers (`php/laravel-worker.php`, `php/laravel-async-worker.php`, `php/laravel-amqp-worker.php`).
- Native `multipart/form-data` upload parsing (with `SG(rfc1867_uploaded_files)` registration and automatic temp-file cleanup), nested query/POST array hydration, and streaming `BinaryFileResponse` / `StreamedResponse` downloads.
- Production hardening: non-root `oxide` user, RFC-9112 smuggling rejection, CRLF response header sanitization, connection/body/header limits (`413`, `408`, `504`), zero-syscall atomic per-request timeout watchdog, RFC-safe Host-partitioned edge cache with `zstd`/`gzip` compression, hardened static file server, isolated admin stats & Prometheus listener, fail-fast startup barrier, and graceful `SIGTERM` connection draining.
- Drop-in Docker & Docker Compose templates for Laravel applications (`docker/Dockerfile.laravel-app.example`, `docker/docker-compose.laravel.example.yml`).
- GitHub Actions CI/CD pipelines for lint, Blood check/unit tests, integration verification, weekly full PGO matrix, and multi-arch (`linux/amd64`, `linux/arm64`) GHCR releases.
