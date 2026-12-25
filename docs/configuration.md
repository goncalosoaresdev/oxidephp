# Configuration

Every option can be set via an environment variable or a CLI flag (`oxidephp --help`). CLI flags override environment variables.

> **Docker image defaults**: `docker/Dockerfile.runtime` sets `OXIDE_CACHE_PREFIXES=/api/cached` and `OXIDE_CACHE_TTL=30`. The bare `oxidephp` binary defaults to `""` and `10`.

## Server & Network

| Environment Variable | CLI Flag | Default | Description |
| --- | --- | --- | --- |
| `OXIDE_MODE` | `--mode` | `auto` | `auto` (`amqp` if `OXIDE_AMQP_QUEUE` is set, else `http`), `http`, or `amqp` |
| `OXIDE_LISTEN` | `--listen` | `0.0.0.0:8080` | Public HTTP/1.1 bind address |
| `OXIDE_ADMIN_LISTEN` | `--admin-listen` | `127.0.0.1:9090` | Admin listener (`/_oxide/stats`, `/metrics`, `/healthz`; `off` disables) |
| `OXIDE_EXPOSE_STATS` | `--expose-stats` | `false` | Also expose `/_oxide/stats` on the main listener |
| `OXIDE_UNIX_SOCKET` | `--unix-socket` | *(unset)* | Optional Unix domain socket path for HTTP/1.1 |
| `OXIDE_GATEWAY_MODE` | `--gateway-mode` | `false` | Enable gateway load, draining, cache-tag, and deadline headers |
| `OXIDE_MAX_CONNECTIONS` | `--max-connections` | `4096` | Max concurrent TCP connections |
| `OXIDE_MAX_BODY_BYTES` | `--max-body-bytes` | `10485760` (10 MiB) | Max HTTP request body size (`413` if exceeded) |

## Workers, Fibers & Timeouts

| Environment Variable | CLI Flag | Default | Description |
| --- | --- | --- | --- |
| `OXIDE_SCRIPT` | `--script` | `/app/worker.php` | Persistent PHP worker script (use `/app/laravel-worker.php` for Laravel) |
| `OXIDE_WORKERS` | `--workers` | cgroup vCPUs | Dedicated ZTS PHP worker OS threads |
| `OXIDE_HTTP_THREADS` | `--http-threads` | `min(vCPUs, 2)` | Dedicated epoll HTTP shard threads |
| `OXIDE_MAX_FIBERS` | `--max-fibers` | `64` | Max concurrent PHP Fibers per worker in async mode. The async Laravel worker can stop at fewer when memory is short |
| `OXIDE_MAX_QUEUE` | `--max-queue` | `workers * max(max_fibers, 8)` | Max bounded in-flight PHP requests |
| `OXIDE_HEADER_READ_TIMEOUT` | `--header-read-timeout` | `10` | HTTP header read timeout in seconds |
| `OXIDE_BODY_READ_TIMEOUT` | `--body-read-timeout` | `15` | Request body read timeout in seconds (`408`) |
| `OXIDE_REQUEST_TIMEOUT` | `--request-timeout` | `30` | Per-request PHP execution timeout in seconds (`504`; `0` disables). Restarts with every chunk of a streamed response |
| `OXIDE_STARTUP_TIMEOUT` | `--startup-timeout` | `30` | Worker boot barrier timeout in seconds |
| `OXIDE_DRAIN_TIMEOUT` | `--drain-timeout` | `25` | Graceful `SIGTERM`/`SIGINT` drain timeout in seconds |
| `OXIDE_MAX_MEMORY_MB` | `--max-memory-mb` | `128` | Recycle worker when Zend memory exceeds threshold (`0` disables) |
| `OXIDE_MAX_REQUESTS` | `--max-requests` | `0` | Recycle worker after N requests (`0` disables) |
| `OXIDE_GC_INTERVAL` | `--gc-interval` | `250` | Cycle GC and Zend heap trim cadence per worker |

Fixed limits: request line plus headers up to 32 KB and 100 headers (`431` above that). PHP's `max_input_vars` ini setting (default `1000`) limits query, cookie, and body variables in Laravel hydration; extra variables are dropped.

## Static Files & Edge Cache

| Environment Variable | CLI Flag | Default | Description |
| --- | --- | --- | --- |
| `OXIDE_PUBLIC_DIR` | `--public-dir` | *(unset)* | Serve static files from this directory (e.g. `/var/www/app/public`) |
| `OXIDE_CACHE_PREFIXES` | `--cache-prefixes` | `""` (`/api/cached` in Docker) | Comma-separated `GET` path prefixes eligible for edge caching |
| `OXIDE_CACHE_TTL` | `--cache-ttl` | `10` (`30` in Docker) | Edge cache TTL in seconds for responses without `max-age` or `s-maxage`. `0` turns the cache off |

## Logging, Errors & Proxies

| Environment Variable | CLI Flag | Default | Description |
| --- | --- | --- | --- |
| `OXIDE_LOG_FORMAT` | `--log-format` | `pretty` | Log format: `pretty`, or `json` for one JSON object per line. See [Operations](operations.md#logs) |
| `OXIDE_ACCESS_LOG` | `--access-log` | `errors` | HTTP access logging (`off`, `errors` for 5xx only, or `all`). See [Operations](operations.md#access-log) |
| `OXIDE_EXPOSE_ERRORS` | `--expose-errors` | `false` | Include raw PHP exception text in `500` responses (keep `false` in prod) |
| `OXIDE_TRUSTED_PROXIES` | `--trusted-proxies` | *(unset)* | Comma-separated proxy IPs/CIDRs, `private`, or `*`. Required for `X-Forwarded-For` and `X-Forwarded-Proto` to be honored |

## Laravel & Async I/O Workers

These variables are read by the bundled PHP worker scripts:

| Environment Variable | Default | Description |
| --- | --- | --- |
| `LARAVEL_APP_DIR` | current directory | Path to the Laravel application root |
| `OXIDE_LARAVEL_COMPILED` | `1` | `0` ignores the classes that the [Laravel compiler](laravel.md#compile-laravel-for-less-cpu-per-request) wrote |
| `OXIDE_FLUSH_HOOK` | *(unset)* | PHP file returning `callable(Application): void` run after each Laravel request |
| `OXIDE_SYNC_SUPERGLOBALS` | `false` | Sync `$_SERVER`/`$_GET`/`$_POST`/`$_COOKIE`/`$_FILES` per request in `laravel-worker.php` |
| `OXIDE_REDIS_URL` | *(unset)* | Default Redis URI (`redis://[user:pass@]host:port/db`) for async Redis calls |
| `OXIDE_ASYNC_REDIS` | `false` | Route Laravel's `Redis` and `Cache` facades through the async Fiber driver |
| `OXIDE_AMQP_HANDLER` | *(unset)* | Handler class (`Class` or `Class@method`) for Laravel AMQP, or PHP file for pure PHP AMQP |

## One-File Apps

| Environment Variable | Default | Description |
| --- | --- | --- |
| `OXIDE_HOME` | the folder of the file | Folder for `.env`, `storage/` and the unpacked files of an app that [`oxide build`](one-file.md) made |

## RabbitMQ / AMQP

| Environment Variable | CLI Flag | Default | Description |
| --- | --- | --- | --- |
| `OXIDE_AMQP_URL` | `--amqp-url` | *(unset)* | Broker URI (`amqp://` or `amqps://`); enables publishing in HTTP mode and consuming in AMQP mode |
| `OXIDE_AMQP_QUEUE` | `--amqp-queue` | *(unset)* | Comma-separated queue name(s) to consume |
| `OXIDE_AMQP_PREFETCH` | `--amqp-prefetch` | `workers * 2` | AMQP `basic.qos` prefetch count |
| `OXIDE_AMQP_CONSUMER_TAG` | `--amqp-consumer-tag` | `oxidephp-$HOSTNAME` | Consumer tag prefix |
| `OXIDE_AMQP_HEARTBEAT` | `--amqp-heartbeat` | `30` | AMQP heartbeat interval in seconds |
| `OXIDE_AMQP_CONNECTION_TIMEOUT` | `--amqp-connection-timeout` | `10` | Broker connection timeout in seconds |
| `OXIDE_AMQP_PUBLISH_TIMEOUT` | `--amqp-publish-timeout` | `10` | Publisher confirm timeout in seconds |
| `OXIDE_AMQP_DECLARE_QUEUE` | `--amqp-declare-queue` | `false` | Declare durable queue(s), exchange, bindings, and DLX on connect |
| `OXIDE_AMQP_QUEUE_TYPE` | `--amqp-queue-type` | `classic` | Queue type when declaring, also for delay queues (`classic` or `quorum`) |
| `OXIDE_AMQP_EXCHANGE` | `--amqp-exchange` | *(unset)* | Exchange to declare and bind |
| `OXIDE_AMQP_EXCHANGE_TYPE` | `--amqp-exchange-type` | `topic` | Exchange type (`topic`, `direct`, `fanout`, `headers`) |
| `OXIDE_AMQP_ROUTING_KEYS` | `--amqp-routing-keys` | *(unset)* | Comma-separated routing keys to bind |
| `OXIDE_AMQP_DLX` | `--amqp-dlx` | *(unset)* | Optional `x-dead-letter-exchange` argument |
| `OXIDE_AMQP_ON_ERROR` | `--amqp-on-error` | `nack` | Disposition on uncaught PHP error (`nack`, `requeue`, `reject`) |
| `OXIDE_AMQP_ON_TIMEOUT` | `--amqp-on-timeout` | `nack` | Disposition on PHP timeout (`nack`, `requeue`, `reject`) |
| `OXIDE_AMQP_MAX_REDELIVERIES` | `--amqp-max-redeliveries` | `0` | Force `requeue=false` once redeliveries reach N (`0` disables) |
| `OXIDE_AMQP_RECONNECT_MIN_MS` | `--amqp-reconnect-min-ms` | `500` | Minimum reconnect backoff in milliseconds |
| `OXIDE_AMQP_RECONNECT_MAX_MS` | `--amqp-reconnect-max-ms` | `30000` | Maximum reconnect backoff in milliseconds |
