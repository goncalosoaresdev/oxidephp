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
  <a href="docs/getting-started.md#supported-versions"><img src="https://img.shields.io/badge/PHP-8.2%20to%208.6-777BB4.svg" alt="PHP Versions" /></a>
</p>

High-performance HTTP and RabbitMQ/AMQP application server for **PHP** and **Laravel**, built in **[Blood](https://github.com/anomalyco/blood)** (`v0.0.20`) with an embedded, PGO-optimized **ZTS `libphp`** engine.

A single ~1.3 MB container binary replaces PHP-FPM, Nginx/Caddy, and Laravel Octane. It handles HTTP/1.1, static files, edge caching, compression, streaming, non-blocking PHP Fibers, and RabbitMQ consumers/publishers in-process.

> [!WARNING]
> **Alpha Software:** OxidePHP is currently in an alpha release stage. APIs, configuration options, and runtime behavior may change, and it is **not advised for use in production systems**.

> **Note:** The previous Rust implementation (`Tokio` + `Hyper`) is archived on the [`legacy/rust-runtime`](../../tree/legacy/rust-runtime) branch.

## Highlights

- **Embedded ZTS `libphp` + Lock-Free Worker Pool**: Persistent PHP worker threads with OPcache and tracing JIT, connected to epoll HTTP shards via lock-free Vyukov ring buffers.
- **Zero-Octane Laravel**: Hydrates `Illuminate\Http\Request` directly in C (including multipart uploads), streams downloads and SSE natively, and resets per-request state automatically.
- **Non-Blocking PHP Fibers**: Optional async mode multiplexing concurrent Fibers over epoll for outbound HTTP/2 (`libcurl`) and pooled Redis calls.
- **Native RabbitMQ / AMQP 0-9-1**: Run the same binary as a dedicated queue consumer with heartbeats, reconnects, DLX/poison-pill handling, and broker-confirmed publishing (`oxide_amqp_publish()`).
- **Built-In Edge Layer**: Hardened static file serving (`ETag`, `Range`, `zstd`/`gzip`), RFC-safe L1 response cache, health probes (`/healthz`, `/up`), and Prometheus `/metrics`.

## Benchmarks

Raw PHP 8.4 throughput and p99 latency comparing **OxidePHP** against modern PHP runtimes and classic **Nginx + PHP-FPM** (all running identical PHP handler logic, OPcache + tracing JIT, 4 PHP workers, `--cpus=4`, access logs disabled, 64 concurrent connections via `oha` for 10s after 3s warmup, 0 errors):

| Runtime | `GET /api/json` (Dynamic JSON) | `GET /api/compute` (5k Loop) | `GET /api/large` (~8 KB JSON) | `GET /api/large` (`gzip`) | Post-Bench RSS | Image Size |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **OxidePHP** (`PHP 8.4.29 ZTS + PGO`) | **353,566 req/s** (`0.47 ms`) | **314,180 req/s** (`0.50 ms`) | **244,254 req/s** (`0.63 ms`) | **182,944 req/s** (`0.84 ms`) | 42.5 MiB | **284 MB** |
| **Swoole 6.3.2** (`PHP 8.4.29`) | 444,224 req/s (`0.68 ms`) | 359,821 req/s (`0.56 ms`) | 343,494 req/s (`0.74 ms`) | 80,015 req/s (`2.62 ms`) | 35.4 MiB | 841 MB |
| **RoadRunner 3.5.1** (`PHP 8.4`) | 26,484 req/s (`4.30 ms`) | 25,815 req/s (`4.34 ms`) | 20,298 req/s (`7.98 ms`) | 21,778 req/s (`5.75 ms`) | 137.2 MiB | 883 MB |
| **FrankenPHP 1.14.2** (`Worker, PHP 8.4.29`) | 16,568 req/s (`11.68 ms`) | 16,583 req/s (`11.30 ms`) | 13,002 req/s (`15.61 ms`) | 16,437 req/s (`11.49 ms`) | 103.3 MiB | 834 MB |
| **Nginx 1.30 + PHP-FPM** (`PHP 8.4.25`) | 6,721 req/s (`1.01 ms`) | 5,226 req/s (`1.21 ms`) | 6,676 req/s (`1.00 ms`) | 6,637 req/s (`0.90 ms`) | 18.6 MiB | 794 MB |

*Values show throughput (`req/s`) and `p99` latency in parentheses. Measured on Apple M4 (Docker Desktop Linux `arm64`, server pinned to 4 CPUs). OxidePHP delivers **52–60x** PHP-FPM, **18–21x** FrankenPHP, **12–13x** RoadRunner, and the lowest `p99` tail latency of the persistent-worker runtimes in a **284 MB** container image. Swoole is faster on uncompressed responses.*

How to read these numbers:

- They measure runtime overhead with trivial handlers. In a real application most of the time goes to your code and database, and the differences shrink accordingly.
- The gzip column compared different compression levels (OxidePHP level 1, Swoole level 6). At the same level the two are close. The script now uses level 1 for both.
- The PHP-FPM `p99` is not comparable: with keep-alive, the few connections that hold a worker are fast while the others wait. Its throughput is the meaningful figure.
- The OxidePHP binary is profile-optimized on a workload that resembles this benchmark.

Reproduce locally with:

```bash
./scripts/bench-runtimes.sh
```

## Quick Start

Build the image for any supported PHP version (`8.2`, `8.3`, `8.4`, `8.5`, or `8.6`):

```bash
docker build \
  -f docker/Dockerfile.runtime \
  --build-arg PHP_VERSION=<version> \
  -t oxidephp:php<version> .
```

Run an existing Laravel app locally on `:8080` (with admin stats on `127.0.0.1:9090/_oxide/stats`):

```bash
PHP_VERSION=<version> APP_DIR=/path/to/your-laravel-app \
  docker compose -f docker/docker-compose.laravel.example.yml up
```

For production Dockerfiles, custom `php.ini` overrides, and installing extra PHP extensions (`install-oxide-extensions`), see [Getting Started](docs/getting-started.md).

## Documentation

| Guide | What It Covers |
| --- | --- |
| [Getting Started](docs/getting-started.md) | Building images, Docker Compose, production Dockerfiles, and extra PHP extensions |
| [Laravel Guide](docs/laravel.md) | Zero-Octane workers, state resets, streaming downloads/SSE, and Fiber async mode |
| [PHP Workers & Async I/O](docs/php-workers.md) | Custom persistent PHP workers, streaming/SSE, and non-blocking Fiber primitives |
| [RabbitMQ & AMQP](docs/rabbitmq.md) | Dedicated AMQP consumer mode, Laravel handlers, DLX/retries, and confirmed publishing |
| [Static Files, Caching & Proxies](docs/edge.md) | Static assets, L1 edge response cache, `zstd`/`gzip`, trusted proxies, and gateway mode |
| [Configuration](docs/configuration.md) | Complete CLI flags and `OXIDE_*` environment variable reference |
| [Operations & Testing](docs/operations.md) | Health probes, Prometheus metrics, graceful drain, repo layout, and Docker test suite |

## Supported Versions

| Stack | Supported Versions |
| --- | --- |
| **PHP (ZTS)** | `8.2`, `8.3`, `8.4`, `8.5`, `8.6` |
| **Laravel** | `12.x` (PHP `8.2` to `8.5`), `13.x` (PHP `8.3` to `8.6`) |

## Contributing & Security

- Read [CONTRIBUTING.md](CONTRIBUTING.md) and our [Code of Conduct](CODE_OF_CONDUCT.md) to get involved.
- Report security issues privately via [SECURITY.md](SECURITY.md).
- See release history in [CHANGELOG.md](CHANGELOG.md).

## License

Licensed under the [MIT License](LICENSE).
