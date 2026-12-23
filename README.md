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
