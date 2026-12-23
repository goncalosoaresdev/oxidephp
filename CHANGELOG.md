# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed
- **Primary runtime migrated from Rust to Blood (`v0.0.19`)**:
  - Replaced Tokio/Hyper runtime with a direct zero-copy RFC-9112 HTTP/1.1 epoll shard engine (`src/fast_http.blood`), lock-free Vyukov ring buffers, sleep-boundary Dekker wakeups, shard-local pre-serialized L1 wire cache, full LTO, and 2-pass LLVM PGO (`tools/pgo_train.c`).
  - Ported full OxidePHP feature parity to Blood + C: lazy zero-copy Laravel & `multipart/form-data` hydration (`csrc/php_hydration.c`), epoll Fiber async I/O with `libcurl` HTTP/2 & pooled RESP2 Redis (`csrc/async_io.c`), hardened static files (`src/static_files.blood`), `TrustedProxies` / `X-Request-Id` / `--gateway-mode` / `--unix-socket` / structured access logs / 12-bucket Prometheus latency histograms, and full `librabbitmq` AMQP 0-9-1 consumer & confirmed publisher (`csrc/amqp_host.c`).
  - Reduced stripped binary size by ~7.5x (~1.3 MB vs ~9.7 MB) and container RSS by ~33%, with 60–292% throughput gains across HTTP, PHP, edge cache, compression, and SSE benchmarks.
  - Archived the previous Rust workspace on the `legacy/rust-runtime` branch.

### Added
- Embedded PGO-optimized ZTS `libphp` HTTP & RabbitMQ/AMQP runtime.
- Multi-version support for PHP `8.2`, `8.3`, `8.4`, `8.5`, and `8.6`, and Laravel `12.x` / `13.x`.
- Bundled production PHP extensions: `pdo_mysql`, `mysqli`, `pdo_sqlite`, `redis` (`phpredis`), `sodium` (+ Argon2id), `zip`, `soap`, `intl`, `exif`, `sockets`, and `Zend OPcache`.
- Zero-Octane persistent Laravel workers (`php/laravel-worker.php`, `php/laravel-async-worker.php`, `php/laravel-amqp-worker.php`).
- Native `multipart/form-data` upload parsing (with `SG(rfc1867_uploaded_files)` registration and automatic temp-file cleanup), nested query/POST array hydration, and streaming `BinaryFileResponse` / `StreamedResponse` downloads.
- Production hardening: non-root `oxide` user, RFC-9112 smuggling rejection, CRLF response header sanitization, connection/body/header limits (`413`, `408`, `504`), zero-syscall atomic per-request timeout watchdog, RFC-safe Host-partitioned edge cache with `zstd`/`gzip` compression, hardened static file server, isolated admin stats & Prometheus listener, fail-fast startup barrier, and graceful `SIGTERM` connection draining.
- Drop-in Docker & Docker Compose templates for Laravel applications (`docker/Dockerfile.laravel-app.example`, `docker/docker-compose.laravel.example.yml`).
- GitHub Actions CI/CD pipelines for lint, Blood check/unit tests, integration verification, weekly full PGO matrix, and multi-arch (`linux/amd64`, `linux/arm64`) GHCR releases.
