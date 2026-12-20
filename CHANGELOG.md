# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Embedded PGO-optimized ZTS `libphp` HTTP runtime built on Tokio and Hyper (HTTP/1.1 & HTTP/2).
- Multi-version support for PHP `8.2`, `8.3`, `8.4`, `8.5`, and `8.6`, and Laravel `12.x` / `13.x`.
- Bundled production PHP extensions: `pdo_mysql`, `mysqli`, `pdo_sqlite`, `redis` (`phpredis`), `zip`, `soap`, `intl`, `exif`, `sockets`, and `Zend OPcache`.
- Zero-Octane persistent Laravel worker (`php/laravel-worker.php`) and concurrent PHP Fiber + Tokio async I/O worker (`php/laravel-async-worker.php`).
- Native `multipart/form-data` upload parsing (with `SG(rfc1867_uploaded_files)` registration and automatic temp-file cleanup), nested query/POST array hydration, and streaming `BinaryFileResponse` / `StreamedResponse` downloads.
- Production hardening: connection/body/header/stream limits (`413`, `408`, `504`), zero-syscall atomic per-request timeout watchdog, RFC-safe Host-partitioned edge cache with singleflight coalescing and lazy `zstd`/`gzip` compression, hardened streaming static file server, isolated admin stats listener, fail-fast startup barrier, and graceful `SIGTERM` connection draining.
- Drop-in Docker & Docker Compose templates for Laravel applications (`docker/Dockerfile.laravel-app.example`, `docker/docker-compose.laravel.example.yml`).
- GitHub Actions CI/CD pipelines for lint, unit/integration verification, weekly full PGO matrix, and multi-arch (`linux/amd64`, `linux/arm64`) GHCR releases.
