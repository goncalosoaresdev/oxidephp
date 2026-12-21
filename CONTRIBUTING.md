# Contributing to OxidePHP

Thank you for your interest in contributing to **OxidePHP**! Every contribution — bug reports, documentation improvements, tests, and code changes — is welcome.

## Code of Conduct

By participating in this project, you agree to abide by our [Code of Conduct](CODE_OF_CONDUCT.md).

## Development Setup

All builds, Rust unit tests, and PHP/Laravel integration checks run inside Docker so contributors do not need to compile ZTS `libphp` locally.

### Prerequisites

- Docker with BuildKit enabled
- Git

### Running Tests Locally

```bash
# 1. Run Rust workspace unit tests + 11 security/stability/drain integration checks
PHP_VERSION=8.3 ./scripts/verify-milestone1.sh

# 2. Fast iteration without PGO (skips PHP profile-guided rebuilds)
PHP_VERSION=8.3 ENABLE_PGO=0 ./scripts/verify-milestone1.sh

# 3. Verify PHP sync, SSE, Fiber async I/O & Laravel integration
PHP_VERSIONS="8.3" LARAVEL_MATRIX="13:8.3" ENABLE_PGO=0 ./scripts/verify-matrix.sh
```

### Checking Syntax Before Opening a PR

```bash
# Shell scripts
bash -n scripts/*.sh benchmarks/*.sh

# PHP worker scripts
docker run --rm -v "$(pwd):/src:ro" php:8.3-cli-alpine sh -c \
  'set -e; for f in /src/php/*.php /src/docker/pgo-train.php; do php -l "$f"; done'
```

## Making Changes

1. Fork the repository and create a feature branch from `main` (e.g. `feat/my-feature` or `fix/my-bug`).
2. Keep pull requests focused and small when possible.
3. Add unit or integration tests covering your change:
   - Rust tests belong in the relevant crate under `crates/*/src/`.
   - End-to-end runtime security/stability checks belong in `scripts/verify-milestone1.sh`.
4. Avoid committing generated benchmark outputs (`benchmarks/results/` is gitignored).
5. Ensure CI passes on your PR (`Lint` + `Build, Unit Tests & Integration` across PHP 8.2, 8.3, and 8.4).

## Architecture Overview

- `crates/oxide-php-sys`: C SAPI bridge (`csrc/sapi_bridge.c`) embedding ZTS `libphp`, pre-interned Zend strings, atomic per-request timeout watchdog, and `oxide_*` PHP extension functions.
- `crates/oxide-php`: Lock-free ZTS worker pool, `multipart/form-data` upload parser, lazy Laravel hydration, and shared Tokio async I/O bridge.
- `crates/oxide-http`: Hyper HTTP/1.1 & HTTP/2 server, edge cache with singleflight coalescing, compression (`zstd`/`gzip`), hardened static file server, admin stats server, and graceful `SIGTERM` drain.
- `crates/oxide-cli`: CLI binary (`oxidephp`), argument/env parsing, cgroup CPU detection, structured tracing, and `mimalloc` allocator setup.
- `php/`: Persistent PHP and zero-Octane Laravel workers (sync and Fiber async modes).

## Reporting Security Issues

Please **do not** report security vulnerabilities in public GitHub issues. See [SECURITY.md](SECURITY.md) for responsible disclosure instructions.
