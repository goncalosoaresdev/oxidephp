# Contributing to OxidePHP

Thank you for your interest in contributing to **OxidePHP**! Every contribution — bug reports, documentation improvements, tests, and code changes — is welcome.

## Code of Conduct

By participating in this project, you agree to abide by our [Code of Conduct](CODE_OF_CONDUCT.md).

## Development Setup

All builds, Blood unit tests, and PHP/Laravel integration checks run inside Docker so contributors do not need to compile ZTS `libphp` or install the Blood toolchain locally.

### Prerequisites

- Docker with BuildKit enabled
- Git

### Running Tests Locally

```bash
# 1. Run Blood type/effect checks & unit tests against PHP 8.3
docker build -f docker/Dockerfile.runtime --build-arg PHP_VERSION=8.3 --build-arg ENABLE_PGO=0 --target test .

# 2. Verify PHP 8.3 (sync, SSE, Fiber, hardening) & Laravel 13 integration
PHP_VERSIONS="8.3" LARAVEL_MATRIX="13:8.3" ENABLE_PGO=0 ./scripts/verify-matrix.sh

# 3. Verify live RabbitMQ / AMQP consumer & publisher integration
ENABLE_PGO=0 ./scripts/verify-amqp.sh
```

### Checking Syntax Before Opening a PR

```bash
# Shell scripts
bash -n scripts/*.sh

# PHP worker scripts
docker run --rm -v "$(pwd):/src:ro" php:8.3-cli-alpine sh -c \
  'set -e; for f in /src/php/*.php /src/php/compiler/*.php /src/docker/pgo-train.php; do php -l "$f"; done'
```

## Making Changes

1. Fork the repository and create a feature branch from `main` (e.g. `feat/my-feature` or `fix/my-bug`).
2. Keep pull requests focused and small when possible.
3. Add unit or integration tests covering your change:
   - Blood unit tests belong in `src/runtime_tests.blood`.
   - End-to-end runtime security, stability, and Laravel checks belong in `scripts/verify-matrix.sh`.
   - RabbitMQ/AMQP checks belong in `scripts/verify-amqp.sh`.
4. Ensure CI passes on your PR (`Lint` + `Build, Unit Tests & Integration` across PHP 8.2, 8.3, and 8.4).

## Architecture Overview

- `src/`: Blood runtime sources — direct zero-copy RFC-9112 HTTP/1.1 epoll shards (`fast_http.blood`), sharded edge cache + pre-serialized wire buffers (`edge_cache.blood`), hardened static files (`static_files.blood`), CLI/env config (`cli.blood`), trusted proxy & structured logging (`proxy_log.blood`), FFI bindings (`php_ffi.blood`), and orchestration/admin server (`main.blood`).
- `csrc/`: Embedded ZTS `libphp` C SAPI bridge (`sapi_bridge.c`), lock-free Vyukov ring pool & wire formatter (`blood_php_host.c`), lazy zero-copy Laravel/multipart hydration (`php_hydration.c`), non-blocking epoll Fiber async I/O (`async_io.c`), and `librabbitmq` AMQP publisher/consumer host (`amqp_host.c`).
- `php/`: Persistent PHP and Laravel workers (sync, Fiber async, and AMQP modes).
- `php/compiler/`: Writes faster copies of some Laravel classes when an image is built. When a new Laravel version changes a method that it relies on, `compile.php` skips that change. To support the version, compare the methods in both versions, then add the new fingerprint from `php php/compiler/compile.php --fingerprints <framework/src>` next to the old one. `scripts/regressions/compiler.php` compares the results of the original and the compiled classes.
- `php/oxide.php` and `csrc/onefile/`: `oxide build` packs an app into one file, and the launcher at the start of that file unpacks and runs it. `scripts/verify-onefile.sh <Laravel image>` checks both, as part of `verify-matrix.sh`.

## Reporting Security Issues

Please **do not** report security vulnerabilities in public GitHub issues. See [SECURITY.md](SECURITY.md) for responsible disclosure instructions.
