# Getting Started

> [!WARNING]
> **Alpha Software:** OxidePHP is currently an alpha release and is **not advised for use in production systems**.

OxidePHP ships as a self-contained container image with an embedded ZTS `libphp` engine, OPcache + tracing JIT, and built-in HTTP/AMQP workers. You do not need PHP-FPM, Nginx, or Laravel Octane.

## Supported Versions

| Stack | Supported Versions |
| --- | --- |
| PHP (ZTS) | `8.2`, `8.3`, `8.4`, `8.5`, `8.6` |
| Laravel | `12.x` (PHP `8.2` to `8.5`), `13.x` (PHP `8.3` to `8.6`) |

## Build the Image

Choose any supported PHP version (`8.2`, `8.3`, `8.4`, `8.5`, or `8.6`) with the `PHP_VERSION` build argument:

```bash
docker build \
  -f docker/Dockerfile.runtime \
  --build-arg PHP_VERSION=<version> \
  -t oxidephp:php<version> .
```

For faster local builds without LLVM Profile-Guided Optimization, add `--build-arg ENABLE_PGO=0`.

## Run an Existing Laravel App

### Local Development with Docker Compose

Verify your app boots with the bundled PHP CLI first, then start the server:

```bash
docker run --rm -v /path/to/your-app:/var/www/app -w /var/www/app \
  --entrypoint /usr/local/bin/php oxidephp:php<version> artisan about

PHP_VERSION=<version> APP_DIR=/path/to/your-app \
  docker compose -f docker/docker-compose.laravel.example.yml up
```

The app listens on `http://127.0.0.1:8080` and admin stats are available at `http://127.0.0.1:9090/_oxide/stats`.

### Production Dockerfile

Use [`docker/Dockerfile.laravel-app.example`](../docker/Dockerfile.laravel-app.example) as a starting point:

```dockerfile
# Replace <version> with any supported PHP version (8.2, 8.3, 8.4, 8.5, 8.6), or use :latest
FROM ghcr.io/goncalosoaresdev/oxidephp:php<version>

WORKDIR /var/www/app
COPY --chown=oxide:oxide . /var/www/app

ENV LARAVEL_APP_DIR=/var/www/app
ENV OXIDE_SCRIPT=/app/laravel-worker.php
ENV OXIDE_PUBLIC_DIR=/var/www/app/public
ENV OXIDE_CACHE_PREFIXES=

EXPOSE 8080
```

OxidePHP runs as the non-root user `oxide` (`uid=1000`) by default.

## Custom PHP INI Settings

Drop `.ini` files into `/usr/local/etc/php/conf.d/` to override PHP defaults. For local development where files change on disk, enable OPcache timestamp validation:

```ini
; /usr/local/etc/php/conf.d/99-dev.ini
opcache.validate_timestamps=1
opcache.revalidate_freq=0
memory_limit=512M
```

## Bundled & Extra PHP Extensions

Every image includes these extensions out of the box:

`pdo_mysql`, `mysqli` (`mysqlnd`), `pdo_sqlite`, `redis` (`phpredis`), `sodium` (with `argon2i`/`argon2id`), `zip`, `soap`, `intl`, `exif`, `sockets`, `bcmath`, `curl`, `mbstring`, `openssl`, `fileinfo`, `xml`, `dom`, `simplexml`, `pcntl`, `session`, `zlib`, `Zend OPcache`.

To add more PHP core or PECL extensions, use `install-oxide-extensions`. It compiles extensions against the embedded ZTS PHP headers and removes temporary build packages in the same layer:

```dockerfile
FROM ghcr.io/goncalosoaresdev/oxidephp:php<version>

USER root
RUN install-oxide-extensions pdo_pgsql gd amqp igbinary

# Optional: pin a PECL version or pass custom compiler/configure flags
RUN OXIDE_EXT_CFLAGS="-O3" \
    OXIDE_EXT_CONFIGURE_FLAGS="--with-webp --with-jpeg" \
    install-oxide-extensions amqp-2.1.2
USER oxide
```

Useful commands and env vars for `install-oxide-extensions`:

- `install-oxide-extensions --list` shows the built-in catalog of core and PECL extensions.
- `install-oxide-extensions --installed` lists currently loaded extensions.
- `OXIDE_EXT_APT_BUILD_DEPS` adds temporary apt packages purged after compilation.
- `OXIDE_EXT_APT_RUNTIME_DEPS` adds apt runtime libraries kept in the final image.
