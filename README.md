<p align="center">
  <img src="assets/oxidephp-banner-dark.svg" alt="OxidePHP: high-performance Blood runtime for PHP and Laravel" width="100%" />
</p>

<h3 align="center">Boot your PHP app once. Keep it running.</h3>

<p align="center">
  One container image to serve your Laravel or PHP app over HTTP and to consume your RabbitMQ queues.<br />
  Web server, PHP engine and workers included.
</p>

<p align="center">
  <a href="https://github.com/goncalosoaresdev/oxidephp/actions/workflows/ci.yml"><img src="https://github.com/goncalosoaresdev/oxidephp/actions/workflows/ci.yml/badge.svg" alt="CI status" /></a>
  <a href="https://github.com/goncalosoaresdev/oxidephp/releases"><img src="https://img.shields.io/github/v/release/goncalosoaresdev/oxidephp?color=FF6A2B&label=release" alt="Latest release" /></a>
  <a href="#supported-versions"><img src="https://img.shields.io/badge/PHP-8.2%20to%208.6-2B0B3A" alt="PHP 8.2 to 8.6" /></a>
  <a href="#supported-versions"><img src="https://img.shields.io/badge/Laravel-12%20%7C%2013-FF6A2B" alt="Laravel 12 and 13" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-2B0B3A" alt="MIT license" /></a>
</p>

<p align="center">
  <a href="#quick-start"><b>Quick start</b></a> ·
  <a href="#features"><b>Features</b></a> ·
  <a href="docs/laravel.md"><b>Laravel guide</b></a> ·
  <a href="docs/README.md"><b>Documentation</b></a> ·
  <a href="CHANGELOG.md"><b>Changelog</b></a>
</p>

---

## Why OxidePHP?

PHP itself is fast. Much of the waiting comes from how it is usually run: with PHP-FPM, every request loads the framework, reads the configuration and registers the services, then throws it all away.

OxidePHP embeds the PHP engine in the web server and keeps your application in memory, so each request goes straight to your code.

```mermaid
flowchart TB
    subgraph fpm [PHP-FPM: on every request]
        direction LR
        A1[Request] --> A2[Boot framework] --> A3[Your code] --> A4[Response] --> A5[Discard everything]
    end
    subgraph oxide [OxidePHP: boot once, then]
        direction LR
        B1[Request] --> B2[Your code] --> B3[Response] --> B4[Reset request state]
    end
    fpm ~~~ oxide
```

How much you gain depends on your app: the boot time goes away, while your database queries and API calls take as long as before.

## Quick start

**Run your Laravel app.** From the project folder, with its Composer dependencies installed:

```bash
docker run --rm -p 8080:8080 \
  -v "$PWD":/var/www/app -w /var/www/app \
  -e LARAVEL_APP_DIR=/var/www/app \
  -e OXIDE_SCRIPT=/app/laravel-worker.php \
  -e OXIDE_PUBLIC_DIR=/var/www/app/public \
  ghcr.io/goncalosoaresdev/oxidephp:php8.4
```

Open <http://localhost:8080>. Your code stays in memory, so restart the container after changing it. On Linux, add `--user "$(id -u):$(id -g)"` if Laravel cannot write to `storage/`.

<details>
<summary><b>Run plain PHP, without a framework</b></summary>

<br />

Save this as `worker.php`:

```php
<?php

$handler = static fn (array $req): array => [
    'status' => 200,
    'headers' => ['content-type' => 'application/json'],
    'body' => json_encode(['hello' => $req['path']]),
];

while (oxide_handle_request($handler)) {
    // Runs until shutdown
}
```

```bash
docker run --rm -p 8080:8080 \
  -v "$PWD/worker.php":/app/worker.php:ro \
  ghcr.io/goncalosoaresdev/oxidephp:php8.4
```

See [PHP Workers & Async I/O](docs/php-workers.md) for streaming and Fibers.

</details>

<details>
<summary><b>Build an image for deployment</b></summary>

<br />

```dockerfile
FROM ghcr.io/goncalosoaresdev/oxidephp:php8.4

WORKDIR /var/www/app
COPY --chown=oxide:oxide . /var/www/app

ENV LARAVEL_APP_DIR=/var/www/app
ENV OXIDE_SCRIPT=/app/laravel-worker.php
ENV OXIDE_PUBLIC_DIR=/var/www/app/public
ENV OXIDE_CACHE_PREFIXES=
```

[Getting Started](docs/getting-started.md) covers Docker Compose, `php.ini` settings, extra PHP extensions and building the runtime from source.

</details>

> [!WARNING]
> **OxidePHP is alpha software.** Options and behavior may still change, and it is not recommended for production yet. Trying it on a side project or an internal tool? [Tell us how it went](https://github.com/goncalosoaresdev/oxidephp/issues).

## Features

<table>
  <tr>
    <td width="50%" valign="top">
      <h3>Made for Laravel</h3>
      Runs your existing app in persistent workers. Sessions, auth, scoped services, locale and open transactions are reset after every request.<br /><br />
      <a href="docs/laravel.md">Laravel guide →</a>
    </td>
    <td width="50%" valign="top">
      <h3>RabbitMQ built in</h3>
      The same image is also a queue consumer, with automatic reconnects, dead-letter handling and confirmed publishing.<br /><br />
      <a href="docs/rabbitmq.md">RabbitMQ guide →</a>
    </td>
  </tr>
  <tr>
    <td valign="top">
      <h3>Real streaming</h3>
      Server-Sent Events and large downloads leave as PHP produces them, with flat memory use and client disconnect detection.<br /><br />
      <a href="docs/php-workers.md#streaming--sse">Streaming →</a>
    </td>
    <td valign="top">
      <h3>Async with Fibers</h3>
      Optional mode where one worker handles many requests while they wait on HTTP or Redis. Laravel's <code>Http::</code> calls work unchanged.<br /><br />
      <a href="docs/laravel.md#async-fiber-mode">Async mode →</a>
    </td>
  </tr>
  <tr>
    <td valign="top">
      <h3>Static files and caching</h3>
      Serves your <code>public/</code> folder with <code>zstd</code> and <code>gzip</code>, and can answer cacheable responses without running PHP.<br /><br />
      <a href="docs/edge.md">Files and caching →</a>
    </td>
    <td valign="top">
      <h3>Ready to operate</h3>
      Health checks, Prometheus metrics, JSON logs, request timeouts, worker recovery and graceful shutdown. Runs as a non-root user.<br /><br />
      <a href="docs/operations.md">Operations →</a>
    </td>
  </tr>
</table>

## How it works

```mermaid
flowchart LR
    C([Clients]) <--> H
    subgraph web [Web container]
        H[HTTP server<br/>static files, cache] <--> P[PHP workers<br/>your app, already booted]
    end
    P -->|publish| Q[(RabbitMQ)]
    subgraph queue [Queue container, same image]
        W[PHP workers<br/>your app, already booted]
    end
    Q --> W
```

The server is written in [Blood](https://github.com/anomalyco/blood) and C, and embeds the official PHP engine as a thread-safe library. The HTTP server and the PHP workers share one process, so a request reaches PHP without FastCGI or a second server in between. Set a queue name and the same image runs as a RabbitMQ consumer instead.

## Ecosystem

OxidePHP works on its own. Two companion projects extend it:

| Project | What it adds |
| :--- | :--- |
| **[Oxide Laravel](https://github.com/goncalosoaresdev/oxide-laravel)** | A Laravel package with a RabbitMQ queue driver, event routing between services and test helpers |
| **[Oxide Gateway](https://github.com/goncalosoaresdev/oxide-gateway)** | An API gateway with routing, JWT authentication, rate limiting and load-aware balancing |

## Supported versions

| PHP | Laravel | Image tag |
| :--- | :--- | :--- |
| 8.6 | 13 | `php8.6` |
| 8.5 | 12, 13 | `php8.5` |
| 8.4 | 12, 13 | `php8.4`, `latest` |
| 8.3 | 12, 13 | `php8.3` |
| 8.2 | 12 | `php8.2` |

Images are published for `amd64` and `arm64`. To pin a release, add its version, for example `php8.4-v0.0.11`.

## Documentation

| Guide | What it covers |
| :--- | :--- |
| [Getting Started](docs/getting-started.md) | Images, Docker Compose, deployment and extra PHP extensions |
| [Laravel Guide](docs/laravel.md) | Workers, state resets, streaming and async mode |
| [PHP Workers & Async I/O](docs/php-workers.md) | Custom workers, streaming and Fibers |
| [RabbitMQ & AMQP](docs/rabbitmq.md) | Consuming, retries, dead-lettering and publishing |
| [Static Files, Caching & Proxies](docs/edge.md) | Assets, response cache, compression and trusted proxies |
| [Configuration](docs/configuration.md) | Every command-line flag and `OXIDE_*` variable |
| [Operations & Testing](docs/operations.md) | Health checks, metrics, shutdown and the test suite |

## Contributing

Bug reports, ideas and pull requests are welcome. Start with [CONTRIBUTING.md](CONTRIBUTING.md) and the [Code of Conduct](CODE_OF_CONDUCT.md). Please report security problems privately, as described in [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
