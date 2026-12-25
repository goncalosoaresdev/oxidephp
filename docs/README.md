# OxidePHP Documentation

> [!WARNING]
> **Alpha Software:** OxidePHP is in an alpha release stage and is **not advised for use in production systems**.

OxidePHP is a single-binary HTTP and RabbitMQ/AMQP runtime for PHP and Laravel, built in Blood with an embedded ZTS `libphp` engine.

## Start Here

- [Getting Started](getting-started.md): Build or run the container image, configure PHP INI, and install extra extensions.
- [Laravel Guide](laravel.md): Run Laravel in persistent workers, handle streaming, reset state, and enable async Fiber I/O.
- [Your App as One File](one-file.md): Pack your app, PHP and OxidePHP into one file that runs without Docker (experimental).
- [PHP Workers & Async I/O](php-workers.md): Build custom persistent PHP workers, stream SSE responses, and use non-blocking Fibers.

## Features

- [RabbitMQ & AMQP](rabbitmq.md): Consume queues in dedicated AMQP mode and publish broker-confirmed messages.
- [Static Files, Caching & Proxies](edge.md): Serve static assets, enable L1 edge caching, and configure proxies or gateway mode.

## Reference & Production

- [Configuration](configuration.md): All CLI flags and `OXIDE_*` environment variables grouped by topic.
- [Operations & Testing](operations.md): Health checks, admin stats, Prometheus metrics, worker lifecycle, and test scripts.
