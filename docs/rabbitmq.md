# RabbitMQ & AMQP

OxidePHP includes a native AMQP 0-9-1 engine (`librabbitmq`). You can run the same container image as a dedicated RabbitMQ consumer deployment, and publish broker-confirmed messages from both HTTP and AMQP workers.

## Running in Consumer Mode

Consumer mode activates automatically when `OXIDE_AMQP_QUEUE` is set (or explicitly with `OXIDE_MODE=amqp`). The runtime manages background heartbeats, automatic reconnects with exponential backoff, `basic.qos` prefetch, graceful `SIGTERM` drain, and `/healthz` + `/metrics` on the admin listener.

### Laravel Consumer

```bash
docker run --rm \
  -v /path/to/your-laravel-app:/var/www/app \
  -e OXIDE_MODE=amqp \
  -e OXIDE_SCRIPT=/app/laravel-amqp-worker.php \
  -e LARAVEL_APP_DIR=/var/www/app \
  -e OXIDE_AMQP_URL="amqp://user:pass@rabbitmq:5672/%2f" \
  -e OXIDE_AMQP_QUEUE="orders.events" \
  -e OXIDE_AMQP_HANDLER="App\Amqp\OrderEventHandler" \
  -e OXIDE_ADMIN_LISTEN="0.0.0.0:9090" \
  oxidephp:php<version>
```

`/app/laravel-amqp-worker.php` boots Laravel once per worker thread, auto-decodes JSON payloads, and flushes scoped container instances, auth guards, uncommitted DB transactions, log context, and locale after every message.

It supports two dispatch styles:

1. **Dedicated handler class** (recommended): Set `OXIDE_AMQP_HANDLER="App\Amqp\OrderEventHandler"` (calls `__invoke(array $delivery, mixed $payload)`) or `OXIDE_AMQP_HANDLER="App\Amqp\OrderEventHandler@handle"`.
2. **Laravel Event Dispatcher**: Leave `OXIDE_AMQP_HANDLER` unset. Messages dispatch as `event($eventName, [$payload, $delivery])`, where `$eventName` falls back from `$delivery['type']` to `$delivery['routing_key']` to `$delivery['queue']`.

If the app has the [`oxidephp/laravel`](https://github.com/goncalosoaresdev/oxide-laravel) package with event retries, this worker hands over to it. You then also get queued jobs, `#[Consume]` handlers and retries with backoff. Both dispatch styles above keep working, but handlers registered through the package are matched first.

### Pure PHP Consumer

Use `OXIDE_SCRIPT=/app/amqp-worker.php` and point `OXIDE_AMQP_HANDLER` at a PHP file returning `callable(array $delivery): mixed`, or call `oxide_handle_amqp_delivery($handler)` in your own script.

Each `$delivery` array contains:
`queue`, `consumer_tag`, `delivery_tag`, `redelivered`, `exchange`, `routing_key`, `body`, `headers`, `content_type`, `content_encoding`, `correlation_id`, `reply_to`, `message_id`, `type`, `app_id`, `user_id`, `expiration`, `timestamp`, `priority`, `delivery_mode`.

## Message Dispositions

Control how RabbitMQ acknowledges a message via your handler's return value:

| Return Value | RabbitMQ Action |
| --- | --- |
| `'ack'`, `true`, or `null` | `basic.ack` |
| `'nack'` or `false` | `basic.nack(requeue=false)` (routes to DLX if configured) |
| `'requeue'` | `basic.nack(requeue=true)` |
| `'reject'` | `basic.reject(requeue=false)` |
| `['action' => 'nack', 'requeue' => true]` | Explicit action and requeue flag |

Uncaught exceptions follow `OXIDE_AMQP_ON_ERROR` (default `nack`), and PHP watchdog timeouts follow `OXIDE_AMQP_ON_TIMEOUT` (default `nack`).

### Poison-Pill Protection

Set `OXIDE_AMQP_MAX_REDELIVERIES` (for example `5`) to cap retries. When a message's `x-delivery-count` or `x-death` count reaches that limit, OxidePHP forces `requeue=false` so failing messages move to your dead-letter exchange instead of looping forever.

## Auto-Declaring Topology

Set `OXIDE_AMQP_DECLARE_QUEUE=true` to declare durable queues (and optionally an exchange, bindings, and dead-letter exchange) on connect:

```bash
OXIDE_AMQP_DECLARE_QUEUE=true
OXIDE_AMQP_QUEUE=orders.events
OXIDE_AMQP_QUEUE_TYPE=quorum
OXIDE_AMQP_EXCHANGE=domain.events
OXIDE_AMQP_EXCHANGE_TYPE=topic
OXIDE_AMQP_ROUTING_KEYS="order.created,order.updated"
OXIDE_AMQP_DLX=domain.dlx
```

## Publishing Messages

Whenever `OXIDE_AMQP_URL` is set (in either HTTP or AMQP mode), PHP workers can publish messages through a small connection pool (one connection per worker, at most 8 per container) with broker publisher confirms:

```php
$ok = oxide_amqp_publish('domain.events', 'order.created', json_encode($event), [
    'content_type'   => 'application/json',
    'correlation_id' => $requestId,
    'type'           => 'OrderCreated',
    'headers'        => ['x-service' => 'checkout'],
    'delivery_mode'  => 2,    // 2 = persistent (default)
    'confirm'        => true, // Wait for broker confirm (default)
]);

if (!$ok) {
    throw new \RuntimeException(oxide_amqp_last_error());
}
```

Supported `$options` keys: `headers`, `content_type`, `content_encoding`, `correlation_id`, `reply_to`, `message_id`, `type`, `app_id`, `user_id`, `expiration`, `timestamp`, `priority`, `delivery_mode`, `mandatory`, `confirm`.

With `'mandatory' => true` and confirms on, publishing a message that no queue would receive returns `false` with an `unroutable` error. Without `mandatory`, the broker drops such messages silently.

### Delayed Messages

`oxide_amqp_publish_delayed()` routes a message to its exchange and routing key after a delay. It takes the same `$options`, except that `expiration` is ignored:

```php
oxide_amqp_publish_delayed('', 'emails', json_encode($job), 30_000); // milliseconds
```

It works with stock RabbitMQ. The runtime declares one durable queue per target and delay length (for example `emails.delayed.30000`), whose messages are dead-lettered to the target when they expire. Unused delay queues are deleted one hour after their last message was due.

- The AMQP user needs `configure`, `write` and `read` permission on these queues, and `write` on the target exchange.
- The target queue must exist when the delay ends.
- With `OXIDE_AMQP_QUEUE_TYPE=quorum` the delay queues are replicated quorum queues. Set it on every container that publishes.
- The maximum delay is about 49 days.
- Round delays where you can. Each distinct length creates its own queue.

### Publishing from the CLI

The same functions work in the image's `php` command, for example in `artisan` commands and the scheduler. They read `OXIDE_AMQP_URL`, `OXIDE_AMQP_QUEUE_TYPE`, `OXIDE_AMQP_HEARTBEAT`, `OXIDE_AMQP_CONNECTION_TIMEOUT` and `OXIDE_AMQP_PUBLISH_TIMEOUT`, and connect on the first publish.

Configure the confirm timeout with `OXIDE_AMQP_PUBLISH_TIMEOUT` (default `10` seconds).
