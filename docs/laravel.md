# Laravel Guide

OxidePHP runs Laravel directly inside persistent ZTS PHP worker threads with no Octane dependency. Each worker boots `bootstrap/app.php` once, warms up the HTTP kernel, and reuses the application across requests.

## Choosing a Worker

Two Laravel HTTP workers are baked into `/app/` inside the container image:

| Script | Mode | Best For |
| --- | --- | --- |
| `/app/laravel-worker.php` | Synchronous per worker thread | Standard Laravel apps, streaming downloads, SSE |
| `/app/laravel-async-worker.php` | Concurrent PHP Fibers per worker thread | I/O-heavy apps making outbound HTTP or Redis calls |

Set `OXIDE_SCRIPT` and `LARAVEL_APP_DIR` to select a worker:

```bash
OXIDE_SCRIPT=/app/laravel-worker.php \
LARAVEL_APP_DIR=/var/www/app \
OXIDE_PUBLIC_DIR=/var/www/app/public \
oxidephp
```

## Request Hydration

Incoming HTTP requests are hydrated directly into `Illuminate\Http\Request` in C before entering Laravel's kernel, including:

- Percent-decoded query parameters and cookies
- `application/x-www-form-urlencoded` fields
- `multipart/form-data` file uploads (written to temp files, registered as valid PHP uploaded files, and cleaned up automatically after the request)
- `Host`-derived server parameters

### Legacy Superglobals

By default, OxidePHP skips populating `$_SERVER`, `$_GET`, `$_POST`, `$_COOKIE`, and `$_FILES` for speed. If a third-party SDK reads PHP superglobals directly, enable sync mode in `laravel-worker.php`:

```bash
OXIDE_SYNC_SUPERGLOBALS=true
```

## Automatic State Cleanup

Because the Laravel container stays in memory between requests, OxidePHP automatically flushes per-request state in a `finally` block after every response is sent:

- Scoped container instances (`forgetScopedInstances()`)
- Auth guards (`forgetGuards()`)
- Session driver data and IDs (only for drivers already instantiated, keeping stateless APIs fast)
- Queued cookies (`flushQueuedCookies()`)
- View shared state (`flushState()`)
- Uncommitted database transactions (rolled back automatically)
- Application locale (restored to the boot-time default)

The HTTP response is flushed to the client before `$kernel->terminate()` and state resets run, so cleanup does not add to response latency.

### Custom Flush Hooks

If your app stores request-scoped data on custom singletons, point `OXIDE_FLUSH_HOOK` at a PHP file returning `callable(Application): void`:

```php
<?php
// config/oxide-flush.php

use Illuminate\Foundation\Application;

return static function (Application $app): void {
    if ($app->resolved(\App\Support\TenantContext::class)) {
        $app->make(\App\Support\TenantContext::class)->reset();
    }
};
```

```bash
OXIDE_FLUSH_HOOK=/var/www/app/config/oxide-flush.php
```

## Streaming Downloads & SSE

Long-running streams should stop when `connection_aborted()` returns `1`. The async worker (`/app/laravel-async-worker.php`) buffers streamed responses, so use the synchronous worker for SSE and large downloads.

In `/app/laravel-worker.php`, `BinaryFileResponse` and `StreamedResponse` stream directly through OxidePHP without buffering the full response in PHP memory:

- `response()->download($path)->deleteFileAfterSend()` works out of the box.
- `response()->streamDownload(...)` and Server-Sent Events (`text/event-stream`) stream chunks as they are written.

## Async Fiber Mode

Switch to `/app/laravel-async-worker.php` to multiplex up to `OXIDE_MAX_FIBERS` (default `64`) concurrent requests per worker thread using PHP Fibers.

To keep concurrent Fibers isolated, each active Fiber runs inside a cloned `Application` sandbox from a reusable pool, swapped on every Fiber switch.

### Non-Blocking Outbound HTTP

Laravel's `Http::` facade is automatically wired to OxidePHP's non-blocking `libcurl` (`curl_multi`) pool. Existing calls like `Http::get(...)` suspend the current Fiber while waiting for the remote server and resume once the response arrives.

### Non-Blocking Redis & Cache

Set `OXIDE_ASYNC_REDIS=true` (or `REDIS_CLIENT=oxide`) to route Laravel's `Redis` and Redis-backed `Cache` facades through OxidePHP's pooled non-blocking RESP2 driver:

```bash
OXIDE_SCRIPT=/app/laravel-async-worker.php \
OXIDE_ASYNC_REDIS=true \
OXIDE_REDIS_URL=redis://redis:6379/0 \
OXIDE_MAX_FIBERS=64 \
oxidephp
```

You can also run raw async Redis commands directly with `oxide_async_redis(['INCR', 'hits'])`.

Note: Redis Cluster and pub/sub subscriptions are not supported by the async Fiber Redis driver.
