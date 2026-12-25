# Laravel Guide

OxidePHP runs Laravel directly inside persistent ZTS PHP worker threads. Each worker boots `bootstrap/app.php` once, warms up the HTTP kernel, and reuses the application across requests. The [async worker](#isolation-between-concurrent-requests) boots one application for each request that it handles at the same time.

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

## Compile Views When You Build

Laravel compiles a Blade view when it is first shown. Do it when you build your image, so that no visitor has to wait for it:

```dockerfile
RUN php artisan view:cache
```

Without Livewire, a view that you edit on a running server is shown right away. All other changes to PHP files need a restart, and so do views in apps with Livewire.

## Compile Laravel for Less CPU per Request

Laravel works out the same things again for every model it creates and every attribute it reads, such as the casts of the model. The compiler writes copies of four Laravel classes that remember the answers. Pages that load many models gain the most. This is experimental, and off unless you run it.

Run it when you build your image, after `composer install`:

```dockerfile
RUN php /app/compiler/compile.php /var/www/app
```

It lists what it changed and writes the copies to `bootstrap/cache/oxide`. All three Laravel workers load them from there. `artisan` and your tests keep using Laravel's own classes, and nothing in `vendor/` changes.

- **Laravel versions:** each change applies only to versions of Laravel's code that it was checked against, and is left out otherwise. The output then says `skipped`. Recent versions of Laravel 13 get all three changes, recent versions of Laravel 12 only the one for reading attributes.
- **After an update:** run it again when you update Laravel. Until then, the workers use Laravel's own classes, and say so in the log when they start.
- **Your models:** models with their own constructor, or with casts that depend on the request, keep using Laravel's code where it matters.
- **PostgreSQL:** a `select` that runs more than once on a connection, outside of a transaction, keeps its prepared statement. PostgreSQL may then use one plan for all values. If a query is fast for some values and slow for others, set `plan_cache_mode` to `force_custom_plan` for your database user.
- **Turn it off:** set `OXIDE_LARAVEL_COMPILED=0` and restart.

## Automatic State Cleanup

Because the Laravel container stays in memory between requests, OxidePHP automatically flushes per-request state in a `finally` block after every response is sent:

- Scoped container instances (`forgetScopedInstances()`)
- Auth guards (`forgetGuards()`), also the one injected as `Illuminate\Contracts\Auth\Guard`, and the default guard, which `auth:admin` or `auth:api` middleware changes
- Everything that a request changes with `config([...])`
- Session driver data and IDs (only for drivers already instantiated, keeping stateless APIs fast)
- Queued cookies (`flushQueuedCookies()`)
- View state (`flushState()`) and data from `View::share()`
- Livewire state (`flushState()`), and what its tables change about pagination
- Callbacks registered with `resolving()`, `beforeResolving()`, `afterResolving()` or a facade's `resolved()`, as Filament does for render hooks, colors and icons. The ones from service providers stay.
- Packages: data from `Inertia::share()`, Socialite's providers, Pennant's remembered feature values, and the team and loaded roles of `spatie/laravel-permission`
- `URL::defaults()`, `URL::forceRootUrl()`, `URL::forceScheme()` and Vite settings such as the CSP nonce
- `array` cache stores
- Uncommitted database transactions (rolled back automatically)
- Query log, query durations (`DB::whenQueryingForLongerThan()`) and `sticky` reads from the primary database
- Application locale, date and number formats, and `date_default_timezone_set()`
- Values remembered with `once()`
- Log context (`Log::withContext()` and `Log::shareContext()`)
- Work for after the response (`dispatchAfterResponse()` and `app()->terminating()`), once it has run. To run something after every request, register it in a service provider.

Settings return to what they were when the application had booted, so make changes that are meant for every request in a service provider. Deferred service providers of packages, which Laravel normally loads when they are first needed, load at startup for the same reason.

These stay until the worker restarts: other PHP settings (`ini_set()`, `putenv()`), static properties, and event listeners that a request registers.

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

### Isolation Between Concurrent Requests

Every concurrent request has a Laravel application of its own, with its own login, session, database connections and singletons. The worker boots an application when more requests overlap than before, and reuses it for later requests. The first two are booted at startup.

This has some consequences for your app:

- `bootstrap/app.php`, service providers and route files run more than once in the same PHP thread. Do not declare functions or classes in route files, or guard them with `function_exists()`. An app that cannot be booted twice fails at startup.
- Each application takes memory. When an additional one would not leave enough room below `OXIDE_MAX_MEMORY_MB` and PHP's `memory_limit`, the worker takes fewer requests at a time and logs this once. Raise both limits to allow more.
- Each concurrent request can open its own database connection. Allow for up to `OXIDE_WORKERS` × `OXIDE_MAX_FIBERS` connections, or lower `OXIDE_MAX_FIBERS`.
- Static properties of your own classes and of third-party packages, except Livewire, are still shared by all requests of a worker. Do not keep the data of a request in them.

### Non-Blocking Outbound HTTP

Laravel's `Http::` facade is automatically wired to OxidePHP's non-blocking `libcurl` (`curl_multi`) pool. Existing calls like `Http::get(...)` suspend the current Fiber while waiting for the remote server and resume once the response arrives. Calls from service providers and flush hooks, which run outside of a request, block as usual.

### Non-Blocking Redis & Cache

Set `OXIDE_ASYNC_REDIS=true` (or `REDIS_CLIENT=oxide`) to route Laravel's `Redis` facade and Redis-backed cache and sessions through OxidePHP's pooled non-blocking RESP2 driver:

```bash
OXIDE_SCRIPT=/app/laravel-async-worker.php \
OXIDE_ASYNC_REDIS=true \
OXIDE_REDIS_URL=redis://redis:6379/0 \
OXIDE_MAX_FIBERS=64 \
oxidephp
```

You can also run raw async Redis commands directly with `oxide_async_redis(['INCR', 'hits'])`.

Note: Redis Cluster and pub/sub subscriptions are not supported by the async Fiber Redis driver.
