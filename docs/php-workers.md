# PHP Workers & Async I/O

You can run plain PHP applications without Laravel by pointing `OXIDE_SCRIPT` at your own worker file.

The container image includes reference workers in `/app/`:

- `/app/worker.php` (copied from `php/bench-worker.php`): synchronous HTTP + SSE example
- `/app/async-worker.php` (copied from `php/async-bench-worker.php`): concurrent Fiber + async HTTP/Redis/timer example

## Synchronous HTTP Worker

Call `oxide_handle_request($handler)` in a `while` loop. OxidePHP runs your handler for each incoming request and exits the loop cleanly on `SIGTERM` or worker recycle.

```php
<?php

declare(strict_types=1);

$handler = static function (array $req): array {
    return [
        'status' => 200,
        'headers' => ['content-type' => 'application/json'],
        'body' => json_encode([
            'method' => $req['method'],
            'path' => $req['path'],
        ], JSON_THROW_ON_ERROR),
    ];
};

while (oxide_handle_request($handler)) {
    // Runs until shutdown or worker recycle
}
```

### Sending Responses Early

If you need to run cleanup after the client already received the response, call `oxide_send_response($status, $headers, $body)` and return `null` from the handler.

## Streaming & SSE

Use `oxide_stream_start()` and `oxide_stream_chunk()` to send chunked responses or Server-Sent Events directly from PHP:

```php
<?php

$handler = static function (array $req): ?array {
    oxide_stream_start(200, [
        'content-type' => 'text/event-stream',
        'cache-control' => 'no-cache',
    ]);

    for ($i = 1; $i <= 5; $i++) {
        $ok = oxide_stream_chunk("event: tick\ndata: {\"n\":{$i}}\n\n");
        if (!$ok) {
            break; // Client disconnected
        }
    }

    return null;
};
```

Returning `null` tells the runtime the response was already streamed.

How streams behave:

- **Chunks are sent as you produce them.** If the client reads slowly, `oxide_stream_chunk()` waits once 256 KB are pending, so memory use stays flat however large the response is. A waiting stream occupies its PHP worker, so size `OXIDE_WORKERS` for the number of long-lived streams you expect.
- **Disconnects are reported.** `oxide_stream_chunk()` returns `false` and `connection_aborted()` returns `1` once the client is gone. Always check one of them in long loops.
- **`OXIDE_REQUEST_TIMEOUT` limits silence, not length.** It restarts with every chunk. SSE endpoints that can be quiet for longer should send a comment line (`: ping\n\n`) as a heartbeat.
- **Failures are visible.** If the handler throws or times out mid-stream, the connection is closed without the final chunk so the client can tell the body is incomplete.

## `exit()`, Fatal Errors & Timeouts

- `exit()` and `die()` (including `dd()`) end the current request only. Whatever was echoed so far is the response.
- After a fatal error such as running out of memory, the client gets a `500` and the worker restarts its script with a clean PHP state.
- In a Fiber worker, all Fibers on a thread share that PHP state. A fatal error or a CPU loop longer than `OXIDE_REQUEST_TIMEOUT` in one Fiber therefore fails the other requests in flight on the same worker too (`500` or `504`).

## Async Fiber Workers

For I/O-bound workloads, a worker thread can multiplex multiple requests using PHP `Fiber` instances driven by OxidePHP's epoll event loop.

### Event Loop Primitives

| Function | Purpose |
| --- | --- |
| `oxide_poll_event(int $active, int $maxFibers): ?array` | Wait for the next `'request'` or `'io'` event (`null` on shutdown or worker recycle: leave the loop and let the script end). |
| `oxide_finish_request(int $reqId, int $status, array $headers, string $body): void` | Send the HTTP response for a specific request ID. |
| `oxide_submit_sleep(int $ms): int` | Schedule a non-blocking timer and return an `$opId`. |
| `oxide_submit_http(string $method, string $url, array $headers = [], string $body = ''): int` | Submit a non-blocking HTTP/2 or HTTPS request via `libcurl` (`curl_multi`). |
| `oxide_submit_redis(string $url, array $command): int` | Submit a non-blocking RESP2 Redis command over a pooled connection. |

Each `oxide_submit_*` function returns a positive `$opId` (or `<= 0` if the queue is full or arguments are invalid). Suspend the Fiber with `Fiber::suspend($opId)` and resume it when `oxide_poll_event()` yields `['type' => 'io', 'op_id' => $opId, ...]`.

### Minimal Fiber Helper Example

```php
<?php

function async_http(string $method, string $url, array $headers = [], string $body = ''): array
{
    $opId = oxide_submit_http($method, $url, $headers, $body);
    if ($opId <= 0) {
        throw new \RuntimeException('Async I/O queue saturated');
    }

    $event = Fiber::suspend($opId);
    if (!($event['ok'] ?? false)) {
        throw new \RuntimeException((string) ($event['error'] ?? 'HTTP error'));
    }

    return [
        'status' => (int) ($event['status'] ?? 200),
        'headers' => (array) ($event['headers'] ?? []),
        'body' => (string) ($event['body'] ?? ''),
    ];
}
```

See [`php/async-bench-worker.php`](../php/async-bench-worker.php) for the complete Fiber dispatch loop.
