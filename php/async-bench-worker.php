<?php

declare(strict_types=1);

/**
 * Pure-PHP 8.4 Fiber + Tokio Async I/O Worker.
 * Multiplexes up to RUNTIME_MAX_FIBERS concurrent requests on a single ZTS OS thread,
 * suspending Fibers on non-blocking Tokio HTTP/2 (reqwest) and timer I/O.
 */

$maxFibers = max(1, (int) (getenv('RUNTIME_MAX_FIBERS') ?: 64));
$upstreamUrl = getenv('UPSTREAM_URL') ?: 'http://mock-upstream:9000/users/42';
$exposeErrors = in_array(strtolower((string) (getenv('RUNTIME_EXPOSE_ERRORS') ?: 'false')), ['1', 'true', 'yes'], true);

function runtime_async_sleep(int $ms): void
{
    $opId = runtime_submit_sleep($ms);
    if ($opId <= 0) {
        throw new \RuntimeException('Async I/O queue saturated');
    }
    Fiber::suspend($opId);
}

function runtime_async_http(string $method, string $url, array $headers = [], string $body = ''): array
{
    $opId = runtime_submit_http($method, $url, $headers, $body);
    if ($opId <= 0) {
        throw new \RuntimeException('Async I/O queue saturated');
    }
    $ev = Fiber::suspend($opId);
    if (!($ev['ok'] ?? false)) {
        throw new \RuntimeException((string) ($ev['error'] ?? 'Async HTTP error'));
    }
    return [
        'status' => (int) ($ev['status'] ?? 200),
        'headers' => (array) ($ev['headers'] ?? []),
        'body' => (string) ($ev['body'] ?? ''),
    ];
}

$handler = static function (array $req) use ($upstreamUrl): array {
    $path = $req['path'];

    if ($path === '/api/io/http') {
        $up = runtime_async_http('GET', $upstreamUrl);
        return [
            'status' => 200,
            'headers' => ['content-type' => 'application/json'],
            'body' => '{"runtime":"rust-php-fibers","upstream_status":' . $up['status'] . ',"upstream":' . $up['body'] . '}',
        ];
    }

    if ($path === '/api/io/sleep') {
        runtime_async_sleep(20);
        return [
            'status' => 200,
            'headers' => ['content-type' => 'application/json'],
            'body' => '{"runtime":"rust-php-fibers","slept_ms":20}',
        ];
    }

    return [
        'status' => 404,
        'headers' => ['content-type' => 'application/json'],
        'body' => '{"error":"not_found"}',
    ];
};

/** @var array<int, array{fiber: Fiber, req_id: int}> $waiting */
$waiting = [];
$activeCount = 0;

while (($event = runtime_poll_event($activeCount, $maxFibers)) !== null) {
    if ($event['type'] === 'request') {
        $reqId = (int) $event['req_id'];
        $fiber = new Fiber($handler);
        $activeCount++;

        try {
            $opId = $fiber->start($event['request']);
            if ($fiber->isTerminated()) {
                $resp = $fiber->getReturn();
                $activeCount--;
                runtime_finish_request(
                    $reqId,
                    (int) ($resp['status'] ?? 200),
                    (array) ($resp['headers'] ?? []),
                    (string) ($resp['body'] ?? '')
                );
            } else {
                $waiting[(int) $opId] = ['fiber' => $fiber, 'req_id' => $reqId];
            }
        } catch (\Throwable $e) {
            error_log(sprintf('Fiber request error: Uncaught %s: %s in %s:%d', $e::class, $e->getMessage(), $e->getFile(), $e->getLine()));
            $activeCount--;
            runtime_finish_request(
                $reqId,
                500,
                ['content-type' => 'text/plain; charset=utf-8'],
                $exposeErrors ? $e->getMessage() : 'Internal Server Error'
            );
        }
    } elseif ($event['type'] === 'io') {
        $opId = (int) $event['op_id'];
        $entry = $waiting[$opId] ?? null;
        if ($entry === null) {
            continue;
        }
        unset($waiting[$opId]);
        $fiber = $entry['fiber'];
        $reqId = $entry['req_id'];

        try {
            $nextOp = $fiber->resume($event);
            if ($fiber->isTerminated()) {
                $resp = $fiber->getReturn();
                $activeCount--;
                runtime_finish_request(
                    $reqId,
                    (int) ($resp['status'] ?? 200),
                    (array) ($resp['headers'] ?? []),
                    (string) ($resp['body'] ?? '')
                );
            } else {
                $waiting[(int) $nextOp] = $entry;
            }
        } catch (\Throwable $e) {
            error_log(sprintf('Fiber request error: Uncaught %s: %s in %s:%d', $e::class, $e->getMessage(), $e->getFile(), $e->getLine()));
            $activeCount--;
            runtime_finish_request(
                $reqId,
                500,
                ['content-type' => 'text/plain; charset=utf-8'],
                $exposeErrors ? $e->getMessage() : 'Internal Server Error'
            );
        }
    }
}
