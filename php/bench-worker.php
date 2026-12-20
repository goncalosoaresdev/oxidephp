<?php

declare(strict_types=1);

/**
 * Pure-PHP Persistent Worker for raw runtime overhead, Cache-Control singleflight,
 * and native zstd/gzip compression benchmarks.
 */

$bootedAt = microtime(true);
$counter = 0;

$largePayload = json_encode([
    'runtime' => 'rust-php',
    'records' => array_map(
        static fn (int $i): array => [
            'id' => $i,
            'uuid' => sprintf('00000000-0000-4000-8000-%012d', $i),
            'name' => "Service Record #{$i}",
            'region' => ($i % 2 === 0) ? 'us-east-1' : 'eu-west-1',
            'status' => ($i % 5 === 0) ? 'degraded' : 'healthy',
            'tags' => ['docker', 'linux', 'php', 'rust-runtime'],
        ],
        range(1, 50)
    ),
], JSON_THROW_ON_ERROR);

$handler = static function (array $req) use ($bootedAt, &$counter, $largePayload): ?array {
    $counter++;
    $path = $req['path'];

    if ($path === '/api/json' || $path === '/api/cached/json') {
        return [
            'status' => 200,
            'headers' => [
                'content-type' => 'application/json',
            ],
            'body' => json_encode([
                'runtime' => 'rust-php',
                'php_version' => PHP_VERSION,
                'path' => $path,
                'method' => $req['method'],
                'handled_on_worker' => $counter,
                'uptime_ms' => (int) ((microtime(true) - $bootedAt) * 1000),
                'items' => [
                    ['id' => 1, 'name' => 'Alpha', 'active' => true],
                    ['id' => 2, 'name' => 'Beta', 'active' => true],
                    ['id' => 3, 'name' => 'Gamma', 'active' => false],
                ],
            ], JSON_THROW_ON_ERROR),
        ];
    }

    if ($path === '/api/compute') {
        $sum = 0;
        for ($i = 1; $i <= 5000; $i++) {
            $sum += ($i * 31) ^ ($i >> 1);
        }
        return [
            'status' => 200,
            'headers' => ['content-type' => 'application/json'],
            'body' => json_encode(['runtime' => 'rust-php', 'sum' => $sum], JSON_THROW_ON_ERROR),
        ];
    }

    // Simulates a 5ms DB/compute endpoint returning standard HTTP Cache-Control (1s TTL)
    if ($path === '/api/stampede') {
        usleep(5000);
        return [
            'status' => 200,
            'headers' => [
                'content-type' => 'application/json',
                'cache-control' => 'public, max-age=1',
                'etag' => '"stampede-v1"',
            ],
            'body' => $largePayload,
        ];
    }

    // Uncached ~8KB JSON payload for zstd/gzip compression throughput benchmark
    if ($path === '/api/large') {
        return [
            'status' => 200,
            'headers' => ['content-type' => 'application/json'],
            'body' => $largePayload,
        ];
    }

    // Native chunked/SSE streaming directly from PHP into Hyper via runtime_stream_chunk()
    if ($path === '/api/stream') {
        runtime_stream_start(200, [
            'content-type' => 'text/event-stream',
            'cache-control' => 'no-cache',
        ]);
        for ($i = 1; $i <= 8; $i++) {
            if (!runtime_stream_chunk("event: tick\ndata: {\"chunk\":{$i},\"runtime\":\"rust-php\"}\n\n")) {
                break;
            }
        }
        return null;
    }

    return [
        'status' => 404,
        'headers' => ['content-type' => 'application/json'],
        'body' => '{"error":"not_found"}',
    ];
};

while (runtime_handle_request($handler)) {
    // Keep serving requests
}
