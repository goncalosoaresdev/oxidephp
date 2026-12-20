<?php

declare(strict_types=1);

/**
 * Identical Pure-PHP Persistent Worker for FrankenPHP Worker Mode comparison.
 */

ignore_user_abort(true);

$bootedAt = microtime(true);
$counter = 0;

$largePayload = json_encode([
    'runtime' => 'frankenphp',
    'records' => array_map(
        static fn (int $i): array => [
            'id' => $i,
            'uuid' => sprintf('00000000-0000-4000-8000-%012d', $i),
            'name' => "Service Record #{$i}",
            'region' => ($i % 2 === 0) ? 'us-east-1' : 'eu-west-1',
            'status' => ($i % 5 === 0) ? 'degraded' : 'healthy',
            'tags' => ['docker', 'linux', 'php', 'frankenphp'],
        ],
        range(1, 50)
    ),
], JSON_THROW_ON_ERROR);

$upstreamUrl = getenv('UPSTREAM_URL') ?: 'http://mock-upstream:9000/users/42';
$curlHandle = curl_init();
curl_setopt_array($curlHandle, [
    CURLOPT_RETURNTRANSFER => true,
    CURLOPT_TIMEOUT => 10,
    CURLOPT_TCP_NODELAY => true,
]);

$handler = static function () use ($bootedAt, &$counter, $largePayload, $upstreamUrl, $curlHandle): void {
    $counter++;
    $uri = $_SERVER['REQUEST_URI'] ?? '/';
    $path = parse_url($uri, PHP_URL_PATH) ?: '/';
    $method = $_SERVER['REQUEST_METHOD'] ?? 'GET';

    header('Content-Type: application/json');

    if ($path === '/api/json' || $path === '/api/cached/json') {
        http_response_code(200);
        echo json_encode([
            'runtime' => 'frankenphp',
            'path' => $path,
            'method' => $method,
            'handled_on_worker' => $counter,
            'uptime_ms' => (int) ((microtime(true) - $bootedAt) * 1000),
            'items' => [
                ['id' => 1, 'name' => 'Alpha', 'active' => true],
                ['id' => 2, 'name' => 'Beta', 'active' => true],
                ['id' => 3, 'name' => 'Gamma', 'active' => false],
            ],
        ], JSON_THROW_ON_ERROR);
        return;
    }

    if ($path === '/api/compute') {
        $sum = 0;
        for ($i = 1; $i <= 5000; $i++) {
            $sum += ($i * 31) ^ ($i >> 1);
        }
        http_response_code(200);
        echo json_encode(['runtime' => 'frankenphp', 'sum' => $sum], JSON_THROW_ON_ERROR);
        return;
    }

    if ($path === '/api/stampede') {
        usleep(5000);
        header('Cache-Control: public, max-age=1');
        header('ETag: "stampede-v1"');
        http_response_code(200);
        echo $largePayload;
        return;
    }

    if ($path === '/api/large') {
        http_response_code(200);
        echo $largePayload;
        return;
    }

    if ($path === '/api/io/http') {
        curl_setopt($curlHandle, CURLOPT_URL, $upstreamUrl);
        $body = (string) curl_exec($curlHandle);
        $status = (int) curl_getinfo($curlHandle, CURLINFO_HTTP_CODE);
        http_response_code(200);
        echo '{"runtime":"frankenphp-blocking","upstream_status":' . $status . ',"upstream":' . $body . '}';
        return;
    }

    if ($path === '/api/io/sleep') {
        usleep(20000);
        http_response_code(200);
        echo '{"runtime":"frankenphp-blocking","slept_ms":20}';
        return;
    }

    http_response_code(404);
    echo '{"error":"not_found"}';
};

while (\frankenphp_handle_request($handler)) {
    // Keep serving requests
}
