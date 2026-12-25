<?php
// Worker used by scripts/verify-regressions.py (blocking mode).
$t = static fn (string $b, array $h = []): array => ['status' => 200, 'headers' => ['content-type' => 'text/plain'] + $h, 'body' => $b];
$after = null;
$handler = static function (array $r) use ($t, &$after): ?array {
    if (str_starts_with($r['path'], '/api/cached/cc/')) { // Cache-Control taken from the path
        return $t('ok', ['cache-control' => 'public, ' . rawurldecode(substr($r['path'], 15))]);
    }
    switch ($r['path']) {
        case '/stream':
            oxide_stream_start(200, ['content-type' => 'text/event-stream']);
            for ($i = 0; $i < 5; $i++) { oxide_stream_chunk("data: $i\n\n"); usleep(400000); }
            return null;
        case '/longstream': // longer than OXIDE_REQUEST_TIMEOUT in total, but never silent for that long
            oxide_stream_start(200, ['content-type' => 'text/event-stream']);
            for ($i = 0; $i < 6; $i++) { oxide_stream_chunk("data: $i\n\n"); usleep(700000); }
            return null;
        case '/bigstream':
            oxide_stream_start(200, ['content-type' => 'application/octet-stream']);
            $c = str_repeat('x', 1 << 20);
            for ($i = 0; $i < 300; $i++) { oxide_stream_chunk($c); }
            return null;
        case '/gone':
            oxide_stream_start(200, ['content-type' => 'text/event-stream']);
            $n = 0;
            while ($n < 40 && oxide_stream_chunk("data: x\n\n")) { $n++; usleep(100000); }
            error_log("GONE accepted=$n");
            return null;
        case '/brokenstream':
            oxide_stream_start(200, ['content-type' => 'text/plain']);
            oxide_stream_chunk('partial');
            throw new RuntimeException('mid-stream failure');
        case '/api/cached/h': return $t($r['method'] === 'HEAD' ? '' : 'REAL BODY');
        case '/api/cached/who': return $t('who=' . ($r['headers']['authorization'] ?? $r['headers']['cookie'] ?? 'nobody'));
        case '/api/cached/big': return $t(str_repeat('cache me ', 1000));
        case '/exit': echo 'bye'; exit(1);
        case '/oom': $a = []; while (true) { $a[] = str_repeat('x', 1 << 20); }
        case '/slow': usleep(500000); return $t('slow');
        case '/slower': usleep(2500000); return $t('slower');
        case '/date': return $t('d', ['Date' => 'Thu, 01 Jan 1970 00:00:00 GMT']);
        case '/app504': return ['status' => 504, 'headers' => [], 'body' => 'sent by the app'];
        case '/throw': throw new RuntimeException('uncaught');
        case '/spin': while (true) {}
        case '/blocked': exec('sleep 5'); return $t('late'); // PHP's own timeout cannot interrupt this
        case '/limit': set_time_limit(3); return $t('limited');
        case '/metric':
            oxide_metric_inc('app_orders_total', ['kind' => "a\"b\\c\nd"], 1.5);
            oxide_metric_set('app_depth', 7);
            oxide_metric_inc('oxide_events_test_total', ['n' => 1]);
            return $t('ok');
        case '/metric-bad': return $t(implode('', array_map('intval', [
            @oxide_metric_inc('bad name'), @oxide_metric_inc('oxide_up'), @oxide_metric_inc('x', ['bad-label' => 1]),
            @oxide_metric_inc('x', [], -1), @oxide_metric_set('x', NAN), @oxide_metric_set('app_orders_total', 1),
            @oxide_metric_inc('x', ['a' => []]),
        ])));
        case '/metric-many':
            for ($i = 0; $i < 3000; $i++) { @oxide_metric_inc('app_many_total', ['id' => $i, 'pad' => str_repeat('p', 40)]); }
            return $t('ok');
        case '/m': return $t('method=' . $r['method']);
        case '/rid': return $t($r['headers']['x-request-id'] ?? 'none');
        case '/logs':
            error_log("line one\nline \"two\"\t\x01 bad:\xff ok:é");
            trigger_error('careful', E_USER_WARNING);
            error_log(str_repeat('é', 20000));
            $after = 'after the response';
            return $t('logged');
        case '/flood': for ($i = 0; $i < 200; $i++) { error_log(str_repeat('x', 10000)); } return $t('flooded');
        case '/hlen': return $t('len=' . strlen($r['headers']['cookie'] ?? ''));
    }
    return $t('ok');
};
while (oxide_handle_request($handler)) {
    if ($after !== null) { error_log($after); $after = null; }
}
