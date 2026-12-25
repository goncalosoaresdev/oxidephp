<?php
// Worker used by scripts/verify-regressions.py: minimal Fiber loop, same shape as the shipped async workers.
if (is_file('/tmp/oxide-boot-broken')) { throw new RuntimeException('boot broken on purpose'); }
$h = static function (int $id, array $r): void {
    if ($r['path'] === '/oom') { $a = []; while (true) { $a[] = str_repeat('x', 1 << 20); } }
    if ($r['path'] === '/spin') { while (true) {} }
    if ($r['path'] === '/die') { touch('/tmp/oxide-boot-broken'); $a = []; while (true) { $a[] = str_repeat('x', 1 << 20); } }
    if ($r['path'] === '/sleep') {
        parse_str($r['query'] ?? '', $q);
        Fiber::suspend(oxide_submit_sleep((int) $q['ms']));
        error_log('woke ' . $q['tag']);
    }
    if ($r['path'] === '/http') {
        parse_str($r['query'] ?? '', $q);
        $op = oxide_submit_http('GET', $q['url'] ?? '');
        $res = $op ? Fiber::suspend($op) : ['ok' => false, 'error' => 'rejected'];
        oxide_finish_request($id, 200, ['content-type' => 'application/json'], json_encode($res));
        return;
    }
    oxide_finish_request($id, 200, ['content-type' => 'text/plain'], 'ok');
};
$waiting = [];
while (($e = oxide_poll_event(count($waiting), 64)) !== null) {
    if ($e['type'] !== 'request') {
        $f = $waiting[$e['op_id']] ?? null;
        unset($waiting[$e['op_id']]);
        $f?->resume($e);
        continue;
    }
    $f = new Fiber($h);
    try { $op = $f->start($e['req_id'], $e['request']); if (!$f->isTerminated()) { $waiting[$op] = $f; } } catch (\Throwable $x) { oxide_finish_request($e['req_id'], 500, [], 'err'); }
}
