<?php
// Worker used by scripts/verify-regressions.py: minimal Fiber loop, same shape as the shipped async workers.
if (is_file('/tmp/oxide-boot-broken')) { throw new RuntimeException('boot broken on purpose'); }
$h = static function (int $id, array $r): void {
    if ($r['path'] === '/oom') { $a = []; while (true) { $a[] = str_repeat('x', 1 << 20); } }
    if ($r['path'] === '/spin') { while (true) {} }
    if ($r['path'] === '/die') { touch('/tmp/oxide-boot-broken'); $a = []; while (true) { $a[] = str_repeat('x', 1 << 20); } }
    oxide_finish_request($id, 200, ['content-type' => 'text/plain'], 'ok');
};
while (($e = oxide_poll_event(0, 64)) !== null) {
    if ($e['type'] !== 'request') { continue; }
    $f = new Fiber($h);
    try { $f->start($e['req_id'], $e['request']); } catch (\Throwable $x) { oxide_finish_request($e['req_id'], 500, [], 'err'); }
}
