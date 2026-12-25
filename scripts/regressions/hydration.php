<?php
// Worker used by scripts/verify-regressions.py: exercises Laravel request hydration without Laravel.
namespace Illuminate\Http {
    class Request {
        public $f; public $p; public $s;
        public function __construct($q = [], $p = [], $a = [], $c = [], $f = [], $s = [], $b = null) { $this->f = $f; $this->p = $p; $this->s = $s; }
    }
}
namespace {
    $waiting = []; $n = 0;
    $h = static function (int $id, $r): void {
        $u = $r->s['PATH_INFO'];
        if ($u === '/upload') {
            $t = $r->f['f']['tmp_name'];
            $b = file_exists($t) ? 'yes' : 'no';
            Fiber::suspend(oxide_submit_sleep(1000));
            clearstatcache();
            $o = "before=$b after_suspend=" . (file_exists($t) ? 'yes' : 'no') . " tmp=$t";
        } elseif ($u === '/upload-name') { $o = json_encode([$r->f['f']['name'] ?? null, array_keys($r->p)]);
        } elseif ($u === '/upload-count') { $o = (string) count($r->f);
        } elseif ($u === '/headers') { $o = json_encode(array_filter($r->s, static fn ($k) => str_starts_with($k, 'HTTP_X_'), ARRAY_FILTER_USE_KEY));
        } elseif ($u === '/ip') { $o = $r->s['REMOTE_ADDR'];
        } elseif ($u === '/https') { $o = 'HTTPS=' . ($r->s['HTTPS'] ?? 'off'); }
        else { $o = 'n=' . count($r->p, COUNT_RECURSIVE); }
        oxide_finish_request($id, 200, ['content-type' => 'text/plain'], $o);
    };
    while (($e = oxide_poll_laravel_event($n, 64)) !== null) {
        if ($e['type'] === 'request') { $f = new Fiber($h); $n++; $op = $f->start($e['req_id'], $e['request']); }
        else { $f = $waiting[$e['op_id']]; unset($waiting[$e['op_id']]); $op = $f->resume($e); }
        if ($f->isTerminated()) { $n--; } else { $waiting[$op] = $f; }
    }
}
