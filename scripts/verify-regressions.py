#!/usr/bin/env python3
"""End-to-end regression checks for bugs that were found by reviewing the runtime.

Usage: scripts/verify-regressions.py [image] [test-name-filter]     (default image: oxidephp:php8.4)

Needs Docker and Python 3.9+ (standard library only). Groups run in parallel, one container each.
"""
import gzip, hashlib, json, os, re, shutil, socket, subprocess, sys, tempfile, threading, time, traceback
from concurrent.futures import ThreadPoolExecutor
from email.utils import parsedate_to_datetime

# Optional second argument: only run tests whose name contains it
ONLY = sys.argv[2] if len(sys.argv) > 2 else ""
IMAGE = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("OXIDE_IMAGE", "oxidephp:php8.4")
HERE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "regressions")
TMP = tempfile.mkdtemp(prefix="oxide-reg-", dir=os.environ.get("OXIDE_REG_TMP"))
CSS = b"".join(b".rule-%d { color: red; margin: %dpx }\n" % (i, i) for i in range(400))
RESULTS, LOCK = [], threading.Lock()


def sh(*a, check=True):
    return subprocess.run(a, check=check, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True).stdout.strip()


class App:
    def __init__(self, name, script, env=None, mounts=(), entrypoint=()):
        self.name = f"oxide-reg-{os.getpid()}-{name}"
        cmd = ["docker", "run", "-d", "--name", self.name, "-p", "127.0.0.1::8080", "-p", "127.0.0.1::9090",
               "-v", f"{HERE}/{script}:/app/reg.php:ro"]
        for m in mounts:
            cmd += ["-v", m]
        e = {"OXIDE_SCRIPT": "/app/reg.php", "OXIDE_ADMIN_LISTEN": "0.0.0.0:9090", "OXIDE_HTTP_THREADS": "2", **(env or {})}
        for k, v in e.items():
            cmd += ["-e", f"{k}={v}"]
        if entrypoint:
            cmd += ["--entrypoint", entrypoint[0]]
        for attempt in range(5):
            try:
                sh(*cmd, IMAGE, *entrypoint[1:])
                break
            except subprocess.CalledProcessError as err:
                # Docker can pick a host port that an outgoing connection is using
                if attempt == 4 or "address already in use" not in err.stdout:
                    raise
                self.stop()
        self.port = int(sh("docker", "port", self.name, "8080").rsplit(":", 1)[1])
        self.admin = int(sh("docker", "port", self.name, "9090").rsplit(":", 1)[1])
        for _ in range(100):
            try:
                if self.get("/healthz")[0] == 200:
                    return
            except OSError:
                pass
            time.sleep(0.1)
        raise RuntimeError(f"{self.name} not ready:\n{self.logs()}")

    def logs(self):
        return sh("docker", "logs", self.name, check=False)

    def stop(self):
        sh("docker", "rm", "-f", self.name, check=False)

    def connect(self, timeout=15, port=None):
        s = socket.create_connection(("127.0.0.1", port or self.port), timeout=timeout)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        return s

    def raw(self, data, timeout=15, port=None):
        """Send bytes, read until the server closes."""
        with self.connect(timeout, port) as s:
            s.sendall(data)
            out = b""
            while True:
                b = s.recv(1 << 16)
                if not b:
                    return out
                out += b

    def get(self, path, method="GET", headers=None, body=b"", timeout=15, port=None):
        h = {"Host": "t", "Connection": "close", **(headers or {})}
        if body:
            h["Content-Length"] = str(len(body))
        req = f"{method} {path} HTTP/1.1\r\n" + "".join(f"{k}: {v}\r\n" for k, v in h.items()) + "\r\n"
        r = self.raw(req.encode() + body, timeout, port)
        if b"\r\n\r\n" not in r:
            raise OSError(f"incomplete response: {r[:80]!r}")
        head, b = r.split(b"\r\n\r\n", 1)
        return int(head.split()[1]), head.decode("latin1").lower(), b

    def metric(self, name):
        m = re.search(rf"^{name}(?:{{[^}}]*}})? ([0-9.e+]+)$", self.get("/metrics", port=self.admin)[2].decode(), re.M)
        return float(m.group(1)) if m else None


    def metrics(self):
        """Every sample of /metrics, keyed by name and labels exactly as printed."""
        body = self.get("/metrics", port=self.admin)[2].decode()
        return {k: float(v) for k, v in re.findall(r"^(oxide_\S+) ([0-9.e+]+)$", body, re.M)}


def eq(got, want, what):
    if got != want:
        raise AssertionError(f"{what}: got {got!r}, want {want!r}")


def ok(cond, what):
    if not cond:
        raise AssertionError(what)


def run_group(make_app, tests):
    app = None
    try:
        app = make_app()
    except Exception as e:
        with LOCK:
            RESULTS.append((tests[0].__name__, f"group did not start: {e}"))
        return
    try:
        for t in tests:
            err = None
            try:
                t(app)
            except Exception as e:
                err = f"{type(e).__name__}: {e}" if not isinstance(e, AssertionError) else str(e)
                if os.environ.get("OXIDE_REG_TRACE"):
                    traceback.print_exc()
            with LOCK:
                RESULTS.append((t.__name__, err))
                print(f"{'FAIL' if err else 'ok  '} {t.__name__}" + (f"  -- {err}" if err else ""), flush=True)
    finally:
        if os.environ.get("OXIDE_REG_LOGS"):
            with open(os.path.join(os.environ["OXIDE_REG_LOGS"], f"{app.name.split('-', 3)[3]}.log"), "w") as f:
                f.write(app.logs())
        app.stop()


# --- streaming ----------------------------------------------------------------------------------
def stream_is_delivered_incrementally(a):
    with a.connect() as s:
        t0 = time.time()
        s.sendall(b"GET /stream HTTP/1.1\r\nHost: t\r\n\r\n")
        buf, first = b"", None
        while not buf.endswith(b"0\r\n\r\n"):
            b = s.recv(4096)
            ok(b, "connection closed early")
            buf += b
            if first is None and b"data: 0" in buf:
                first = time.time() - t0
        ok(first is not None and first < 0.9, f"first chunk took {first:.2f}s (stream lasts 2s)")
        eq(buf.count(b"data: "), 5, "chunks")
        # The connection must be reusable afterwards
        s.sendall(b"GET /m HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n")
        ok(b"method=GET" in s.recv(4096), "keep-alive after stream")


def stream_then_pipelined_request(a):
    r = a.raw(b"GET /stream HTTP/1.1\r\nHost: t\r\n\r\nGET /m HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n")
    ok(r.count(b"HTTP/1.1 200") == 2 and r.index(b"0\r\n\r\n") < r.index(b"method=GET"), "pipelined request lost or reordered")


def stream_outlives_request_timeout_while_active(a):
    st, _, b = a.get("/longstream")
    eq((st, b.count(b"data: "), b.endswith(b"0\r\n\r\n")), (200, 6, True), "long active stream")


def stream_has_bounded_memory(a):
    peak, stop = [0.0], threading.Event()

    def sample():
        while not stop.wait(0.05):
            peak[0] = max(peak[0], a.metric("oxide_process_resident_memory_bytes") or 0)
    base = a.metric("oxide_process_resident_memory_bytes")
    th = threading.Thread(target=sample)
    th.start()
    n = 0
    with a.connect() as s:
        s.sendall(b"GET /bigstream HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n")
        time.sleep(1.0)  # slow reader: a runtime without backpressure buffers everything here
        while True:
            b = s.recv(1 << 20)
            if not b:
                break
            n += len(b)
    stop.set()
    th.join()
    ok(n >= 300 << 20, f"received only {n} bytes")
    ok(peak[0] - base < 100e6, f"RSS grew by {(peak[0] - base) / 1e6:.0f} MB for a 300 MB stream")


def stream_notices_client_disconnect(a):
    with a.connect() as s:
        s.sendall(b"GET /gone HTTP/1.1\r\nHost: t\r\n\r\n")
        s.recv(4096)
    for _ in range(60):
        m = re.search(r"GONE accepted=(\d+)", a.logs())
        if m:
            ok(int(m.group(1)) < 20, f"PHP kept streaming to a dead client ({m.group(1)}/40 chunks)")
            return
        time.sleep(0.1)
    raise AssertionError("stream loop never ended")


def broken_stream_is_not_terminated_cleanly(a):
    _, _, b = a.get("/brokenstream")
    ok(b"partial" in b and not b.endswith(b"0\r\n\r\n"), f"failed stream looks complete: {b!r}")


def http10_stream_is_not_chunked(a):
    r = a.raw(b"GET /stream HTTP/1.0\r\nHost: t\r\n\r\n")
    head, b = r.split(b"\r\n\r\n", 1)
    ok(b"chunked" not in head.lower() and b == b"".join(b"data: %d\n\n" % i for i in range(5)), f"bad HTTP/1.0 stream: {r!r}")


# --- HTTP semantics -----------------------------------------------------------------------------
def head_does_not_poison_cache(a):
    a.get("/api/cached/h", "HEAD")
    eq(a.get("/api/cached/h")[2], b"REAL BODY", "GET after HEAD")
    ok("x-oxide-cache: hit" in a.get("/api/cached/h")[1], "GET should still be cached")


def private_responses_are_not_cached_without_a_host(a):
    """HTTP/1.0 needs no Host header, so Authorization or Cookie can be the only header of a request."""
    for h in (b"Authorization: secret", b"Cookie: sid=secret"):
        ok(b"who=" in a.raw(b"GET /api/cached/who HTTP/1.0\r\n" + h + b"\r\n\r\n"), "request with a login")
        got = a.raw(b"GET /api/cached/who HTTP/1.0\r\n\r\n")
        ok(got.endswith(b"who=nobody"), f"{h.decode()}: another visitor got {got[-30:]!r}")


def cached_responses_have_a_current_date(a):
    path = "/api/cached/big"
    a.get(path)
    time.sleep(2.2)
    for enc in ("identity", "gzip", "zstd") * 4:  # several times: each HTTP thread has its own copy
        _, h, _ = a.get(path, headers={"Accept-Encoding": enc})
        ok("x-oxide-cache: hit" in h, f"{enc}: not served from the cache")
        ok(enc == "identity" or f"content-encoding: {enc}" in h, f"{enc}: not compressed")
        age = time.time() - parsedate_to_datetime(re.search(r"date: (.*)", h).group(1).strip()).timestamp()
        ok(age < 2, f"{enc}: Date header is {age:.1f} s old")


def cache_lifetime_is_respected(a):
    for cc, cached in {"max-age=0": False, "max-age=0, must-revalidate": False, "s-maxage=0, max-age=60": False, "max-age=60, s-maxage=0": False,
                       "max-age=-1": False, "max-age=60": True, "max-age=0, s-maxage=60": True, "max-age=99999999999": True,
                       "max-age=" + "9" * 26: True}.items():
        path = "/api/cached/cc/" + cc.replace(" ", "%20")
        a.get(path)
        eq("x-oxide-cache: hit" in a.get(path)[1], cached, f"second request with '{cc}' served from the cache")


def unknown_method_is_501(a):
    eq(a.get("/m", "TRACE")[0], 501, "TRACE status")


def single_date_header(a):
    _, h, _ = a.get("/date")
    eq(h.count("\r\ndate:"), 1, "date headers")


def large_request_headers(a):
    st, _, b = a.get("/hlen", headers={"Cookie": "a=" + "x" * 16000})
    eq((st, b), (200, b"len=16002"), "16 KB cookie")


def request_ids_are_unique(a):
    with ThreadPoolExecutor(16) as ex:
        heads = list(ex.map(lambda _: a.get("/m")[1], range(400)))
    ids = [re.search(r"x-request-id: (\S+)", h).group(1) for h in heads]
    eq(len(set(ids)), 400, "unique request ids")


# --- workers ------------------------------------------------------------------------------------
def idle_workers_are_all_woken(a):
    """Four requests at once on four idle workers: none may wait until another one is done (500 ms)."""
    waits = []
    with ThreadPoolExecutor(4) as ex:
        for _ in range(15):
            before = a.metric("oxide_php_queue_wait_seconds_sum")
            eq([r[0] for r in ex.map(lambda _: a.get("/slow"), range(4))], [200] * 4, "responses")
            time.sleep(0.05)
            waits.append(a.metric("oxide_php_queue_wait_seconds_sum") - before)
    # Measured by the server: this script runs groups in parallel, so its own clock includes delays of the
    # client. The lost-wakeup bug hit about half of the rounds. One or two can be noise on a busy CI machine.
    late = [round(x, 2) for x in waits if x > 0.25]
    ok(len(late) <= 2, f"requests waited for a worker while others were idle in {len(late)}/15 rounds: {late} s")


def php_code_can_report_metrics(a):
    with ThreadPoolExecutor(4) as ex:
        list(ex.map(lambda _: a.get("/metric"), range(40)))
    eq(a.get("/metric-bad")[2], b"0000000", "refused metrics")
    text = a.get("/metrics", port=a.admin)[2].decode()
    for line in ('# TYPE app_orders_total counter', 'app_orders_total{kind="a\\"b\\\\c\\nd"} 60', "# TYPE app_depth gauge",
                 "app_depth 7", 'oxide_events_test_total{n="1"} 40'):
        ok(line + "\n" in text, f"missing {line!r}")
    for i in range(3):  # more labels than allowed: capped, and still served
        a.get("/metric-many")
    ok(text.count("# TYPE app_orders_total") == 1, "one TYPE line per metric")
    many = a.get("/metrics", port=a.admin)[2].decode()
    ok(1900 < many.count("app_many_total{") <= 2000, f"{many.count('app_many_total{')} series after the cap")
    ok("oxide_up 1" in many, "own metrics still there")


def exit_ends_only_the_request(a):
    st, _, b = a.get("/exit")
    eq((st, b), (200, b"bye"), "exit() response")


def sync_oom_is_500_and_recovers(a):
    eq(a.get("/oom")[0], 500, "out of memory")
    for _ in range(12):
        eq(a.get("/m")[0], 200, "after OOM")
    ok(a.metric("oxide_php_workers_active") == 4, "all workers active after OOM")


# --- static files -------------------------------------------------------------------------------
def large_static_file_is_streamed(a):
    want = open(f"{TMP}/public/big.bin", "rb").read()
    base = a.metric("oxide_process_resident_memory_bytes")
    socks = []
    for _ in range(8):  # clients that do not read: must cost nothing
        s = a.connect()
        s.sendall(b"GET /big.bin HTTP/1.1\r\nHost: t\r\n\r\n")
        socks.append(s)
    time.sleep(0.5)
    grew = a.metric("oxide_process_resident_memory_bytes") - base
    for s in socks:
        s.close()
    ok(grew < 60e6, f"8 idle downloads of a 40 MB file cost {grew / 1e6:.0f} MB")
    st, h, b = a.get("/big.bin")
    ok(st == 200 and f"content-length: {len(want)}" in h, "headers")
    eq(hashlib.sha1(b).digest(), hashlib.sha1(want).digest(), "file content")
    st, h, b = a.get("/big.bin", headers={"Range": "bytes=1000001-31000000"})
    ok(st == 206 and b == want[1000001:31000001], f"range: {st}, {len(b)} bytes")
    st, h, b = a.get("/big.bin", "HEAD")
    ok(st == 200 and b == b"" and f"content-length: {len(want)}" in h, "HEAD")
    r = a.raw(b"GET /big.bin HTTP/1.1\r\nHost: t\r\n\r\nGET /m HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n")
    ok(r.endswith(b"method=GET"), "keep-alive after sendfile")


def static_files_are_resolved_safely(a):
    for path in ("/link.css", "/css/app.css"):
        st, h, b = a.get(path)
        ok(st == 200 and b == CSS and "content-type: text/css" in h, f"{path}: {st}")
    for path in ("/outside.txt", "/sibling.txt", "/source.txt", "/env.txt", "/x.php", "/x.PHP", "/.env", "/css", "/a\\b",
                 "/../secret.txt", "/css/../../secret.txt", "/loop"):
        st, h, b = a.get(path)  # must go to PHP, never to the file
        ok(b"SECRET" not in b and "etag:" not in h, f"{path} was served as a file")
    eq(a.get("/old.txt")[2], b"old", "file dated before 1970")
    eq(a.get("/.well-known/token")[2], b"token", ".well-known")


def static_files_ranges_and_encodings(a):
    st, h, b = a.get("/css/app.css", headers={"Range": "bytes=5-104"})
    ok(st == 206 and b == CSS[5:105], f"small range: {st}")
    st, h, b = a.get("/css/app.css", headers={"Accept-Encoding": "gzip"})
    ok("content-encoding: gzip" in h and len(b) < len(CSS) and gzip.decompress(b) == CSS, "gzip")
    st, h, b = a.get("/css/app.css", headers={"Accept-Encoding": "zstd"})
    ok("content-encoding: zstd" in h and b[:4] == b"\x28\xb5\x2f\xfd", "zstd")
    etag = re.search(r"etag: (.*)", a.get("/css/app.css")[1]).group(1).strip()
    eq(a.get("/css/app.css", headers={"If-None-Match": etag})[0], 304, "conditional request")


def numbers_that_do_not_fit_are_harmless(a):
    n = "9" * 26  # an integer overflow used to stop the whole process
    for r in (f"{n}-", f"0-{n}", f"-{n}"):
        st, _, b = a.get("/css/app.css", headers={"Range": f"bytes={r}"})
        ok(st == 200 and b == CSS, f"Range {r}: {st}")
    eq(a.get("/m", headers={"X-Forwarded-For": f"10.0.0.{n}"})[0], 200, "X-Forwarded-For")
    eq(a.get("/m", "POST", {"Content-Length": n})[0], 400, "Content-Length")
    eq(a.get("/healthz")[0], 200, "server is still running")


def unix_socket_works(a):
    cmd = "curl_unix() { php -r '$c=curl_init(\"http://x$argv[1]\");curl_setopt($c,CURLOPT_UNIX_SOCKET_PATH,\"/tmp/oxide.sock\");curl_exec($c);' -- \"$1\"; }; "
    eq(sh("docker", "exec", a.name, "bash", "-c", cmd + "curl_unix /m"), "method=GET", "request over the Unix socket")
    eq(sh("docker", "exec", a.name, "stat", "-c", "%a %F", "/tmp/oxide.sock"), "666 socket", "socket mode")
    # A restart finds the old socket file: it must be replaced
    sh("docker", "kill", a.name)
    sh("docker", "start", a.name)
    for _ in range(50):
        out = sh("docker", "exec", a.name, "bash", "-c", cmd + "curl_unix /m", check=False)
        if out == "method=GET":
            break
        time.sleep(0.1)
    eq(out, "method=GET", "after an unclean restart")


# --- fiber workers ------------------------------------------------------------------------------
def fiber_oom_does_not_kill_the_pool(a):
    for _ in range(6):
        eq(a.get("/oom")[0], 500, "fiber OOM")
    eq(a.get("/x")[2], b"ok", "after OOM")


def fiber_infinite_loop_times_out(a):
    t0 = time.time()
    eq(a.get("/spin")[0], 504, "spinning fiber")
    ok(time.time() - t0 < 5, "504 came too late")
    time.sleep(1)
    for _ in range(6):
        eq(a.get("/x", timeout=3)[2], b"ok", "after spin")


def async_http_rejects_non_http_protocols(a):
    st, _, b = a.get("/http?url=file:///etc/passwd")
    eq(st, 200, "http probe status")
    res = json.loads(b)
    eq(res.get("ok"), False, "file:// must fail")
    ok("root:" not in b.decode("latin1"), "file:// leaked /etc/passwd")
    ok("protocol" in res.get("error", "").lower(), f"unexpected error: {res!r}")


def health_reports_dead_workers_and_recovery(a):
    a.get("/die")
    a.get("/die")
    st = None
    for _ in range(100):
        st = a.get("/healthz")[0]
        if st == 503:
            break
        time.sleep(0.1)
    eq(st, 503, "healthz with no live workers")
    eq(a.get("/healthz", port=a.admin)[0], 503, "admin healthz with no live workers")
    sh("docker", "exec", a.name, "rm", "/tmp/oxide-boot-broken")
    for _ in range(150):
        if a.get("/healthz")[0] == 200:
            break
        time.sleep(0.1)
    eq((a.get("/healthz")[0], a.get("/x")[2]), (200, b"ok"), "recovery")


# --- request hydration --------------------------------------------------------------------------
def upload_survives_concurrent_fiber(a):
    body = (b"--B\r\nContent-Disposition: form-data; name=\"f\"; filename=\"a.txt\"\r\n"
            b"Content-Type: text/plain\r\n\r\nhello\r\n--B--\r\n")
    out = []
    th = threading.Thread(target=lambda: out.append(
        a.get("/upload", "POST", {"Content-Type": "multipart/form-data; boundary=B"}, body)[2]))
    th.start()
    time.sleep(0.3)
    for _ in range(4):
        a.get("/https")
    th.join()
    ok(b"before=yes after_suspend=yes" in out[0], f"upload deleted early: {out[0]!r}")
    a.get("/https")
    tmp = out[0].decode().split("tmp=")[1]
    ok("No such file" in sh("docker", "exec", a.name, "ls", tmp, check=False), "upload temp file leaked")


def upload_names_are_kept(a):
    long = "a" * 600 + ".txt"
    for sent, want in {"a.txt": "a.txt", "report; final.txt": "report; final.txt", 'a\\"b.txt': 'a"b.txt', long: long}.items():
        body = f'--B\r\nContent-Disposition: form-data; name="f"; filename="{sent}"\r\n\r\nhello\r\n--B--\r\n'.encode()
        got = a.get("/upload-name", "POST", {"Content-Type": "multipart/form-data; boundary=B"}, body)[2]
        eq(json.loads(got), [want, []], f"upload named {sent[:20]}")


def upload_over_limit_does_not_leak_tmp_files(a):
    parts = [
        f'--B\r\nContent-Disposition: form-data; name="f{i}"; filename="f{i}.txt"\r\n'
        f'Content-Type: text/plain\r\n\r\nhello-{i}\r\n'.encode()
        for i in range(70)
    ]
    body = b"".join(parts) + b"--B--\r\n"
    st, _, b = a.get("/upload-count", "POST", {"Content-Type": "multipart/form-data; boundary=B"}, body)
    eq((st, b), (200, b"64"), "uploads capped at 64")
    a.get("/https")
    leftover = sh("docker", "exec", a.name, "sh", "-c", "ls /tmp/oxide-upload-* 2>/dev/null | wc -l")
    eq(leftover.strip(), "0", "orphaned /tmp/oxide-upload-* files")


def underscore_headers_cannot_replace_others(a):
    h = {"X-Real-IP": "real", "X_Real_IP": "fake", "X_Forwarded_For": "fake", "X_Api_Key": "kept"}
    got = json.loads(a.get("/headers", headers=h)[2])
    del got["HTTP_X_REQUEST_ID"]  # added by the runtime
    eq(got, {"HTTP_X_REAL_IP": "real", "HTTP_X_API_KEY": "kept"}, "headers seen by PHP")


def forwarded_proto_needs_trusted_proxy(a):
    eq(a.get("/https", headers={"X-Forwarded-Proto": "https"})[2], b"HTTPS=off", "untrusted X-Forwarded-Proto")


def forwarded_proto_from_trusted_proxy(a):
    eq(a.get("/https", headers={"X-Forwarded-Proto": "https"})[2], b"HTTPS=on", "trusted X-Forwarded-Proto")


def client_ip_comes_from_every_forwarded_for_line(a):
    """A proxy may add its own X-Forwarded-For line below the one that the client sent."""
    for lines, want in ((["203.0.113.9"], "203.0.113.9"), (["6.6.6.6", "203.0.113.9"], "203.0.113.9"), (["6.6.6.6, 203.0.113.9"], "203.0.113.9"),
                        (["6.6.6.6", "203.0.113.9, 10.0.0.5"], "203.0.113.9"), (["6.6.6.6", "203.0.113.9", "10.0.0.5"], "203.0.113.9"), (["", "203.0.113.9"], "203.0.113.9")):
        req = "GET /ip HTTP/1.1\r\nHost: t\r\nConnection: close\r\n" + "".join(f"X-Forwarded-For: {v}\r\nX-Other: 1\r\n" for v in lines) + "\r\n"
        eq(a.raw(req.encode()).split(b"\r\n\r\n", 1)[1].decode(), want, f"client IP for {lines}")


def input_vars_are_limited(a):
    body = "&".join(f"a[{i << 17}]=" for i in range(65536)).encode()
    t0 = time.time()
    st, _, b = a.get("/post", "POST", {"Content-Type": "application/x-www-form-urlencoded"}, body)
    ok(time.time() - t0 < 1, f"colliding keys took {time.time() - t0:.2f}s")
    eq((st, int(b[2:]) <= 1001), (200, True), "max_input_vars")


def php_timer_does_not_outlive_request(a):
    """One worker, OXIDE_MAX_REQUESTS=3: neither a recycle nor set_time_limit() may kill a later request."""
    for path in ["/m", "/m", "/m", "/m", "/limit"]:
        eq(a.get(path)[0], 200, path)
    end = time.time() + 5
    while time.time() < end:
        eq(a.get("/slow")[2], b"slow", "request after a recycle / set_time_limit()")


def zero_disables_request_timeout(a):
    eq(a.get("/slower")[2:], (b"slower",), "OXIDE_REQUEST_TIMEOUT=0")


def chaos_leaks_nothing(a):
    """Clients that abort, stall, pipeline or half-close at random must not leak jobs, connections or fds."""
    import random

    def fds():
        return int(sh("docker", "exec", a.name, "sh", "-c", "ls /proc/1/fd | wc -l"))
    reqs = [b"GET /m HTTP/1.1\r\nHost: t\r\n\r\n", b"GET /stream HTTP/1.1\r\nHost: t\r\n\r\n",
            b"GET /bigstream HTTP/1.1\r\nHost: t\r\n\r\n", b"GET /big.bin HTTP/1.1\r\nHost: t\r\n\r\n",
            b"GET /brokenstream HTTP/1.1\r\nHost: t\r\n\r\n", b"GET /bigstream HTTP/1.0\r\n\r\n",
            b"POST /m HTTP/1.1\r\nHost: t\r\nContent-Length: 9000\r\n\r\nshort", b"GET /exit HTTP/1.1\r\nHost: t\r\n\r\n",
            b"GET /slow HTTP/1.1\r\nHost: t\r\n\r\n", b"garbage\r\n\r\n"]
    a.get("/m")
    before, end = fds(), time.time() + 12

    def client(seed):
        rnd = random.Random(seed)
        while time.time() < end:
            try:
                with a.connect(timeout=0.5) as s:
                    if rnd.random() < 0.5:  # close with RST instead of FIN
                        s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b"\x01\0\0\0\0\0\0\0")
                    for _ in range(rnd.randint(1, 4)):
                        s.sendall(b"".join(rnd.choice(reqs) for _ in range(rnd.randint(1, 3))))
                        for _ in range(rnd.randint(0, 20)):
                            if not s.recv(1 << 16):
                                break
                        time.sleep(rnd.random() * 0.05)
                    if rnd.random() < 0.2:
                        s.shutdown(socket.SHUT_WR)
            except OSError:
                pass
    with ThreadPoolExecutor(24) as ex:
        list(ex.map(client, range(24)))
    # Up to 256 requests are still queued here and run although their clients are gone: about 22 s of work
    give_up = time.time() + 60
    while time.time() < give_up:
        busy = (a.metric("oxide_in_flight_requests"), a.metric("oxide_active_connections"), fds() - before)
        if busy[0] == 0 and busy[1] <= 1 and busy[2] <= 2:
            break
        time.sleep(0.2)
    ok(busy[0] == 0 and busy[1] <= 1 and busy[2] <= 2, f"leaked (jobs, connections, fds) = {busy}")
    eq(a.metric("oxide_php_workers_active"), 4.0, "active workers")
    for _ in range(20):
        eq(a.get("/m")[2], b"method=GET", "after chaos")


# --- telemetry ----------------------------------------------------------------------------------
def delta(a, action, settle=0.0):
    """Metrics that changed while `action` ran (gauges and byte counts left out)."""
    before = a.metrics()
    action()
    time.sleep(settle)
    after = a.metrics()
    skip = ("bytes", "active_connections", "in_flight", "_sum", "_bucket", "gc_runs", "workers_busy", "queue_depth")
    return {k[6:]: after[k] - before[k] for k in after if after[k] != before[k] and not any(x in k for x in skip)}


def access_lines(a, path):
    return [json.loads(x) for x in a.logs().splitlines() if '"http_access"' in x and f'"path":"{path}"' in x]


def responses(cls, n=1):
    return {"requests_total": n, f'http_responses_total{{status_class="{cls}"}}': n}


PHP_RAN = {"php_requests_total": 1, "php_queue_wait_seconds_count": 1, "php_execution_seconds_count": 1}
PHP_OK = {**PHP_RAN, 'request_duration_seconds_count{source="php"}': 1}


def every_request_has_one_response(a):
    eq(delta(a, lambda: [a.get("/healthz"), a.get("/up", "HEAD")]), responses("2xx", 2), "health checks")
    eq(delta(a, lambda: a.get("/m")), {**responses("2xx"), **PHP_OK}, "PHP response")
    for what, reason, send in [
        ("501", "unsupported", lambda: a.get("/m", "TRACE")),
        ("431", "headers_too_large", lambda: a.get("/m", headers={"X-Big": "a" * 40000})),
        ("413", "body_too_large", lambda: a.raw(b"POST /m HTTP/1.1\r\nHost: t\r\nContent-Length: 99999999\r\n\r\n")),
        ("400", "bad_request", lambda: a.raw(b"garbage\r\n\r\n")),
    ]:
        want = {**responses("5xx" if what == "501" else "4xx"), f'rejected_requests_total{{reason="{reason}"}}': 1}
        if what == "413":
            want["rejected_body_too_large_total"] = 1
        eq(delta(a, send), want, what)


def app_504_is_not_a_runtime_timeout(a):
    eq(delta(a, lambda: a.get("/app504")), {**responses("5xx"), **PHP_OK}, "504 sent by the app")


def runtime_timeouts_are_counted(a):
    d = delta(a, lambda: eq(a.get("/spin")[0], 504, "endless loop"), settle=0.5)
    eq((d.get("timed_out_requests_total"), d.get("php_errors_total")), (1, None), "timeout by PHP's watchdog")
    before = a.metrics()
    eq(a.get("/blocked")[0], 504, "blocked in a system call")
    after = a.metrics()
    time.sleep(3)  # the worker comes back late: that must not count the request again
    late = a.metrics()
    for k in ("oxide_timed_out_requests_total", 'oxide_request_duration_seconds_count{source="php"}', 'oxide_http_responses_total{status_class="5xx"}'):
        eq((after[k] - before[k], late[k] - after[k]), (1, 0), k)
    eq([x["status"] for x in access_lines(a, "/blocked")], [504], "access log")


def uncaught_errors_are_counted(a):
    eq(delta(a, lambda: a.get("/throw")), {**responses("5xx"), **PHP_OK, "php_errors_total": 1}, "uncaught exception")
    eq(delta(a, lambda: a.get("/oom"), settle=0.5).get("php_errors_total"), 1, "fatal error")
    ok("php_errors_total" not in delta(a, lambda: a.get("/exit")), "exit() is not an error")


def fiber_fatal_is_one_php_error(a):
    eq(delta(a, lambda: a.get("/oom"), settle=0.5).get("php_errors_total"), 1, "fatal error in a Fiber")


def client_aborts_are_counted(a):
    def hang_up(path, wait):
        with a.connect() as s:
            s.sendall(f"GET {path} HTTP/1.1\r\nHost: t\r\n\r\n".encode())
            time.sleep(wait)
    d = delta(a, lambda: hang_up("/slow", 0.1), settle=0.8)
    eq(d, {"requests_total": 1, 'client_aborts_total{phase="waiting"}': 1, **PHP_RAN}, "gone before the response")
    eq([x["status"] for x in access_lines(a, "/slow")][-1:], [499], "access log")
    d = delta(a, lambda: hang_up("/gone", 0.3), settle=0.8)
    eq((d.get('client_aborts_total{phase="streaming"}'), d.get('http_responses_total{status_class="2xx"}')), (1, 1), "gone mid-stream")
    ok(not any("aborts" in k for k in delta(a, lambda: a.get("/stream"))), "a complete stream is not an abort")


def cache_and_static_are_logged(a):
    a.get("/api/cached/h")
    before = a.metrics()
    a.get("/api/cached/h", headers={"X-Request-Id": "hit-1"})
    a.get("/css/app.css", "HEAD", headers={"X-Request-Id": "static-1"})
    after = a.metrics()
    for source, count in ("php", 0), ("cache", 1), ("static", 1):
        k = f'oxide_request_duration_seconds_count{{source="{source}"}}'
        eq(after[k] - before[k], count, k)
    ok(after['oxide_request_duration_seconds_sum{source="static"}'] < 0.5, "time of a static file")
    hit, static = access_lines(a, "/api/cached/h")[-1], access_lines(a, "/css/app.css")[-1]
    eq((hit["method"], hit["status"], hit["request_id"]), ("GET", 200, "hit-1"), "cache hit")
    eq((static["method"], static["status"], static["request_id"]), ("HEAD", 200, "static-1"), "static file")


def overload_is_visible(a):
    def burst():
        with ThreadPoolExecutor(8) as ex:
            codes = list(ex.map(lambda _: a.get("/slow")[0], range(8)))
        eq((codes.count(200), codes.count(503)), (2, 6), "queue of 2")
    d = delta(a, burst, settle=1.5)
    eq((d["requests_total"], d['rejected_requests_total{reason="overloaded"}'], d['http_responses_total{status_class="5xx"}']), (8, 6, 6), "counters")
    logs = [json.loads(x) for x in a.logs().splitlines() if x.startswith("{")]
    eq(sum(x["rejected"] for x in logs if x["event"] == "overloaded"), 6, "summary log")
    eq(sum(x["event"] == "http_access" for x in logs), 0, "no line per rejected request at the default level")


def queue_wait_is_separate_from_execution(a):
    """One worker, three requests of 0.5 s at once: they wait 0 + 0.5 + 1 s and run 0.5 s each."""
    before = a.metrics()
    with ThreadPoolExecutor(3) as ex:
        jobs = [ex.submit(a.get, "/slow") for _ in range(3)]
        time.sleep(0.25)
        busy = a.metrics()
        eq([j.result()[0] for j in jobs], [200] * 3, "responses")
    eq((busy["oxide_php_workers_busy"], busy["oxide_php_queue_depth"]), (1, 2), "busy workers and queue depth")
    time.sleep(0.1)
    after = a.metrics()
    eq((after["oxide_php_workers_busy"], after["oxide_php_queue_depth"]), (0, 0), "idle again")
    wait, run = (after[k] - before[k] for k in ("oxide_php_queue_wait_seconds_sum", "oxide_php_execution_seconds_sum"))
    ok(1.3 < wait < 1.9 and 1.45 < run < 1.9, f"waited {wait:.2f} s, ran {run:.2f} s")


def fiber_workers_report_time_and_busy(a):
    d = delta(a, lambda: [a.get("/x") for _ in range(5)], settle=0.1)
    eq((d["php_queue_wait_seconds_count"], d["php_execution_seconds_count"]), (5, 5), "observations")
    eq(a.metric("oxide_php_workers_busy"), 0, "idle workers")


def log_lines(a):
    """Every line of the log, each of which must be a JSON object with a timestamp and a level."""
    time.sleep(0.2)
    out = []
    for raw in a.logs().splitlines():
        x = json.loads(raw)
        ok(re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z", x["timestamp"]), f"timestamp in {raw[:200]}")
        ok(x["level"] in ("INFO", "WARN", "ERROR"), f"level in {raw[:200]}")
        out.append(x)
    return out


TRACE = "0af7651916cd43dd8448eb211c80319c"


def every_log_line_is_json(a):
    a.get("/logs", headers={"X-Request-Id": "log-1", "Traceparent": f"00-{TRACE}-b7ad6b7169203331-01"})
    a.get("/throw", headers={"X-Request-Id": "log-2", "Traceparent": "00-" + "0" * 32 + "-b7ad6b7169203331-01"})
    lines = log_lines(a)
    ok(lines[0]["event"] == "runtime" and "OxidePHP ready" in lines[0]["message"], "startup line")
    mine = [x for x in lines if x.get("request_id") == "log-1"]
    eq([(x["event"], x["level"]) for x in mine if x["event"] == "php"],
       [("php", "INFO"), ("php", "WARN"), ("php", "INFO"), ("php", "INFO")], "levels")
    eq({x["trace_id"] for x in mine}, {TRACE}, "trace IDs of PHP and access lines")
    eq({x["worker"] for x in mine if x["event"] == "php"}, {0}, "worker")
    php = [x for x in mine if x["event"] == "php"]
    eq(php[0]["message"], 'line one\nline "two"\t\x01 bad:\ufffd ok:é', "escaping")
    ok("careful" in php[1]["message"], "warning")
    ok(php[2].get("truncated") and set(php[2]["message"]) == {"é"} and len(php[2]["message"]) == 7500, "long message")
    eq(php[3]["message"], "after the response", "line logged after the response")
    failed = [x for x in lines if x.get("request_id") == "log-2"]
    eq(sorted((x["event"], x["level"]) for x in failed), [("http_access", "ERROR"), ("php", "ERROR")], "uncaught exception")
    ok("Uncaught RuntimeException: uncaught" in next(x for x in failed if x["event"] == "php")["message"], "exception message")
    ok(all("trace_id" not in x for x in failed), "an invalid traceparent is ignored")


def php_sees_the_request_id(a):
    eq(a.get("/rid", headers={"X-Request-Id": "mine-1"})[2], b"mine-1", "valid client ID")
    for sent in ({}, {"X-Request-Id": "not valid!"}, {f"X-Fill-{i}": "x" for i in range(30)}, {f"X-Fill-{i}": "x" for i in range(60)}):
        _, head, body = a.get("/rid", headers=sent)
        want = re.search(r"x-request-id: (\S+)", head).group(1)
        eq(body.decode(), want, f"generated ID with {len(sent)} extra headers")


def fiber_logs_keep_their_request(a):
    """Eight Fibers on one worker, resumed in the opposite order of their start."""
    def go(tag, ms):
        return a.get(f"/sleep?tag={tag}&ms={ms}", headers={"X-Request-Id": f"id-{tag}"})[0]
    with ThreadPoolExecutor(8) as ex:
        eq(list(ex.map(lambda i: go(f"t{i}", 400 - 40 * i), range(8))), [200] * 8, "responses")
    woke = {x["message"]: x.get("request_id") for x in log_lines(a) if x["event"] == "php"}
    eq(woke, {f"woke t{i}": f"id-t{i}" for i in range(8)}, "request of each line")


def stuck_log_reader_does_not_block(a):
    t0 = time.time()
    for _ in range(3):
        eq(a.get("/flood")[0], 200, "request that logs 2 MB")
    for _ in range(50):
        eq(a.get("/m")[0], 200, "later request")
    ok(time.time() - t0 < 5, f"took {time.time() - t0:.1f} s")
    dropped = a.metric("oxide_log_lines_dropped_total")
    ok(350 < dropped < 600, f"dropped {dropped} of 600 lines")
    t0 = time.time()
    sh("docker", "stop", "-t", "20", a.name)
    ok(time.time() - t0 < 8, f"shutdown took {time.time() - t0:.1f} s")
    eq(sh("docker", "inspect", "-f", "{{.State.ExitCode}}", a.name), "0", "exit code")


def refused_connections_are_counted(a):
    socks = [a.connect() for _ in range(300)]  # the limit is at least 256 per HTTP thread
    end = time.time() + 10  # on a busy machine the connections reach the runtime late
    while a.metric("oxide_rejected_connections_total") < 40 and time.time() < end:
        time.sleep(0.1)
    time.sleep(0.5)
    refused = a.metric("oxide_rejected_connections_total")
    for s in socks:
        s.close()
    ok(40 <= refused <= 48, f"refused: {refused}")


def admin_bind_failure_is_reported(a):
    ok("Failed to bind the admin listener on port 8080" in a.logs(), "no message about the admin port")


def make_public_tree():
    pub = f"{TMP}/public"
    os.makedirs(f"{pub}/css")
    os.makedirs(f"{pub}/.well-known")
    files = {"css/app.css": CSS, "x.php": b"SECRET", "x.PHP": b"SECRET", ".env": b"SECRET", "../secret.txt": b"SECRET",
             "../public2": b"SECRET", "old.txt": b"old", ".well-known/token": b"token"}
    for name, data in files.items():
        with open(f"{pub}/{name}", "wb") as f:
            f.write(data)
    os.utime(f"{pub}/old.txt", (-86400, -86400))
    for name, target in {"link.css": "css/app.css", "outside.txt": "../secret.txt", "sibling.txt": "../public2",
                         "source.txt": "x.php", "env.txt": ".env", "loop": "loop"}.items():
        os.symlink(target, f"{pub}/{name}")


def main():
    os.makedirs(f"{TMP}/public")
    with open(f"{TMP}/public/big.bin", "wb") as f:
        f.write(os.urandom(1 << 20) * 40)
    make_public_tree()
    subprocess.run(["chmod", "-R", "a+rX", TMP], check=True)
    pub = (f"{TMP}:/var/www:ro",)
    sync = {"OXIDE_WORKERS": "4", "OXIDE_REQUEST_TIMEOUT": "3"}
    tel = {"OXIDE_WORKERS": "1", "OXIDE_HTTP_THREADS": "1", "OXIDE_REQUEST_TIMEOUT": "2", "OXIDE_MAX_CONNECTIONS": "256",
           "OXIDE_ACCESS_LOG": "all", "OXIDE_LOG_FORMAT": "json"}
    fiber = {"OXIDE_WORKERS": "2", "OXIDE_REQUEST_TIMEOUT": "2"}
    groups = [
        (lambda: App("stream", "sync.php", sync),
         [stream_is_delivered_incrementally, stream_then_pipelined_request, stream_outlives_request_timeout_while_active,
          stream_notices_client_disconnect, broken_stream_is_not_terminated_cleanly, http10_stream_is_not_chunked]),
        (lambda: App("http", "sync.php", sync),
         [head_does_not_poison_cache, private_responses_are_not_cached_without_a_host, cached_responses_have_a_current_date, cache_lifetime_is_respected, unknown_method_is_501, single_date_header, large_request_headers,
          request_ids_are_unique, idle_workers_are_all_woken, php_code_can_report_metrics, exit_ends_only_the_request, sync_oom_is_500_and_recovers]),
        (lambda: App("memory", "sync.php", {**sync, "OXIDE_PUBLIC_DIR": "/var/www/public"}, pub),
         [large_static_file_is_streamed, stream_has_bounded_memory]),
        (lambda: App("static", "sync.php", {**sync, "OXIDE_PUBLIC_DIR": "/var/www/public", "OXIDE_TRUSTED_PROXIES": "private",
                                           "OXIDE_ACCESS_LOG": "all"}, pub),
         [static_files_are_resolved_safely, static_files_ranges_and_encodings, numbers_that_do_not_fit_are_harmless]),
        (lambda: App("unix", "sync.php", {**sync, "OXIDE_UNIX_SOCKET": "/tmp/oxide.sock"}), [unix_socket_works]),
        (lambda: App("chaos", "sync.php", {**sync, "OXIDE_PUBLIC_DIR": "/var/www/public"}, pub), [chaos_leaks_nothing]),
        (lambda: App("fiber", "fiber.php", fiber),
         [fiber_oom_does_not_kill_the_pool, fiber_infinite_loop_times_out, async_http_rejects_non_http_protocols, health_reports_dead_workers_and_recovery]),
        (lambda: App("hyd", "hydration.php", {"OXIDE_WORKERS": "1"}),
         [upload_survives_concurrent_fiber, upload_names_are_kept, upload_over_limit_does_not_leak_tmp_files, underscore_headers_cannot_replace_others, forwarded_proto_needs_trusted_proxy, input_vars_are_limited]),
        (lambda: App("trusted", "hydration.php", {"OXIDE_WORKERS": "1", "OXIDE_TRUSTED_PROXIES": "*"}),
         [forwarded_proto_from_trusted_proxy]),
        (lambda: App("proxied", "hydration.php", {"OXIDE_WORKERS": "1", "OXIDE_TRUSTED_PROXIES": "private"}),
         [client_ip_comes_from_every_forwarded_for_line]),
        (lambda: App("timer", "sync.php", {"OXIDE_WORKERS": "1", "OXIDE_REQUEST_TIMEOUT": "3", "OXIDE_MAX_REQUESTS": "3"}),
         [php_timer_does_not_outlive_request]),
        (lambda: App("timer2", "sync.php", {"OXIDE_WORKERS": "1", "OXIDE_REQUEST_TIMEOUT": "30"}),
         [php_timer_does_not_outlive_request]),
        (lambda: App("notimeout", "sync.php", {"OXIDE_WORKERS": "1", "OXIDE_REQUEST_TIMEOUT": "0"}),
         [zero_disables_request_timeout]),
        (lambda: App("telemetry", "sync.php", {**tel, "OXIDE_PUBLIC_DIR": "/var/www/public"}, pub),
         [every_request_has_one_response, queue_wait_is_separate_from_execution, app_504_is_not_a_runtime_timeout, uncaught_errors_are_counted, client_aborts_are_counted,
          cache_and_static_are_logged, refused_connections_are_counted, runtime_timeouts_are_counted]),
        (lambda: App("overload", "sync.php", {**tel, "OXIDE_ACCESS_LOG": "errors", "OXIDE_MAX_QUEUE": "2"}), [overload_is_visible]),
        (lambda: App("fibererr", "fiber.php", fiber), [fiber_workers_report_time_and_busy, fiber_fatal_is_one_php_error]),
        (lambda: App("logs", "sync.php", tel), [every_log_line_is_json, php_sees_the_request_id]),
        (lambda: App("fiberlogs", "fiber.php", tel), [fiber_logs_keep_their_request]),
        # A log pipe that stays open but is never read
        (lambda: App("stucklog", "sync.php", {**tel, "OXIDE_ACCESS_LOG": "errors"}, (), (
            "sh", "-c", "mkfifo /tmp/log; sleep 1000 <>/tmp/log & while [ ! -p /tmp/log ]; do sleep 0.1; done; exec oxidephp 2>/tmp/log")),
         [stuck_log_reader_does_not_block]),
        (lambda: App("adminbind", "sync.php", {"OXIDE_ADMIN_LISTEN": "0.0.0.0:8080", "OXIDE_HTTP_THREADS": "1"}), [admin_bind_failure_is_reported]),
    ]
    groups = [(mk, sel) for mk, tests in groups if (sel := [t for t in tests if ONLY in t.__name__])]
    try:
        with ThreadPoolExecutor(4) as ex:
            list(ex.map(lambda g: run_group(*g), groups))
    finally:
        shutil.rmtree(TMP, ignore_errors=True)
    failed = [n for n, e in RESULTS if e]
    print(f"\n{IMAGE}: {len(RESULTS) - len(failed)} passed, {len(failed)} failed" + (f": {', '.join(failed)}" if failed else ""))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
