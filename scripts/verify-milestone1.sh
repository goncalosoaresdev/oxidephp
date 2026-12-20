#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PHP_VERSION="${PHP_VERSION:-8.4}"
ENABLE_PGO="${ENABLE_PGO:-1}"
SKIP_BUILD="${SKIP_BUILD:-0}"
IMG="rust-php-runtime:php${PHP_VERSION}"
NET_NAME="runtime-m1-verify-net"
CURL_IMAGE="${CURL_IMAGE:-curlimages/curl:8.11.1}"
TMP_DIR="$(mktemp -d)"

cleanup() {
    docker rm -f m1-app m1-expose m1-broken >/dev/null 2>&1 || true
    docker network rm "${NET_NAME}" >/dev/null 2>&1 || true
    rm -rf "${TMP_DIR}"
}
trap cleanup EXIT

curl_net() {
    docker run --rm --network "${NET_NAME}" "${CURL_IMAGE}" -sS "$@"
}

assert_eq() {
    local actual="$1"
    local expected="$2"
    local label="$3"
    if [ "${actual}" != "${expected}" ]; then
        echo "FAIL [${label}]: expected '${expected}', got '${actual}'"
        return 1
    fi
    echo "  PASS: ${label}"
}

assert_contains() {
    local haystack="$1"
    local needle="$2"
    local label="$3"
    if [[ "${haystack}" != *"${needle}"* ]]; then
        echo "FAIL [${label}]: expected '${needle}' in:"
        echo "${haystack}"
        return 1
    fi
    echo "  PASS: ${label}"
}

assert_not_contains() {
    local haystack="$1"
    local needle="$2"
    local label="$3"
    if [[ "${haystack}" == *"${needle}"* ]]; then
        echo "FAIL [${label}]: did NOT expect '${needle}' in:"
        echo "${haystack}"
        return 1
    fi
    echo "  PASS: ${label}"
}

if [ "${SKIP_BUILD}" != "1" ]; then
    echo "=== 1. Running Rust unit tests (cargo test --workspace) against PHP ${PHP_VERSION} ==="
    docker build \
        -f "${ROOT_DIR}/docker/Dockerfile.runtime" \
        --build-arg "PHP_VERSION=${PHP_VERSION}" \
        --build-arg "ENABLE_PGO=${ENABLE_PGO}" \
        --target test \
        "${ROOT_DIR}"

    echo ""
    echo "=== 2. Building hardened runtime image (${IMG}) ==="
    docker build \
        -f "${ROOT_DIR}/docker/Dockerfile.runtime" \
        --build-arg "PHP_VERSION=${PHP_VERSION}" \
        --build-arg "ENABLE_PGO=${ENABLE_PGO}" \
        -t "${IMG}" \
        "${ROOT_DIR}"
else
    echo "=== 1-2. Skipping Docker build (SKIP_BUILD=1, using existing ${IMG}) ==="
fi

docker rm -f m1-app m1-expose m1-broken >/dev/null 2>&1 || true
docker network rm "${NET_NAME}" >/dev/null 2>&1 || true
docker network create "${NET_NAME}" >/dev/null

# Prepare test worker script & static public directory
mkdir -p "${TMP_DIR}/public/.well-known"
printf 'TOP_SECRET_OUTSIDE' > "${TMP_DIR}/outside_secret.txt"
printf 'APP_KEY=supersecret' > "${TMP_DIR}/public/.env"
printf '<?php echo "RAW_PHP_LEAK";' > "${TMP_DIR}/public/index.php"
printf 'hello static world' > "${TMP_DIR}/public/hello.txt"
printf 'acme-challenge-ok' > "${TMP_DIR}/public/.well-known/acme"
ln -s ../outside_secret.txt "${TMP_DIR}/public/escape.txt"
dd if=/dev/zero of="${TMP_DIR}/public/big.bin" bs=1024 count=512 2>/dev/null

cat <<'EOF' > "${TMP_DIR}/m1-worker.php"
<?php
declare(strict_types=1);

$hits = 0;

$handler = static function (array $req) use (&$hits): array {
    $hits++;
    $path = $req['path'];
    $host = $req['headers']['host'] ?? 'none';

    if ($path === '/api/cached/echo') {
        return [
            'status' => 200,
            'headers' => [
                'content-type' => 'application/json',
                'cache-control' => 'public, max-age=60',
            ],
            'body' => json_encode(['host' => $host, 'hits' => $hits]),
        ];
    }

    if ($path === '/api/cached/set-cookie') {
        return [
            'status' => 200,
            'headers' => [
                'content-type' => 'application/json',
                'cache-control' => 'public, max-age=60',
                'set-cookie' => 'session_id=user_' . $hits . '; HttpOnly',
            ],
            'body' => json_encode(['hits' => $hits]),
        ];
    }

    if ($path === '/api/cached/vary-origin') {
        return [
            'status' => 200,
            'headers' => [
                'content-type' => 'application/json',
                'cache-control' => 'public, max-age=60',
                'vary' => 'Origin',
            ],
            'body' => json_encode(['hits' => $hits]),
        ];
    }

    if ($path === '/api/echo-body') {
        return [
            'status' => 200,
            'headers' => ['content-type' => 'application/json'],
            'body' => json_encode(['len' => strlen($req['body'])]),
        ];
    }

    if ($path === '/api/large') {
        return [
            'status' => 200,
            'headers' => ['content-type' => 'application/json'],
            'body' => json_encode(['pad' => str_repeat('abcdef0123456789', 64)]),
        ];
    }

    if ($path === '/api/throw') {
        throw new \RuntimeException('DB_PASSWORD_LEAK_123');
    }

    if ($path === '/api/hang') {
        while (true) {
            usleep(50000);
        }
    }

    if ($path === '/api/slow') {
        usleep(1200000);
        return [
            'status' => 200,
            'headers' => ['content-type' => 'application/json'],
            'body' => '{"drained":true}',
        ];
    }

    return [
        'status' => 404,
        'headers' => ['content-type' => 'application/json'],
        'body' => '{"error":"not_found"}',
    ];
};

while (runtime_handle_request($handler)) {
}
EOF

cat <<'EOF' > "${TMP_DIR}/broken-worker.php"
<?php
// Syntax / fatal boot error before entering runtime_handle_request
throw new \RuntimeException('BOOT_FAILURE_TEST');
EOF

echo ""
echo "=== 3. Testing Fail-Fast Startup Readiness Barrier ==="
set +e
broken_out="$(docker run --rm --name m1-broken \
    -v "${TMP_DIR}/broken-worker.php:/app/broken.php:ro" \
    -e RUNTIME_SCRIPT=/app/broken.php \
    -e RUNTIME_WORKERS=2 \
    -e RUNTIME_STARTUP_TIMEOUT=5 \
    "${IMG}" 2>&1)"
broken_rc=$?
set -e
if [ "${broken_rc}" -eq 0 ]; then
    echo "FAIL [fail-fast boot]: expected non-zero exit code for broken worker"
    exit 1
fi
assert_contains "${broken_out}" "PHP worker pool failed to start" "fail-fast startup barrier on broken worker"

echo ""
echo "=== 4. Starting Hardened Runtime Container ==="
docker run -d --name m1-app --network "${NET_NAME}" \
    -v "${TMP_DIR}/m1-worker.php:/app/m1-worker.php:ro" \
    -v "${TMP_DIR}/public:/var/www/public:ro" \
    -v "${TMP_DIR}/outside_secret.txt:/var/www/outside_secret.txt:ro" \
    -e RUNTIME_SCRIPT=/app/m1-worker.php \
    -e RUNTIME_PUBLIC_DIR=/var/www/public \
    -e RUNTIME_WORKERS=2 \
    -e RUNTIME_ADMIN_LISTEN=0.0.0.0:9090 \
    -e RUNTIME_CACHE_PREFIXES=/api/cached \
    -e RUNTIME_MAX_BODY_BYTES=1024 \
    -e RUNTIME_REQUEST_TIMEOUT=2 \
    -e RUNTIME_DRAIN_TIMEOUT=10 \
    "${IMG}" >/dev/null

for _ in $(seq 1 40); do
    if curl_net -f "http://m1-app:8080/healthz" >/dev/null 2>&1; then
        break
    fi
    sleep 0.25
done

echo ""
echo "=== 5. Admin Port Isolation & Health Probes ==="
assert_eq "$(curl_net -o /dev/null -w '%{http_code}' -I "http://m1-app:8080/healthz")" "200" "HEAD /healthz returns 200"
assert_eq "$(curl_net -o /dev/null -w '%{http_code}' -I "http://m1-app:9090/up")" "200" "HEAD :9090/up returns 200"
assert_eq "$(curl_net -o /dev/null -w '%{http_code}' "http://m1-app:8080/_runtime/stats")" "404" "public :8080/_runtime/stats hidden (404)"
admin_stats="$(curl_net "http://m1-app:9090/_runtime/stats")"
assert_contains "${admin_stats}" "\"php_version\":\"${PHP_VERSION}." "admin :9090/_runtime/stats reachable"
assert_contains "${admin_stats}" '"cancelled_requests":' "admin stats exposes cancelled_requests"

echo ""
echo "=== 6. Request Body Size Limits (413 Payload Too Large) ==="
small_resp="$(curl_net -X POST -d 'hello' "http://m1-app:8080/api/echo-body")"
assert_contains "${small_resp}" '"len":5' "body within limit accepted (200)"

big_payload="$(python3 -c 'print("A"*2048)')"
code_cl="$(curl_net -o /dev/null -w '%{http_code}' -X POST --data "${big_payload}" "http://m1-app:8080/api/echo-body")"
assert_eq "${code_cl}" "413" "oversized Content-Length rejected with 413"

code_chunked="$(curl_net -o /dev/null -w '%{http_code}' -X POST -H "Transfer-Encoding: chunked" --data "${big_payload}" "http://m1-app:8080/api/echo-body")"
assert_eq "${code_chunked}" "413" "oversized chunked body rejected with 413"

echo ""
echo "=== 7. Edge Cache Security (Host, Auth, Cookie, Set-Cookie, Vary, q=0) ==="
c_a1="$(curl_net -i -H "Host: tenant-a.test" "http://m1-app:8080/api/cached/echo")"
c_a2="$(curl_net -i -H "Host: tenant-a.test" "http://m1-app:8080/api/cached/echo")"
c_b1="$(curl_net -i -H "Host: tenant-b.test" "http://m1-app:8080/api/cached/echo")"
assert_contains "${c_a1}" "x-runtime-cache: MISS" "tenant-a first request MISS"
assert_contains "${c_a2}" "x-runtime-cache: HIT" "tenant-a second request HIT"
assert_contains "${c_b1}" "x-runtime-cache: MISS" "tenant-b isolated from tenant-a (MISS)"
assert_contains "${c_b1}" '"host":"tenant-b.test"' "tenant-b received its own host body"

c_auth="$(curl_net -i -H "Host: tenant-a.test" -H "Authorization: Bearer tok" "http://m1-app:8080/api/cached/echo")"
assert_not_contains "${c_auth}" "x-runtime-cache: HIT" "Authorization request bypasses edge cache"

c_cookie="$(curl_net -i -H "Host: tenant-a.test" -H "Cookie: sid=abc" "http://m1-app:8080/api/cached/echo")"
assert_not_contains "${c_cookie}" "x-runtime-cache: HIT" "Cookie request bypasses edge cache"

sc1="$(curl_net -i "http://m1-app:8080/api/cached/set-cookie")"
sc2="$(curl_net -i "http://m1-app:8080/api/cached/set-cookie")"
assert_not_contains "${sc2}" "x-runtime-cache: HIT" "Set-Cookie response is NEVER cached"

vo1="$(curl_net -i "http://m1-app:8080/api/cached/vary-origin")"
vo2="$(curl_net -i "http://m1-app:8080/api/cached/vary-origin")"
assert_not_contains "${vo2}" "x-runtime-cache: HIT" "Vary: Origin response is NEVER cached"

enc_q0="$(curl_net -sI -H "Accept-Encoding: zstd;q=0, gzip" "http://m1-app:8080/api/large")"
assert_contains "${enc_q0}" "content-encoding: gzip" "Accept-Encoding zstd;q=0 falls back to gzip"

echo ""
echo "=== 8. Hardened Static File Serving ==="
assert_eq "$(curl_net -o /dev/null -w '%{http_code}' "http://m1-app:8080/.env")" "404" "dotfile /.env blocked"
assert_eq "$(curl_net -o /dev/null -w '%{http_code}' "http://m1-app:8080/escape.txt")" "404" "symlink escape blocked"
assert_eq "$(curl_net -o /dev/null -w '%{http_code}' "http://m1-app:8080/index.php")" "404" "PHP source static serving blocked"
assert_contains "$(curl_net "http://m1-app:8080/.well-known/acme")" "acme-challenge-ok" ".well-known allowed"

static_hdrs="$(curl_net -i "http://m1-app:8080/hello.txt")"
assert_contains "${static_hdrs}" "hello static world" "static file served"
etag="$(echo "${static_hdrs}" | grep -i '^etag:' | awk '{print $2}' | tr -d '\r')"
assert_eq "$(curl_net -o /dev/null -w '%{http_code}' -H "If-None-Match: ${etag}" "http://m1-app:8080/hello.txt")" "304" "static ETag 304 Not Modified"

big_len="$(curl_net -o /dev/null -w '%{size_download}' "http://m1-app:8080/big.bin")"
assert_eq "${big_len}" "524288" "large static file (512 KiB) streamed completely"

echo ""
echo "=== 9. Raw 500 Exception Hiding + Internal Logging ==="
err_out="$(curl_net -w '\n%{http_code}' "http://m1-app:8080/api/throw")"
err_code="$(echo "${err_out}" | tail -n 1)"
assert_eq "${err_code}" "500" "unhandled exception returns 500"
assert_not_contains "${err_out}" "DB_PASSWORD_LEAK_123" "raw exception secret NOT leaked in HTTP 500 body"
assert_contains "${err_out}" "Internal Server Error" "generic 500 body returned"
assert_contains "$(docker logs m1-app 2>&1)" "DB_PASSWORD_LEAK_123" "full exception logged internally"

echo ""
echo "=== 10. Per-Request PHP Execution Timeout (504 Gateway Timeout) ==="
timeout_code="$(curl_net -o /dev/null -w '%{http_code}' "http://m1-app:8080/api/hang")"
assert_eq "${timeout_code}" "504" "hung PHP request returns 504 Gateway Timeout"
after_timeout="$(curl_net -X POST -d 'ok' "http://m1-app:8080/api/echo-body")"
assert_contains "${after_timeout}" '"len":2' "worker recovers cleanly after timeout"

echo ""
echo "=== 11. Graceful SIGTERM Connection Drain ==="
curl_net "http://m1-app:8080/api/slow" > "${TMP_DIR}/slow_resp.txt" &
SLOW_PID=$!
sleep 0.3
docker kill --signal=SIGTERM m1-app >/dev/null
wait "${SLOW_PID}"
assert_contains "$(cat "${TMP_DIR}/slow_resp.txt")" '"drained":true' "in-flight request completed during SIGTERM drain"

# Wait for container to exit cleanly
exit_code="$(docker wait m1-app)"
assert_eq "${exit_code}" "0" "container exited cleanly with code 0 after SIGTERM"
logs_final="$(docker logs m1-app 2>&1)"
assert_contains "${logs_final}" "All HTTP connections drained cleanly" "Hyper GracefulShutdown drained connections"
assert_contains "${logs_final}" "Embedded libphp engine shut down cleanly" "WorkerPool deterministic shutdown completed"

echo ""
echo "============================================================"
echo "ALL MILESTONE 1 PRODUCTION-READINESS CHECKS PASSED!"
echo "============================================================"
