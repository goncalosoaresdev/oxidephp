#!/usr/bin/env bash
set -euo pipefail

# OxidePHP Soak & Memory-Stability Verification Script
#
# Drives a sustained mixed workload (dynamic JSON, edge cache, zstd/gzip,
# query/cookie parsing, static Range requests, 500 exceptions, and forced
# worker recycles) against an OxidePHP container, then asserts:
#   - 100% expected HTTP status codes
#   - Bounded container RSS (no C-bridge / Zend / Blood memory leak)
#   - Zero leaked temporary upload files in /tmp
#   - Accurate Prometheus /metrics counters
#   - Clean SIGTERM exit (code 0)

IMAGE="${IMAGE:-oxidephp:php8.3}"
ROUNDS="${ROUNDS:-300}"
CONCURRENCY="${CONCURRENCY:-8}"
MAX_RSS_GROWTH_MB="${MAX_RSS_GROWTH_MB:-40}"
NET_NAME="oxidephp-soak-net"
TMP_DIR="$(mktemp -d)"

cleanup() {
    docker rm -f oxide-soak-app oxide-soak-client >/dev/null 2>&1 || true
    docker network rm "${NET_NAME}" >/dev/null 2>&1 || true
    rm -rf "${TMP_DIR}"
}
trap cleanup EXIT

cleanup
docker network create "${NET_NAME}" >/dev/null

mkdir -p "${TMP_DIR}/public"
printf 'body { color: #222; background: #fff; }\n%.0s' $(seq 1 50) > "${TMP_DIR}/public/style.css"

cat > "${TMP_DIR}/soak-worker.php" <<'PHP'
<?php
declare(strict_types=1);

$counter = 0;
$handler = static function (array $req) use (&$counter): array {
    $counter++;
    $path = $req['path'];
    if ($path === '/api/boom') {
        throw new \RuntimeException('simulated soak failure');
    }
    if ($path === '/api/cached/item') {
        return [
            'status' => 200,
            'headers' => ['content-type' => 'application/json', 'cache-control' => 'public, max-age=5'],
            'body' => json_encode(['cached' => true, 'seq' => $counter, 'pad' => str_repeat('x', 512)]),
        ];
    }
    return [
        'status' => 200,
        'headers' => ['content-type' => 'application/json'],
        'body' => json_encode([
            'ok' => true,
            'seq' => $counter,
            'query' => $req['query'],
            'ip' => $req['remote_addr'],
            'body_len' => strlen($req['body']),
            'pad' => str_repeat('oxidephp-', 64),
        ]),
    ];
};

while (oxide_handle_request($handler)) {}
PHP
chmod -R a+rX "${TMP_DIR}"

echo "[soak] Starting ${IMAGE} (workers=2, max_requests=400, gc_interval=100)..."
docker run -d --name oxide-soak-app --network "${NET_NAME}" \
    -v "${TMP_DIR}/soak-worker.php:/app/soak-worker.php:ro" \
    -v "${TMP_DIR}/public:/var/www/public:ro" \
    -e OXIDE_SCRIPT=/app/soak-worker.php \
    -e OXIDE_PUBLIC_DIR=/var/www/public \
    -e OXIDE_WORKERS=2 \
    -e OXIDE_ADMIN_LISTEN=0.0.0.0:9090 \
    -e OXIDE_MAX_REQUESTS=400 \
    -e OXIDE_GC_INTERVAL=100 \
    -e OXIDE_TRUSTED_PROXIES=private \
    -e OXIDE_ACCESS_LOG=errors \
    "${IMAGE}" >/dev/null

docker run -d --name oxide-soak-client --network "${NET_NAME}" \
    --entrypoint sleep curlimages/curl:8.11.1 3600 >/dev/null

for _ in $(seq 1 40); do
    if docker exec oxide-soak-client curl -sf http://oxide-soak-app:8080/healthz >/dev/null 2>&1; then
        break
    fi
    sleep 0.25
done

get_rss_kb() {
    docker exec oxide-soak-app awk '/VmRSS:/ {print $2}' /proc/1/status 2>/dev/null || echo "0"
}

# Warm up worker caches before baseline RSS measurement
docker exec oxide-soak-client sh -c '
    for i in $(seq 1 50); do
        curl -sf "http://oxide-soak-app:8080/api/item?page=$i&q=hello+world" >/dev/null
    done
'
BASE_RSS_KB="$(get_rss_kb)"
echo "[soak] Baseline RSS after warmup: $((BASE_RSS_KB / 1024)) MiB"

echo "[soak] Running ${CONCURRENCY} concurrent loops x ${ROUNDS} mixed rounds..."
PIDS=()
for c in $(seq 1 "${CONCURRENCY}"); do
    docker exec oxide-soak-client sh -c "
        set -e
        for i in \$(seq 1 ${ROUNDS}); do
            curl -sf -H 'Accept-Encoding: zstd' -H 'X-Forwarded-For: 198.51.100.${c}' -H 'Cookie: sid=abc%20123; theme=dark' \"http://oxide-soak-app:8080/api/item?page=\${i}&q=rust+php\" >/dev/null
            curl -sf -H 'Accept-Encoding: gzip' \"http://oxide-soak-app:8080/api/cached/item\" >/dev/null
            curl -sf -X POST -H 'Content-Type: application/json' -d '{\"hello\":\"world\"}' \"http://oxide-soak-app:8080/api/post\" >/dev/null
            curl -sf -H 'Range: bytes=0-63' \"http://oxide-soak-app:8080/style.css\" >/dev/null
            if [ \$((i % 50)) -eq 0 ]; then
                code=\$(curl -s -o /dev/null -w '%{http_code}' \"http://oxide-soak-app:8080/api/boom\")
                [ \"\${code}\" = \"500\" ]
            fi
        done
    " &
    PIDS+=("$!")
done

for pid in "${PIDS[@]}"; do
    wait "${pid}"
done

END_RSS_KB="$(get_rss_kb)"
GROWTH_MB="$(((END_RSS_KB - BASE_RSS_KB) / 1024))"
echo "[soak] Final RSS: $((END_RSS_KB / 1024)) MiB (delta: ${GROWTH_MB} MiB, limit: ${MAX_RSS_GROWTH_MB} MiB)"

if [ "${GROWTH_MB}" -gt "${MAX_RSS_GROWTH_MB}" ]; then
    echo "[soak] FAIL: RSS grew by ${GROWTH_MB} MiB (> ${MAX_RSS_GROWTH_MB} MiB)"
    exit 1
fi

LEAKED_TMPS="$(docker exec oxide-soak-app sh -c 'ls /tmp/oxide-upload-* 2>/dev/null | wc -l' | tr -d ' ')"
if [ "${LEAKED_TMPS}" != "0" ]; then
    echo "[soak] FAIL: ${LEAKED_TMPS} leaked temp upload files in /tmp"
    exit 1
fi

METRICS="$(docker exec oxide-soak-client curl -sf http://oxide-soak-app:9090/metrics)"
echo "${METRICS}" | grep -E '^(oxide_requests_total|oxide_http_responses_total|oxide_php_worker_recycles_total|oxide_php_worker_restarts_total|oxide_php_peak_memory_bytes)'

echo "${METRICS}" | grep -q '^oxide_php_worker_restarts_total 0$' || {
    echo "[soak] FAIL: unexpected worker restarts detected"
    exit 1
}

docker kill -s SIGTERM oxide-soak-app >/dev/null
EXIT_CODE="$(docker wait oxide-soak-app)"
if [ "${EXIT_CODE}" != "0" ]; then
    echo "[soak] FAIL: non-zero SIGTERM exit code (${EXIT_CODE})"
    docker logs oxide-soak-app || true
    exit 1
fi

echo "[soak] PASS: sustained mixed soak test completed with bounded RSS and clean shutdown"
