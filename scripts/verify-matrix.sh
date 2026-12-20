#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NET_NAME="runtime-matrix-verify-net"
CURL_IMAGE="${CURL_IMAGE:-curlimages/curl:8.11.1}"

# Officially supported PHP and Laravel matrix (as of Dec 2026)
PHP_VERSIONS="${PHP_VERSIONS-8.2 8.3 8.4 8.5 8.6}"
LARAVEL_MATRIX="${LARAVEL_MATRIX-12:8.2 12:8.3 12:8.4 12:8.5 13:8.3 13:8.4 13:8.5 13:8.6}"
ENABLE_PGO="${ENABLE_PGO:-1}"
SKIP_BUILD="${SKIP_BUILD:-0}"

SUMMARY_LINES=()

cleanup() {
    docker rm -f matrix-mock-upstream matrix-test-app >/dev/null 2>&1 || true
    docker network rm "${NET_NAME}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

cleanup
docker network create "${NET_NAME}" >/dev/null

curl_net() {
    docker run --rm --network "${NET_NAME}" "${CURL_IMAGE}" -sS "$@"
}

wait_ready() {
    local container="$1"
    local url="$2"
    for _ in $(seq 1 60); do
        if curl_net -f "${url}" >/dev/null 2>&1; then
            return 0
        fi
        if ! docker ps --format '{{.Names}}' | grep -qx "${container}"; then
            echo "ERROR: container ${container} exited unexpectedly"
            docker logs "${container}" || true
            return 1
        fi
        sleep 0.25
    done
    echo "ERROR: ${container} did not become ready at ${url}"
    docker logs "${container}" || true
    return 1
}

assert_contains() {
    local haystack="$1"
    local needle="$2"
    local ctx="$3"
    if [[ "${haystack}" != *"${needle}"* ]]; then
        echo "ASSERTION FAILED (${ctx}): expected to find '${needle}' in:"
        echo "${haystack}"
        return 1
    fi
}

assert_no_php_errors() {
    local container="$1"
    local ctx="$2"
    local logs
    logs="$(docker logs "${container}" 2>&1 || true)"
    if echo "${logs}" | grep -E '\[php\]|Fatal error|TypeError|Parse error|Failed loading Zend extension' >/dev/null 2>&1; then
        echo "ERROR: PHP warnings/errors detected in logs for ${ctx}:"
        echo "${logs}"
        return 1
    fi
}

start_mock_upstream() {
    local runtime_img="$1"
    docker rm -f matrix-mock-upstream >/dev/null 2>&1 || true
    docker run -d --name matrix-mock-upstream --network "${NET_NAME}" \
        "${runtime_img}" \
        --listen 0.0.0.0:9000 \
        --mock-upstream-delay-ms 10 >/dev/null
    wait_ready matrix-mock-upstream "http://matrix-mock-upstream:9000/users/42"
}

verify_php_version() {
    local php_ver="$1"
    local img="rust-php-runtime:php${php_ver}"

    echo ""
    echo "============================================================"
    echo "PHP ${php_ver} -> ${img} (ENABLE_PGO=${ENABLE_PGO})"
    echo "============================================================"

    if [ "${SKIP_BUILD}" != "1" ]; then
        docker build \
            -f "${ROOT_DIR}/docker/Dockerfile.runtime" \
            --build-arg "PHP_VERSION=${php_ver}" \
            --build-arg "ENABLE_PGO=${ENABLE_PGO}" \
            -t "${img}" \
            "${ROOT_DIR}"
    fi

    # 1. Verify CLI binary & OPcache load cleanly with zero warnings
    local cli_out
    cli_out="$(docker run --rm --entrypoint /usr/local/bin/php "${img}" -r 'echo PHP_VERSION . "|" . (extension_loaded("Zend OPcache") ? "opcache=on" : "opcache=off");' 2>&1)"
    assert_contains "${cli_out}" "${php_ver}." "php-cli version ${php_ver}"
    assert_contains "${cli_out}" "opcache=on" "php-cli opcache ${php_ver}"
    if echo "${cli_out}" | grep -qiE 'warning|failed loading'; then
        echo "ERROR: PHP CLI emitted startup warning on ${php_ver}: ${cli_out}"
        return 1
    fi
    local exact_php="${cli_out%%|*}"

    # 2. Verify Sync Pure-PHP Worker
    docker rm -f matrix-test-app >/dev/null 2>&1 || true
    docker run -d --name matrix-test-app --network "${NET_NAME}" \
        -e RUNTIME_WORKERS=2 \
        -e RUNTIME_ADMIN_LISTEN=0.0.0.0:9090 \
        -e RUNTIME_CACHE_PREFIXES=/api/cached \
        "${img}" >/dev/null

    wait_ready matrix-test-app "http://matrix-test-app:8080/healthz"

    local health json compute stats main_stats_code cache1 cache2 zstd_hdr gzip_hdr stream_out
    health="$(curl_net "http://matrix-test-app:8080/healthz")"
    assert_contains "${health}" '"status":"ok"' "php ${php_ver} /healthz"

    # Stats must NOT be exposed on public :8080 by default
    main_stats_code="$(curl_net -o /dev/null -w '%{http_code}' "http://matrix-test-app:8080/_runtime/stats")"
    if [ "${main_stats_code}" != "404" ]; then
        echo "ASSERTION FAILED (php ${php_ver} public stats hidden): expected 404, got ${main_stats_code}"
        return 1
    fi

    json="$(curl_net "http://matrix-test-app:8080/api/json")"
    assert_contains "${json}" "\"php_version\":\"${exact_php}\"" "php ${php_ver} /api/json"

    compute="$(curl_net "http://matrix-test-app:8080/api/compute")"
    assert_contains "${compute}" '"sum":' "php ${php_ver} /api/compute"

    cache1="$(curl_net -i "http://matrix-test-app:8080/api/cached/json")"
    assert_contains "${cache1}" 'x-runtime-cache: MISS' "php ${php_ver} cache MISS"
    cache2="$(curl_net -i "http://matrix-test-app:8080/api/cached/json")"
    assert_contains "${cache2}" 'x-runtime-cache: HIT' "php ${php_ver} cache HIT"

    zstd_hdr="$(curl_net -sI -H "Accept-Encoding: zstd" "http://matrix-test-app:8080/api/large")"
    assert_contains "${zstd_hdr}" 'content-encoding: zstd' "php ${php_ver} zstd"

    gzip_hdr="$(curl_net -sI -H "Accept-Encoding: gzip" "http://matrix-test-app:8080/api/large")"
    assert_contains "${gzip_hdr}" 'content-encoding: gzip' "php ${php_ver} gzip"

    stream_out="$(curl_net "http://matrix-test-app:8080/api/stream")"
    assert_contains "${stream_out}" '"chunk":8' "php ${php_ver} SSE stream"

    stats="$(curl_net "http://matrix-test-app:9090/_runtime/stats")"
    assert_contains "${stats}" "\"php_version\":\"${exact_php}\"" "php ${php_ver} admin /_runtime/stats"

    assert_no_php_errors matrix-test-app "PHP ${php_ver} sync worker"
    docker rm -f matrix-test-app >/dev/null

    # 3. Verify Async Fiber + Tokio I/O Worker
    start_mock_upstream "${img}"
    docker run -d --name matrix-test-app --network "${NET_NAME}" \
        -e RUNTIME_WORKERS=2 \
        -e RUNTIME_ADMIN_LISTEN=0.0.0.0:9090 \
        -e RUNTIME_SCRIPT=/app/async-worker.php \
        -e RUNTIME_MAX_FIBERS=32 \
        -e UPSTREAM_URL=http://matrix-mock-upstream:9000/users/42 \
        "${img}" >/dev/null

    wait_ready matrix-test-app "http://matrix-test-app:8080/healthz"

    local io_http io_sleep async_stats
    io_http="$(curl_net "http://matrix-test-app:8080/api/io/http")"
    assert_contains "${io_http}" '"upstream_status":200' "php ${php_ver} async http"
    assert_contains "${io_http}" '"name":"Alice"' "php ${php_ver} async http body"

    io_sleep="$(curl_net "http://matrix-test-app:8080/api/io/sleep")"
    assert_contains "${io_sleep}" '"slept_ms":20' "php ${php_ver} async sleep"

    async_stats="$(curl_net "http://matrix-test-app:9090/_runtime/stats")"
    assert_contains "${async_stats}" "\"php_version\":\"${exact_php}\"" "php ${php_ver} async stats"

    assert_no_php_errors matrix-test-app "PHP ${php_ver} async fiber worker"
    docker rm -f matrix-test-app >/dev/null

    SUMMARY_LINES+=("PASS | PHP ${exact_php} | sync + cache + zstd/gzip + SSE + Fibers/Tokio | ${img}")
    echo ">>> PASS: PHP ${exact_php}"
}

verify_laravel_combo() {
    local laravel_ver="$1"
    local php_ver="$2"
    local runtime_img="rust-php-runtime:php${php_ver}"
    local laravel_img="rust-php-laravel:${laravel_ver}-php${php_ver}"

    echo ""
    echo "============================================================"
    echo "Laravel ${laravel_ver} on PHP ${php_ver} -> ${laravel_img}"
    echo "============================================================"

    if [ "${SKIP_BUILD}" != "1" ]; then
        docker build \
            -f "${ROOT_DIR}/docker/Dockerfile.laravel-rust" \
            --build-arg "RUNTIME_IMAGE=${runtime_img}" \
            --build-arg "LARAVEL_VERSION=${laravel_ver}" \
            -t "${laravel_img}" \
            "${ROOT_DIR}"
    fi

    # Ensure mock upstream is up
    if ! docker ps --format '{{.Names}}' | grep -qx "matrix-mock-upstream"; then
        start_mock_upstream "${runtime_img}"
    fi

    # 1. Verify Sync Zero-Octane Laravel Worker
    docker rm -f matrix-test-app >/dev/null 2>&1 || true
    docker run -d --name matrix-test-app --network "${NET_NAME}" \
        -e RUNTIME_WORKERS=2 \
        -e RUNTIME_ADMIN_LISTEN=0.0.0.0:9090 \
        -e RUNTIME_CACHE_PREFIXES=/api/cached \
        "${laravel_img}" >/dev/null

    wait_ready matrix-test-app "http://matrix-test-app:8080/api/laravel/json"

    local ljson lcache1 lcache2 lstats
    ljson="$(curl_net "http://matrix-test-app:8080/api/laravel/json")"
    assert_contains "${ljson}" '"framework":"laravel"' "Laravel ${laravel_ver}/PHP ${php_ver} json"
    assert_contains "${ljson}" "\"version\":\"${laravel_ver}." "Laravel ${laravel_ver}/PHP ${php_ver} version"
    assert_contains "${ljson}" "\"php_version\":\"${php_ver}." "Laravel ${laravel_ver}/PHP ${php_ver} php_version"

    lcache1="$(curl_net -i "http://matrix-test-app:8080/api/cached/laravel")"
    assert_contains "${lcache1}" 'x-runtime-cache: MISS' "Laravel ${laravel_ver}/PHP ${php_ver} cache MISS"
    lcache2="$(curl_net -i "http://matrix-test-app:8080/api/cached/laravel")"
    assert_contains "${lcache2}" 'x-runtime-cache: HIT' "Laravel ${laravel_ver}/PHP ${php_ver} cache HIT"

    lstats="$(curl_net "http://matrix-test-app:9090/_runtime/stats")"
    assert_contains "${lstats}" "\"php_version\":\"${php_ver}." "Laravel ${laravel_ver}/PHP ${php_ver} stats"

    assert_no_php_errors matrix-test-app "Laravel ${laravel_ver} / PHP ${php_ver} sync worker"
    docker rm -f matrix-test-app >/dev/null

    # 2. Verify Async Fiber + Tokio Http::get() Laravel Worker
    docker run -d --name matrix-test-app --network "${NET_NAME}" \
        -e RUNTIME_WORKERS=2 \
        -e RUNTIME_SCRIPT=/app/laravel-async-worker.php \
        -e RUNTIME_MAX_FIBERS=32 \
        -e BENCH_RUNTIME=rust-php-fibers \
        -e UPSTREAM_URL=http://matrix-mock-upstream:9000/users/42 \
        "${laravel_img}" >/dev/null

    wait_ready matrix-test-app "http://matrix-test-app:8080/api/laravel/json"

    local lajson laio
    lajson="$(curl_net "http://matrix-test-app:8080/api/laravel/json")"
    assert_contains "${lajson}" "\"version\":\"${laravel_ver}." "Laravel ${laravel_ver}/PHP ${php_ver} async json"

    laio="$(curl_net "http://matrix-test-app:8080/api/laravel/io")"
    assert_contains "${laio}" '"name":"Alice"' "Laravel ${laravel_ver}/PHP ${php_ver} async Http::get()"
    assert_contains "${laio}" "\"version\":\"${laravel_ver}." "Laravel ${laravel_ver}/PHP ${php_ver} async version"
    assert_contains "${laio}" "\"php_version\":\"${php_ver}." "Laravel ${laravel_ver}/PHP ${php_ver} async php_version"

    assert_no_php_errors matrix-test-app "Laravel ${laravel_ver} / PHP ${php_ver} async worker"
    docker rm -f matrix-test-app >/dev/null

    local exact_laravel exact_php
    exact_laravel="$(echo "${ljson}" | sed -E 's/.*"version":"([^"]+)".*/\1/')"
    exact_php="$(echo "${ljson}" | sed -E 's/.*"php_version":"([^"]+)".*/\1/')"

    SUMMARY_LINES+=("PASS | Laravel ${exact_laravel} + PHP ${exact_php} | sync Zero-Octane + edge cache + Fiber Http::get() | ${laravel_img}")
    echo ">>> PASS: Laravel ${exact_laravel} on PHP ${exact_php}"
}

for pv in ${PHP_VERSIONS}; do
    verify_php_version "${pv}"
done

for pair in ${LARAVEL_MATRIX}; do
    lv="${pair%%:*}"
    pv="${pair##*:}"
    verify_laravel_combo "${lv}" "${pv}"
done

echo ""
echo "============================================================"
echo "MATRIX VERIFICATION SUMMARY"
echo "============================================================"
for line in "${SUMMARY_LINES[@]}"; do
    echo "  ${line}"
done
echo "============================================================"
