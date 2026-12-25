#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NET_NAME="oxidephp-verify-net"
CURL_IMAGE="${CURL_IMAGE:-curlimages/curl:8.11.1}"
TMP_DIR="$(mktemp -d)"

# Officially supported PHP and Laravel matrix
PHP_VERSIONS="${PHP_VERSIONS-8.2 8.3 8.4 8.5 8.6}"
LARAVEL_MATRIX="${LARAVEL_MATRIX-12:8.2 12:8.3 12:8.4 12:8.5 13:8.3 13:8.4 13:8.5 13:8.6}"
ENABLE_PGO="${ENABLE_PGO:-1}"
SKIP_BUILD="${SKIP_BUILD:-0}"

SUMMARY_LINES=()

cleanup() {
    docker rm -f matrix-curl matrix-mock-upstream matrix-test-app matrix-broken >/dev/null 2>&1 || true
    docker network rm "${NET_NAME}" >/dev/null 2>&1 || true
    rm -rf "${TMP_DIR}"
}
trap cleanup EXIT

cleanup
docker network create "${NET_NAME}" >/dev/null

# Start one persistent curl helper container (avoids spawning ~45 ephemeral docker run containers per PHP version)
docker run -d --name matrix-curl --network "${NET_NAME}" --entrypoint sleep "${CURL_IMAGE}" 3600 >/dev/null

curl_net() {
    docker exec matrix-curl curl -sS "$@"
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

assert_not_contains() {
    local haystack="$1"
    local needle="$2"
    local ctx="$3"
    if [[ "${haystack}" == *"${needle}"* ]]; then
        echo "ASSERTION FAILED (${ctx}): did NOT expect '${needle}' in:"
        echo "${haystack}"
        return 1
    fi
}

verify_hardening() {
    local php_ver="$1"
    local img="$2"

    local hdir="${TMP_DIR}/hardening-${php_ver}"
    mkdir -p "${hdir}/public/.well-known"
    printf 'TOP_SECRET_OUTSIDE' > "${hdir}/outside_secret.txt"
    printf 'APP_KEY=supersecret' > "${hdir}/public/.env"
    printf '<?php echo "RAW_PHP_LEAK";' > "${hdir}/public/index.php"
    printf 'ok-well-known' > "${hdir}/public/.well-known/health.txt"
    printf 'body { color: #111; }' > "${hdir}/public/app.css"
    ln -sf "${hdir}/outside_secret.txt" "${hdir}/public/escape.txt"
    dd if=/dev/zero bs=1024 count=512 2>/dev/null | tr '\0' 'A' > "${hdir}/public/large.txt"

    cat > "${hdir}/worker.php" <<'PHP'
<?php
declare(strict_types=1);
$handler = static function (array $req): array {
    $path = $req['path'];
    $host = $req['headers']['host'] ?? 'no-host';
    if ($path === '/api/cached/host') {
        return ['status' => 200, 'headers' => ['content-type' => 'text/plain'], 'body' => "host={$host}"];
    }
    if ($path === '/api/cached/set-cookie') {
        return ['status' => 200, 'headers' => ['content-type' => 'text/plain', 'set-cookie' => 'sid=abc; HttpOnly'], 'body' => 'cookie-body'];
    }
    if ($path === '/api/cached/vary-origin') {
        return ['status' => 200, 'headers' => ['content-type' => 'text/plain', 'vary' => 'Origin'], 'body' => 'vary-body'];
    }
    if ($path === '/api/echo-len') {
        return ['status' => 200, 'headers' => ['content-type' => 'text/plain'], 'body' => 'len=' . strlen($req['body'])];
    }
    if ($path === '/api/boom') {
        throw new \RuntimeException('DB_PASSWORD=super_secret_do_not_leak');
    }
    if ($path === '/api/hang') {
        while (true) { usleep(50000); }
    }
    if ($path === '/api/slow') {
        usleep(1500000);
        return ['status' => 200, 'headers' => ['content-type' => 'text/plain'], 'body' => 'slow-completed'];
    }
    if ($path === '/api/large') {
        return ['status' => 200, 'headers' => ['content-type' => 'text/plain'], 'body' => str_repeat('Hello OxidePHP compression! ', 100)];
    }
    if ($path === '/api/client-ip') {
        return ['status' => 200, 'headers' => ['content-type' => 'text/plain'], 'body' => 'ip=' . ($req['remote_addr'] ?? '') . '|tp=' . ($req['headers']['traceparent'] ?? '')];
    }
    return ['status' => 200, 'headers' => ['content-type' => 'text/plain'], 'body' => 'ok'];
};
while (oxide_handle_request($handler)) {}
PHP

    printf '<?php\nthrow new \\RuntimeException("broken boot");\n' > "${hdir}/broken.php"
    chmod -R a+rX "${hdir}"

    # Fail-fast startup barrier on broken worker
    docker rm -f matrix-broken >/dev/null 2>&1 || true
    if docker run --name matrix-broken --rm \
        -v "${hdir}/broken.php:/app/broken.php:ro" \
        -e OXIDE_SCRIPT=/app/broken.php \
        -e OXIDE_WORKERS=2 \
        -e OXIDE_STARTUP_TIMEOUT=5 \
        "${img}" >/dev/null 2>&1; then
        echo "ASSERTION FAILED (php ${php_ver} startup barrier): expected non-zero exit"
        return 1
    fi

    docker rm -f matrix-test-app >/dev/null 2>&1 || true
    docker run -d --name matrix-test-app --network "${NET_NAME}" \
        -v "${hdir}/worker.php:/app/h-worker.php:ro" \
        -v "${hdir}/public:/var/www/public:ro" \
        -v "${hdir}/outside_secret.txt:${hdir}/outside_secret.txt:ro" \
        -e OXIDE_SCRIPT=/app/h-worker.php \
        -e OXIDE_PUBLIC_DIR=/var/www/public \
        -e OXIDE_WORKERS=2 \
        -e OXIDE_ADMIN_LISTEN=0.0.0.0:9090 \
        -e OXIDE_CACHE_PREFIXES=/api/cached \
        -e OXIDE_MAX_BODY_BYTES=1024 \
        -e OXIDE_REQUEST_TIMEOUT=2 \
        -e OXIDE_DRAIN_TIMEOUT=10 \
        -e OXIDE_TRUSTED_PROXIES=private \
        "${img}" >/dev/null

    wait_ready matrix-test-app "http://matrix-test-app:8080/healthz"

    # Non-root container user (uid=1000 oxide), TrustedProxies anti-spoofing, and traceparent propagation
    assert_contains "$(docker exec matrix-test-app id -u)" "1000" "php ${php_ver} runs as non-root uid 1000"
    local ip_out
    ip_out="$(curl_net -H "X-Forwarded-For: 1.2.3.4, 203.0.113.77, 10.0.0.5" -H "traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" "http://matrix-test-app:8080/api/client-ip")"
    assert_contains "${ip_out}" "ip=203.0.113.77" "php ${php_ver} trusted proxies client IP"
    assert_contains "${ip_out}" "tp=00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" "php ${php_ver} traceparent forwarded"

    # HEAD healthz & body limit 413
    assert_contains "$(curl_net -I "http://matrix-test-app:8080/healthz")" "200 OK" "php ${php_ver} HEAD /healthz"
    assert_contains "$(curl_net -o /dev/null -w '%{http_code}' -X POST --data-binary "$(printf 'A%.0s' $(seq 1 2048))" "http://matrix-test-app:8080/api/echo-len")" "413" "php ${php_ver} 413 body limit"

    # Edge cache security: Host partitioning, Authorization/Cookie/Set-Cookie/Vary bypass, q=0
    local c_a1 c_a2 c_b1
    c_a1="$(curl_net -i -H "Host: tenant-a.local" "http://matrix-test-app:8080/api/cached/host")"
    c_a2="$(curl_net -i -H "Host: tenant-a.local" "http://matrix-test-app:8080/api/cached/host")"
    c_b1="$(curl_net -i -H "Host: tenant-b.local" "http://matrix-test-app:8080/api/cached/host")"
    assert_contains "${c_a1}" "x-oxide-cache: MISS" "php ${php_ver} tenant-a MISS"
    assert_contains "${c_a2}" "x-oxide-cache: HIT" "php ${php_ver} tenant-a HIT"
    assert_contains "${c_b1}" "x-oxide-cache: MISS" "php ${php_ver} tenant-b isolated"
    assert_contains "${c_b1}" "host=tenant-b.local" "php ${php_ver} tenant-b body"
    assert_not_contains "$(curl_net -i -H "Host: tenant-a.local" -H "Authorization: Bearer tok" "http://matrix-test-app:8080/api/cached/host")" "x-oxide-cache: HIT" "php ${php_ver} auth bypass"
    assert_not_contains "$(curl_net -i -H "Host: tenant-a.local" -H "Cookie: sid=1" "http://matrix-test-app:8080/api/cached/host")" "x-oxide-cache: HIT" "php ${php_ver} cookie bypass"
    curl_net "http://matrix-test-app:8080/api/cached/set-cookie" >/dev/null
    assert_not_contains "$(curl_net -i "http://matrix-test-app:8080/api/cached/set-cookie")" "x-oxide-cache: HIT" "php ${php_ver} Set-Cookie uncached"
    curl_net "http://matrix-test-app:8080/api/cached/vary-origin" >/dev/null
    assert_not_contains "$(curl_net -i "http://matrix-test-app:8080/api/cached/vary-origin")" "x-oxide-cache: HIT" "php ${php_ver} Vary uncached"
    assert_contains "$(curl_net -sI -H "Accept-Encoding: zstd;q=0, gzip;q=1" "http://matrix-test-app:8080/api/large")" "content-encoding: gzip" "php ${php_ver} q=0 fallback"

    # Hardened static serving (dotfiles, symlink, .php blocked; .well-known, ETag 304, streaming allowed)
    assert_not_contains "$(curl_net "http://matrix-test-app:8080/.env")" "APP_KEY" "php ${php_ver} dotfile blocked"
    assert_not_contains "$(curl_net "http://matrix-test-app:8080/escape.txt")" "TOP_SECRET" "php ${php_ver} symlink blocked"
    assert_not_contains "$(curl_net "http://matrix-test-app:8080/index.php")" "RAW_PHP_LEAK" "php ${php_ver} php static blocked"
    assert_contains "$(curl_net "http://matrix-test-app:8080/.well-known/health.txt")" "ok-well-known" "php ${php_ver} .well-known allowed"
    local etag
    etag="$(curl_net -sI "http://matrix-test-app:8080/app.css" | grep -i '^etag:' | sed -E 's/^[Ee][Tt][Aa][Gg]:[[:space:]]*//' | tr -d '\r')"
    assert_contains "$(curl_net -o /dev/null -w '%{http_code}' -H "If-None-Match: ${etag}" "http://matrix-test-app:8080/app.css")" "304" "php ${php_ver} static 304"
    local range_out
    range_out="$(curl_net -i -H "Range: bytes=0-9" "http://matrix-test-app:8080/app.css")"
    assert_contains "${range_out}" "206 Partial Content" "php ${php_ver} static 206 Range"
    assert_contains "${range_out}" "content-range: bytes 0-9/" "php ${php_ver} static Content-Range"
    assert_contains "${range_out}" "body { col" "php ${php_ver} static Range payload"
    assert_contains "$(curl_net "http://matrix-test-app:8080/large.txt" | wc -c | tr -d ' ')" "524288" "php ${php_ver} static stream 512KiB"

    # 500 error hiding + 504 watchdog timeout + recovery + 5xx Prometheus metric & error access log
    local boom hmetrics
    boom="$(curl_net -i -H "X-Request-Id: trace-boom-42" "http://matrix-test-app:8080/api/boom")"
    assert_contains "${boom}" "500 Internal Server Error" "php ${php_ver} 500 status"
    assert_contains "${boom}" "x-request-id: trace-boom-42" "php ${php_ver} 500 echoes x-request-id"
    assert_not_contains "${boom}" "DB_PASSWORD" "php ${php_ver} 500 hides secret"
    assert_contains "$(curl_net -o /dev/null -w '%{http_code}' --max-time 6 "http://matrix-test-app:8080/api/hang")" "504" "php ${php_ver} 504 timeout"
    assert_contains "$(curl_net "http://matrix-test-app:8080/api/echo-len")" "len=0" "php ${php_ver} worker recovery"
    hmetrics="$(curl_net "http://matrix-test-app:9090/metrics")"
    assert_contains "${hmetrics}" 'oxide_http_responses_total{status_class="5xx"}' "php ${php_ver} metrics 5xx counter"
    assert_contains "${hmetrics}" 'oxide_timed_out_requests_total 1' "php ${php_ver} metrics timeout counter"
    assert_contains "${hmetrics}" 'oxide_php_worker_restarts_total 0' "php ${php_ver} metrics worker restarts counter"
    assert_contains "$(docker logs matrix-test-app 2>&1)" "trace-boom-42" "php ${php_ver} error access log includes request_id"

    # Graceful SIGTERM drain
    docker exec matrix-curl sh -c '
        curl -sS http://matrix-test-app:8080/api/slow &
        until curl -sS http://matrix-test-app:9090/metrics | grep -q "^oxide_in_flight_requests 1"; do sleep 0.02; done
        echo started; wait' > "${hdir}/slow.out" &
    local slow_pid=$!
    timeout 10 sh -c "until grep -q started '${hdir}/slow.out'; do sleep 0.02; done"
    docker kill -s SIGTERM matrix-test-app >/dev/null
    wait "${slow_pid}"
    assert_contains "$(cat "${hdir}/slow.out")" "slow-completed" "php ${php_ver} SIGTERM drain"
    local exit_code
    exit_code="$(docker wait matrix-test-app)"
    if [ "${exit_code}" != "0" ]; then
        echo "ASSERTION FAILED (php ${php_ver} SIGTERM exit): expected 0, got ${exit_code}"
        docker logs matrix-test-app || true
        return 1
    fi
    docker rm -f matrix-test-app >/dev/null 2>&1 || true
}

verify_php_version() {
    local php_ver="$1"
    local img="oxidephp:php${php_ver}"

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

    # 1. Verify CLI binary, OPcache, Sodium & Argon2id load cleanly with zero warnings
    local cli_out
    cli_out="$(docker run --rm --entrypoint /usr/local/bin/php "${img}" -r 'echo PHP_VERSION . "|" . (extension_loaded("Zend OPcache") ? "opcache=on" : "opcache=off") . "|" . (extension_loaded("sodium") ? "sodium=on" : "sodium=off") . "|" . (in_array("argon2id", password_algos(), true) ? "argon2id=on" : "argon2id=off");' 2>&1)"
    assert_contains "${cli_out}" "${php_ver}." "php-cli version ${php_ver}"
    assert_contains "${cli_out}" "opcache=on" "php-cli opcache ${php_ver}"
    assert_contains "${cli_out}" "sodium=on" "php-cli sodium ${php_ver}"
    assert_contains "${cli_out}" "argon2id=on" "php-cli argon2id ${php_ver}"
    if echo "${cli_out}" | grep -qiE 'warning|failed loading'; then
        echo "ERROR: PHP CLI emitted startup warning on ${php_ver}: ${cli_out}"
        return 1
    fi
    local exact_php="${cli_out%%|*}"

    # Verify install-oxide-extensions helper, php-config, and already-loaded no-op skip
    local ext_helper_out
    ext_helper_out="$(docker run --rm --entrypoint sh "${img}" -c 'install-oxide-extensions --list && /usr/local/bin/php-config --version && install-oxide-extensions redis' 2>&1)"
    assert_contains "${ext_helper_out}" "pdo_pgsql" "install-oxide-extensions --list (${php_ver})"
    assert_contains "${ext_helper_out}" "amqp" "install-oxide-extensions --list PECL (${php_ver})"
    assert_contains "${ext_helper_out}" "${exact_php}" "php-config --version (${php_ver})"
    assert_contains "${ext_helper_out}" "redis is already loaded; skipping" "install-oxide-extensions skip (${php_ver})"

    # 2. Verify Sync Pure-PHP Worker
    docker rm -f matrix-test-app >/dev/null 2>&1 || true
    docker run -d --name matrix-test-app --network "${NET_NAME}" \
        -e OXIDE_WORKERS=2 \
        -e OXIDE_ADMIN_LISTEN=0.0.0.0:9090 \
        -e OXIDE_CACHE_PREFIXES=/api/cached \
        "${img}" >/dev/null

    wait_ready matrix-test-app "http://matrix-test-app:8080/healthz"

    local health json compute stats main_stats_code cache1 cache2 zstd_hdr gzip_hdr stream_out
    health="$(curl_net "http://matrix-test-app:8080/healthz")"
    assert_contains "${health}" '"status":"ok"' "php ${php_ver} /healthz"

    # Stats & Prometheus metrics must NOT be exposed on public :8080 by default
    main_stats_code="$(curl_net -o /dev/null -w '%{http_code}' "http://matrix-test-app:8080/_oxide/stats")"
    if [ "${main_stats_code}" != "404" ]; then
        echo "ASSERTION FAILED (php ${php_ver} public stats hidden): expected 404, got ${main_stats_code}"
        return 1
    fi
    local main_metrics_code
    main_metrics_code="$(curl_net -o /dev/null -w '%{http_code}' "http://matrix-test-app:8080/metrics")"
    if [ "${main_metrics_code}" != "404" ]; then
        echo "ASSERTION FAILED (php ${php_ver} public metrics hidden): expected 404, got ${main_metrics_code}"
        return 1
    fi

    local json_hdr
    json_hdr="$(curl_net -i "http://matrix-test-app:8080/api/json")"
    assert_contains "${json_hdr}" "\"php_version\":\"${exact_php}\"" "php ${php_ver} /api/json"
    assert_contains "${json_hdr}" "x-request-id: " "php ${php_ver} auto-generated x-request-id"

    compute="$(curl_net "http://matrix-test-app:8080/api/compute")"
    assert_contains "${compute}" '"sum":' "php ${php_ver} /api/compute"

    cache1="$(curl_net -i "http://matrix-test-app:8080/api/cached/json")"
    assert_contains "${cache1}" 'x-oxide-cache: MISS' "php ${php_ver} cache MISS"
    cache2="$(curl_net -i "http://matrix-test-app:8080/api/cached/json")"
    assert_contains "${cache2}" 'x-oxide-cache: HIT' "php ${php_ver} cache HIT"

    zstd_hdr="$(curl_net -sI -H "Accept-Encoding: zstd" "http://matrix-test-app:8080/api/large")"
    assert_contains "${zstd_hdr}" 'content-encoding: zstd' "php ${php_ver} zstd"

    gzip_hdr="$(curl_net -sI -H "Accept-Encoding: gzip" "http://matrix-test-app:8080/api/large")"
    assert_contains "${gzip_hdr}" 'content-encoding: gzip' "php ${php_ver} gzip"

    stream_out="$(curl_net "http://matrix-test-app:8080/api/stream")"
    assert_contains "${stream_out}" '"chunk":8' "php ${php_ver} SSE stream"

    stats="$(curl_net "http://matrix-test-app:9090/_oxide/stats")"
    assert_contains "${stats}" "\"php_version\":\"${exact_php}\"" "php ${php_ver} admin /_oxide/stats"
    assert_contains "${stats}" '"status_2xx":' "php ${php_ver} stats status_2xx"

    local prom
    prom="$(curl_net "http://matrix-test-app:9090/metrics")"
    assert_contains "${prom}" "oxide_info{php_version=\"${exact_php}\"} 1" "php ${php_ver} prometheus oxide_info"
    assert_contains "${prom}" "oxide_up 1" "php ${php_ver} prometheus oxide_up"
    assert_contains "${prom}" 'oxide_http_responses_total{status_class="2xx"}' "php ${php_ver} prometheus status_class"
    assert_contains "${prom}" 'oxide_request_duration_seconds_bucket{source="php",le="+Inf"}' "php ${php_ver} prometheus latency histogram"
    assert_contains "${prom}" 'oxide_php_memory_bytes ' "php ${php_ver} prometheus live php memory"
    assert_contains "${prom}" 'oxide_php_worker_max_memory_bytes ' "php ${php_ver} prometheus max worker memory"
    assert_contains "${prom}" 'oxide_process_resident_memory_bytes ' "php ${php_ver} prometheus process rss"

    assert_no_php_errors matrix-test-app "PHP ${php_ver} sync worker"
    docker rm -f matrix-test-app >/dev/null

    # 3. Verify Async Fiber + Non-blocking I/O Worker
    start_mock_upstream "${img}"
    docker run -d --name matrix-test-app --network "${NET_NAME}" \
        -e OXIDE_WORKERS=2 \
        -e OXIDE_ADMIN_LISTEN=0.0.0.0:9090 \
        -e OXIDE_SCRIPT=/app/async-worker.php \
        -e OXIDE_MAX_FIBERS=32 \
        -e UPSTREAM_URL=http://matrix-mock-upstream:9000/users/42 \
        "${img}" >/dev/null

    wait_ready matrix-test-app "http://matrix-test-app:8080/healthz"

    local io_http io_sleep async_stats
    io_http="$(curl_net "http://matrix-test-app:8080/api/io/http")"
    assert_contains "${io_http}" '"upstream_status":200' "php ${php_ver} async http"
    assert_contains "${io_http}" '"name":"Alice"' "php ${php_ver} async http body"

    io_sleep="$(curl_net "http://matrix-test-app:8080/api/io/sleep")"
    assert_contains "${io_sleep}" '"slept_ms":20' "php ${php_ver} async sleep"

    async_stats="$(curl_net "http://matrix-test-app:9090/_oxide/stats")"
    assert_contains "${async_stats}" "\"php_version\":\"${exact_php}\"" "php ${php_ver} async stats"

    assert_no_php_errors matrix-test-app "PHP ${php_ver} async fiber worker"
    docker rm -f matrix-test-app >/dev/null

    # 4. Verify Hardening (startup barrier, 413, cache security, static files, 500 hiding, 504 timeout, SIGTERM drain)
    verify_hardening "${php_ver}" "${img}"

    SUMMARY_LINES+=("PASS | PHP ${exact_php} | sync + cache + zstd/gzip + SSE + Fibers/AsyncIO + hardening | ${img}")
    echo ">>> PASS: PHP ${exact_php}"
}

# One request leaves two things to do after its response, and eight more follow. See the route in Dockerfile.laravel.
verify_after_response() {
    local url="http://matrix-test-app:8080/api/laravel/after-response" runs
    runs="$(docker exec matrix-curl sh -c "curl -sS '${url}?add=1'; for i in 1 2 3 4 5 6 7 8; do curl -sS '${url}'; done >/dev/null; sleep 1; curl -sS '${url}'")"
    runs="$(grep -o . <<<"${runs##*runs:}" | sort | tr -d '\n')"
    if [[ "${runs}" != "jpppppppppt" ]]; then
        echo "ASSERTION FAILED ($1 after-response work): expected jpppppppppt, got '${runs}'"
        return 1
    fi
}

# Every page needs Livewire's script once, and its own components, also when many pages are made at the same time.
# The id of the inner component is there three times: twice in its own tag, and once in that of the outer one.
verify_livewire() {
    local bad
    bad="$(docker exec matrix-curl sh -c '
        page() {
            out="$(curl -sS "http://matrix-test-app:8080/api/laravel/livewire?user=u$1")"
            scripts="$(echo "$out" | grep -o "<script[^>]*livewire" | wc -l)"
            texts="$(echo "$out" | grep -oE "(Hello|Bye) u[0-9]+\." | sort | tr "\n" " ")"
            inner="$(echo "$out" | grep -oE "wire:id=\"[^\"]+" | sed -n "2s/.*\"//p")"
            ids="$(echo "$out" | grep -o "${inner:-none}" | wc -l)"
            [ "$scripts" = 1 ] && [ "$ids" = 3 ] && [ "$texts" = "Bye u$1. Hello u$1. " ] \
                || echo "u$1: $scripts scripts, inner component $ids times, $texts"
        }
        for i in 1 2 3 4 5 6 7 8; do page $i; done
        for i in $(seq 9 32); do page $i & done; wait')"
    if [[ -n "${bad}" ]]; then
        echo "ASSERTION FAILED ($1 Livewire pages):"
        echo "${bad}"
        return 1
    fi
}

# What a request changes in Laravel must be gone for the next one. Run after verify_livewire(), which shows a table.
verify_left_behind() {
    local url="http://matrix-test-app:8080" got
    got="$(docker exec matrix-curl sh -c "for i in 1 2 3 4 5 6 7 8; do curl -sS '${url}/api/laravel/page-number?page=3'; echo; done" | sort | uniq -c | xargs)"
    if [[ "${got}" != "8 ${url}/api/laravel/page-number?page=3&cursor=" ]]; then
        echo "ASSERTION FAILED ($1 page number after a Livewire table): ${got}"
        return 1
    fi
    got="$(docker exec matrix-curl sh -c "for i in 1 2 3 4 5 6 7 8; do curl -sS '${url}/api/laravel/callbacks'; echo; done" | sort | uniq -c | xargs)"
    if [[ ! "${got}" =~ ^8\ ran:pp\ rebound:[0-9]+$ ]]; then
        echo "ASSERTION FAILED ($1 container callbacks): expected '8 ran:pp rebound:<number>', got '${got}'"
        return 1
    fi
}

# OPcache keeps a view that Laravel compiled after the start, and every worker shows an edit of it
verify_late_view() {
    local pages="for i in 1 2 3 4 5 6 7 8; do curl -sS http://matrix-test-app:8080/api/laravel/late-view; echo; done" expected got
    for expected in first second; do
        if [ "${expected}" = second ]; then
            docker exec matrix-test-app sh -c "echo '{{ \"second\" }}' > resources/views/late.blade.php"
        fi
        got="$(docker exec matrix-curl sh -c "${pages}" | sort | uniq -c | xargs)"
        if [ "${got}" != "8 ${expected} cached" ]; then
            echo "ASSERTION FAILED ($1 view compiled after the start): expected '8 ${expected} cached', got '${got}'"
            return 1
        fi
    done
}

verify_laravel_combo() {
    local laravel_ver="$1"
    local php_ver="$2"
    local runtime_img="oxidephp:php${php_ver}"
    local laravel_img="oxidephp-laravel:${laravel_ver}-php${php_ver}"

    echo ""
    echo "============================================================"
    echo "Laravel ${laravel_ver} on PHP ${php_ver} -> ${laravel_img}"
    echo "============================================================"

    if [ "${SKIP_BUILD}" != "1" ]; then
        docker build \
            -f "${ROOT_DIR}/docker/Dockerfile.laravel" \
            --build-arg "RUNTIME_IMAGE=${runtime_img}" \
            --build-arg "LARAVEL_VERSION=${laravel_ver}" \
            -t "${laravel_img}" \
            "${ROOT_DIR}"
    fi

    # Laravel's classes and the compiled copies must give the same results
    local lcompiled
    lcompiled="$(docker run --rm -v "${ROOT_DIR}/scripts/regressions/compiler.php:/tmp/compiler.php:ro" --entrypoint sh "${laravel_img}" \
        -c 'php /app/compiler/compile.php /var/www/laravel && php /tmp/compiler.php /var/www/laravel' 2>&1 || true)"
    echo "${lcompiled}"
    assert_contains "${lcompiled}" "results are the same" "Laravel ${laravel_ver}/PHP ${php_ver} compiled classes"

    # The AMQP worker gets its messages from the script here. scripts/verify-amqp.sh runs a plain PHP one with RabbitMQ.
    local lamqp
    lamqp="$(docker run --rm -v "${ROOT_DIR}/scripts/regressions/amqp-state.php:/tmp/amqp-state.php:ro" --entrypoint php "${laravel_img}" \
        /tmp/amqp-state.php /app/laravel-amqp-worker.php 2>&1 || true)"
    assert_contains "${lamqp}" "do not share a login" "Laravel ${laravel_ver}/PHP ${php_ver} AMQP worker"

    # Ensure mock upstream is up
    if ! docker ps --format '{{.Names}}' | grep -qx "matrix-mock-upstream"; then
        start_mock_upstream "${runtime_img}"
    fi

    # 1. Verify Sync Zero-Octane Laravel Worker
    docker rm -f matrix-test-app >/dev/null 2>&1 || true
    docker run -d --name matrix-test-app --network "${NET_NAME}" \
        -e OXIDE_WORKERS=2 \
        -e OXIDE_ADMIN_LISTEN=0.0.0.0:9090 \
        -e OXIDE_CACHE_PREFIXES=/api/cached \
        "${laravel_img}" >/dev/null

    wait_ready matrix-test-app "http://matrix-test-app:8080/api/laravel/json"

    local ljson lcache1 lcache2 lstats lctx
    ljson="$(curl_net "http://matrix-test-app:8080/api/laravel/json")"
    assert_contains "${ljson}" '"framework":"laravel"' "Laravel ${laravel_ver}/PHP ${php_ver} json"
    assert_contains "${ljson}" "\"version\":\"${laravel_ver}." "Laravel ${laravel_ver}/PHP ${php_ver} version"
    assert_contains "${ljson}" "\"php_version\":\"${php_ver}." "Laravel ${laravel_ver}/PHP ${php_ver} php_version"

    assert_contains "$(curl_net "http://matrix-test-app:8080/api/laravel/model-file")" "/bootstrap/cache/oxide/" "Laravel ${laravel_ver}/PHP ${php_ver} sync compiled classes"

    lcache1="$(curl_net -i "http://matrix-test-app:8080/api/cached/laravel")"
    assert_contains "${lcache1}" 'x-oxide-cache: MISS' "Laravel ${laravel_ver}/PHP ${php_ver} cache MISS"
    lcache2="$(curl_net -i "http://matrix-test-app:8080/api/cached/laravel")"
    assert_contains "${lcache2}" 'x-oxide-cache: HIT' "Laravel ${laravel_ver}/PHP ${php_ver} cache HIT"

    lstats="$(curl_net "http://matrix-test-app:9090/_oxide/stats")"
    assert_contains "${lstats}" "\"php_version\":\"${php_ver}." "Laravel ${laravel_ver}/PHP ${php_ver} stats"

    lctx="$(docker exec matrix-curl sh -c 'for i in $(seq 1 24); do curl -sS "http://matrix-test-app:8080/api/laravel/context?user=u$i" & done; wait')"
    if [[ "$(grep -o isolated <<<"${lctx}" | wc -l | tr -d ' ')" != 24 || "${lctx}" == *leaked* ]]; then
        echo "ASSERTION FAILED (Laravel ${laravel_ver}/PHP ${php_ver} sync request isolation): ${lctx}"
        return 1
    fi

    verify_after_response "Laravel ${laravel_ver}/PHP ${php_ver} sync"
    verify_livewire "Laravel ${laravel_ver}/PHP ${php_ver} sync"
    verify_left_behind "Laravel ${laravel_ver}/PHP ${php_ver} sync"
    assert_contains "$(curl_net -i "http://matrix-test-app:8080/storage/upload.txt")" "accept-ranges: bytes" "Laravel ${laravel_ver}/PHP ${php_ver} file behind storage:link"
    verify_late_view "Laravel ${laravel_ver}/PHP ${php_ver} sync"

    assert_no_php_errors matrix-test-app "Laravel ${laravel_ver} / PHP ${php_ver} sync worker"
    docker rm -f matrix-test-app >/dev/null

    # 2. Verify Async Fiber + Non-blocking Http::get() Laravel Worker
    docker run -d --name matrix-test-app --network "${NET_NAME}" \
        -e OXIDE_WORKERS=2 \
        -e OXIDE_SCRIPT=/app/laravel-async-worker.php \
        -e OXIDE_MAX_FIBERS=32 \
        -e BENCH_RUNTIME=oxidephp-fibers \
        -e UPSTREAM_URL=http://matrix-mock-upstream:9000/users/42 \
        "${laravel_img}" >/dev/null

    wait_ready matrix-test-app "http://matrix-test-app:8080/api/laravel/json"

    local lajson laio
    lajson="$(curl_net "http://matrix-test-app:8080/api/laravel/json")"
    assert_contains "${lajson}" "\"version\":\"${laravel_ver}." "Laravel ${laravel_ver}/PHP ${php_ver} async json"

    assert_contains "$(curl_net "http://matrix-test-app:8080/api/laravel/model-file")" "/bootstrap/cache/oxide/" "Laravel ${laravel_ver}/PHP ${php_ver} async compiled classes"

    laio="$(curl_net "http://matrix-test-app:8080/api/laravel/io")"
    assert_contains "${laio}" '"name":"Alice"' "Laravel ${laravel_ver}/PHP ${php_ver} async Http::get()"
    assert_contains "${laio}" "\"version\":\"${laravel_ver}." "Laravel ${laravel_ver}/PHP ${php_ver} async version"
    assert_contains "${laio}" "\"php_version\":\"${php_ver}." "Laravel ${laravel_ver}/PHP ${php_ver} async php_version"

    lctx="$(docker exec matrix-curl sh -c 'for i in $(seq 1 24); do curl -sS "http://matrix-test-app:8080/api/laravel/context?user=u$i" & done; wait')"
    if [[ "$(grep -o isolated <<<"${lctx}" | wc -l | tr -d ' ')" != 24 || "${lctx}" == *leaked* ]]; then
        echo "ASSERTION FAILED (Laravel ${laravel_ver}/PHP ${php_ver} async request isolation): ${lctx}"
        return 1
    fi

    verify_after_response "Laravel ${laravel_ver}/PHP ${php_ver} async"
    verify_livewire "Laravel ${laravel_ver}/PHP ${php_ver} async"
    verify_left_behind "Laravel ${laravel_ver}/PHP ${php_ver} async"
    verify_late_view "Laravel ${laravel_ver}/PHP ${php_ver} async"

    assert_no_php_errors matrix-test-app "Laravel ${laravel_ver} / PHP ${php_ver} async worker"
    docker rm -f matrix-test-app >/dev/null

    # 3. Verify the same app as one file
    "${ROOT_DIR}/scripts/verify-onefile.sh" "${laravel_img}"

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
