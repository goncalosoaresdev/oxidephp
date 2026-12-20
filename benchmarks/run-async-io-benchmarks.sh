#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RESULTS_DIR="${ROOT_DIR}/benchmarks/results"
mkdir -p "${RESULTS_DIR}"

CPUS="${BENCH_CPUS:-2}"
MEMORY="${BENCH_MEMORY:-512m}"
DURATION="${BENCH_DURATION:-10s}"
UPSTREAM_DELAY_MS="${BENCH_UPSTREAM_DELAY_MS:-20}"
NET_NAME="runtime-async-bench-net"
OHA_IMAGE="ghcr.io/hatoo/oha:latest"

cleanup() {
    docker rm -f mock-upstream bench-rust-fibers bench-frankenphp-io bench-laravel-fibers bench-laravel-octane-io >/dev/null 2>&1 || true
    docker network rm "${NET_NAME}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "=== Building Docker images (PGO libphp is cached) ==="
docker build -f "${ROOT_DIR}/docker/Dockerfile.runtime" -t rust-php-runtime:latest "${ROOT_DIR}"
docker build -f "${ROOT_DIR}/docker/Dockerfile.bench-frankenphp" -t bench-frankenphp:latest "${ROOT_DIR}"
docker build -f "${ROOT_DIR}/docker/Dockerfile.laravel-rust" -t bench-laravel-rust:latest "${ROOT_DIR}"
docker build -f "${ROOT_DIR}/docker/Dockerfile.laravel-frankenphp" -t bench-laravel-frankenphp:latest "${ROOT_DIR}"

cleanup
docker network create "${NET_NAME}" >/dev/null

wait_ready() {
    local container="$1"
    local url="$2"
    for _ in $(seq 1 60); do
        if docker run --rm --network "${NET_NAME}" curlimages/curl:8.11.1 -sf "${url}" >/dev/null 2>&1; then
            return 0
        fi
        sleep 0.5
    done
    echo "ERROR: ${container} failed to become ready at ${url}"
    docker logs "${container}" || true
    return 1
}

run_case() {
    local label="$1"
    local container="$2"
    local conc="$3"
    local url="$4"

    echo ""
    echo "------------------------------------------------------------"
    echo "BENCHMARK: ${label}"
    echo "URL: ${url} | Concurrency: ${conc} | Duration: ${DURATION} | Upstream Delay: ${UPSTREAM_DELAY_MS}ms"
    echo "------------------------------------------------------------"

    # Warm-up (2s)
    docker run --rm --network "${NET_NAME}" "${OHA_IMAGE}" \
        -z 2s -c 16 --no-tui "${url}" >/dev/null 2>&1 || true

    local mem_before
    mem_before="$(docker stats --no-stream --format '{{.MemUsage}}' "${container}")"

    local out_file="${RESULTS_DIR}/${label}.txt"
    docker run --rm --network "${NET_NAME}" "${OHA_IMAGE}" \
        -z "${DURATION}" -c "${conc}" --no-tui "${url}" | tee "${out_file}"

    local mem_after
    mem_after="$(docker stats --no-stream --format '{{.MemUsage}}' "${container}")"
    echo "Container Memory (before -> after): ${mem_before} -> ${mem_after}"
}

echo ""
echo "=== Starting Pure-Tokio Mock Upstream (${UPSTREAM_DELAY_MS}ms simulated RDS/API latency) ==="
docker run -d --name mock-upstream --network "${NET_NAME}" \
    rust-php-runtime:latest \
    --listen 0.0.0.0:9000 \
    --mock-upstream-delay-ms "${UPSTREAM_DELAY_MS}" >/dev/null

wait_ready mock-upstream "http://mock-upstream:9000/users/42"

echo ""
echo "=== Part A: Pure-PHP 20ms HTTP I/O (${CPUS} vCPU, ${MEMORY} RAM) ==="
docker run -d --name bench-rust-fibers --network "${NET_NAME}" \
    --cpus="${CPUS}" --memory="${MEMORY}" \
    -e RUNTIME_ADMIN_LISTEN=0.0.0.0:9090 \
    -e RUNTIME_SCRIPT=/app/async-worker.php \
    -e RUNTIME_MAX_FIBERS=64 \
    -e UPSTREAM_URL=http://mock-upstream:9000/users/42 \
    rust-php-runtime:latest >/dev/null

docker run -d --name bench-frankenphp-io --network "${NET_NAME}" \
    --cpus="${CPUS}" --memory="${MEMORY}" \
    -e FRANKENPHP_THREADS=4 \
    -e FRANKENPHP_WORKERS=4 \
    -e UPSTREAM_URL=http://mock-upstream:9000/users/42 \
    bench-frankenphp:latest >/dev/null

wait_ready bench-rust-fibers "http://bench-rust-fibers:8080/api/io/http"
wait_ready bench-frankenphp-io "http://bench-frankenphp-io:8080/api/io/http"

run_case "A1_pure_php_20ms_http_rust_fibers_c64" bench-rust-fibers 64 "http://bench-rust-fibers:8080/api/io/http"
run_case "A2_pure_php_20ms_http_frankenphp_c64" bench-frankenphp-io 64 "http://bench-frankenphp-io:8080/api/io/http"
run_case "A3_pure_php_20ms_http_rust_fibers_c128" bench-rust-fibers 128 "http://bench-rust-fibers:8080/api/io/http"

echo "=== Runtime Live Stats (Rust Fibers Pure-PHP) ==="
docker run --rm --network "${NET_NAME}" curlimages/curl:8.11.1 -s "http://bench-rust-fibers:9090/_runtime/stats"
echo ""

docker rm -f bench-rust-fibers bench-frankenphp-io >/dev/null 2>&1 || true

echo ""
echo "=== Part B: Real Laravel 12 Http::get() 20ms I/O (${CPUS} vCPU, ${MEMORY} RAM) ==="
docker run -d --name bench-laravel-fibers --network "${NET_NAME}" \
    --cpus="${CPUS}" --memory="${MEMORY}" \
    -e RUNTIME_ADMIN_LISTEN=0.0.0.0:9090 \
    -e RUNTIME_SCRIPT=/app/laravel-async-worker.php \
    -e RUNTIME_MAX_FIBERS=64 \
    -e BENCH_RUNTIME=rust-php-fibers \
    -e UPSTREAM_URL=http://mock-upstream:9000/users/42 \
    bench-laravel-rust:latest >/dev/null

docker run -d --name bench-laravel-octane-io --network "${NET_NAME}" \
    --cpus="${CPUS}" --memory="${MEMORY}" \
    -e BENCH_RUNTIME=frankenphp-octane \
    -e UPSTREAM_URL=http://mock-upstream:9000/users/42 \
    bench-laravel-frankenphp:latest >/dev/null

wait_ready bench-laravel-fibers "http://bench-laravel-fibers:8080/api/laravel/io"
wait_ready bench-laravel-octane-io "http://bench-laravel-octane-io:8080/api/laravel/io"

run_case "B1_laravel_20ms_http_rust_fibers_c64" bench-laravel-fibers 64 "http://bench-laravel-fibers:8080/api/laravel/io"
run_case "B2_laravel_20ms_http_frankenphp_octane_c64" bench-laravel-octane-io 64 "http://bench-laravel-octane-io:8080/api/laravel/io"
run_case "B3_laravel_20ms_http_rust_fibers_c128" bench-laravel-fibers 128 "http://bench-laravel-fibers:8080/api/laravel/io"

echo "=== Runtime Live Stats (Rust Fibers Laravel) ==="
docker run --rm --network "${NET_NAME}" curlimages/curl:8.11.1 -s "http://bench-laravel-fibers:9090/_runtime/stats"
echo ""
echo "Done! Async I/O results saved to ${RESULTS_DIR}"
