#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RESULTS_DIR="${ROOT_DIR}/benchmarks/results"
mkdir -p "${RESULTS_DIR}"

CPUS="${BENCH_CPUS:-2}"
MEMORY="${BENCH_MEMORY:-512m}"
WORKERS="${BENCH_WORKERS:-4}"
DURATION="${BENCH_DURATION:-10s}"
CONCURRENCY="${BENCH_CONCURRENCY:-64}"
NET_NAME="runtime-bench-net"

cleanup() {
    docker rm -f bench-rust bench-frankenphp bench-laravel-rust bench-laravel-frankenphp bench-laravel-classic >/dev/null 2>&1 || true
    docker network rm "${NET_NAME}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "=== Building Docker images ==="
docker build -f "${ROOT_DIR}/docker/Dockerfile.runtime" -t rust-php-runtime:latest "${ROOT_DIR}"
docker build -f "${ROOT_DIR}/docker/Dockerfile.bench-frankenphp" -t bench-frankenphp:latest "${ROOT_DIR}"
docker build -f "${ROOT_DIR}/docker/Dockerfile.laravel-rust" -t bench-laravel-rust:latest "${ROOT_DIR}"
docker build -f "${ROOT_DIR}/docker/Dockerfile.laravel-frankenphp" -t bench-laravel-frankenphp:latest "${ROOT_DIR}"

echo ""
echo "=== Image Sizes ==="
for img in rust-php-runtime:latest bench-frankenphp:latest bench-laravel-rust:latest bench-laravel-frankenphp:latest; do
    docker image inspect --format '{{index .RepoTags 0}} -> {{.Size}} bytes' "$img" \
        | awk '{printf "%-36s %.1f MB\n", $1, $3/1048576}'
done

cleanup
docker network create "${NET_NAME}" >/dev/null

# Pull HTTP load generator image (oha)
OHA_IMAGE="ghcr.io/hatoo/oha:latest"
docker pull "${OHA_IMAGE}" >/dev/null 2>&1 || true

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
    local url="$3"
    shift 3
    local extra_args=("$@")

    echo ""
    echo "------------------------------------------------------------"
    echo "BENCHMARK: ${label}"
    echo "URL: ${url} | Concurrency: ${CONCURRENCY} | Duration: ${DURATION} ${extra_args[*]:+Flags: ${extra_args[*]}}"
    echo "------------------------------------------------------------"

    # Warm-up (2s)
    docker run --rm --network "${NET_NAME}" "${OHA_IMAGE}" \
        -z 2s -c 16 --no-tui ${extra_args[@]+"${extra_args[@]}"} "${url}" >/dev/null 2>&1 || true

    local mem_before
    mem_before="$(docker stats --no-stream --format '{{.MemUsage}}' "${container}")"

    local out_file="${RESULTS_DIR}/$(echo "${label}" | tr ' /:' '___').txt"
    docker run --rm --network "${NET_NAME}" "${OHA_IMAGE}" \
        -z "${DURATION}" -c "${CONCURRENCY}" --no-tui ${extra_args[@]+"${extra_args[@]}"} "${url}" | tee "${out_file}"

    local mem_after
    mem_after="$(docker stats --no-stream --format '{{.MemUsage}}' "${container}")"
    echo "Container Memory (before -> after): ${mem_before} -> ${mem_after}"
}

SKIP_PURE_PHP="${BENCH_SKIP_PURE_PHP:-0}"
if [ "${SKIP_PURE_PHP}" != "1" ]; then
echo ""
echo "=== Starting Pure-PHP Worker Containers (${CPUS} vCPU, ${MEMORY} RAM, ${WORKERS} workers) ==="
docker run -d --name bench-rust --network "${NET_NAME}" \
    --cpus="${CPUS}" --memory="${MEMORY}" \
    -e RUNTIME_ADMIN_LISTEN=0.0.0.0:9090 \
    -e RUNTIME_CACHE_PREFIXES=/api/cached \
    rust-php-runtime:latest >/dev/null

docker run -d --name bench-frankenphp --network "${NET_NAME}" \
    --cpus="${CPUS}" --memory="${MEMORY}" \
    -e FRANKENPHP_THREADS="${WORKERS}" \
    -e FRANKENPHP_WORKERS="${WORKERS}" \
    bench-frankenphp:latest >/dev/null

wait_ready bench-rust "http://bench-rust:8080/healthz"
wait_ready bench-frankenphp "http://bench-frankenphp:8080/api/json"

run_case "1a_pure_php_json_rust" bench-rust "http://bench-rust:8080/api/json"
run_case "1b_pure_php_json_frankenphp" bench-frankenphp "http://bench-frankenphp:8080/api/json"

run_case "2a_pure_php_compute_rust" bench-rust "http://bench-rust:8080/api/compute"
run_case "2b_pure_php_compute_frankenphp" bench-frankenphp "http://bench-frankenphp:8080/api/compute"

run_case "3a_edge_cached_rust" bench-rust "http://bench-rust:8080/api/cached/json"
run_case "3b_edge_healthz_rust" bench-rust "http://bench-rust:8080/healthz"

run_case "3c_stampede_singleflight_rust" bench-rust "http://bench-rust:8080/api/stampede" -H "Accept-Encoding: zstd"
run_case "3d_stampede_frankenphp" bench-frankenphp "http://bench-frankenphp:8080/api/stampede"

run_case "3e_large_zstd_rust" bench-rust "http://bench-rust:8080/api/large" -H "Accept-Encoding: zstd"
run_case "3f_large_gzip_rust" bench-rust "http://bench-rust:8080/api/large" -H "Accept-Encoding: gzip"
run_case "3g_large_raw_frankenphp" bench-frankenphp "http://bench-frankenphp:8080/api/large"
run_case "3h_sse_stream_rust" bench-rust "http://bench-rust:8080/api/stream"

echo "=== Runtime Live Stats (Rust Pure-PHP) ==="
docker run --rm --network "${NET_NAME}" curlimages/curl:8.11.1 -s "http://bench-rust:9090/_runtime/stats"
echo ""

docker rm -f bench-rust bench-frankenphp >/dev/null 2>&1 || true
fi

echo ""
echo "=== Starting Real Laravel Containers (${CPUS} vCPU, ${MEMORY} RAM, ${WORKERS} workers) ==="
docker run -d --name bench-laravel-rust --network "${NET_NAME}" \
    --cpus="${CPUS}" --memory="${MEMORY}" \
    -e RUNTIME_ADMIN_LISTEN=0.0.0.0:9090 \
    -e RUNTIME_CACHE_PREFIXES=/api/cached \
    bench-laravel-rust:latest >/dev/null

docker run -d --name bench-laravel-frankenphp --network "${NET_NAME}" \
    --cpus="${CPUS}" --memory="${MEMORY}" \
    bench-laravel-frankenphp:latest >/dev/null

docker run -d --name bench-laravel-classic --network "${NET_NAME}" \
    --cpus="${CPUS}" --memory="${MEMORY}" \
    -e BENCH_RUNTIME=frankenphp-classic \
    bench-laravel-frankenphp:latest \
    frankenphp php-server --listen :8080 --root /var/www/laravel/public >/dev/null

wait_ready bench-laravel-rust "http://bench-laravel-rust:8080/api/laravel/json"
wait_ready bench-laravel-frankenphp "http://bench-laravel-frankenphp:8080/api/laravel/json"
wait_ready bench-laravel-classic "http://bench-laravel-classic:8080/api/laravel/json"

run_case "4a_laravel_json_rust_zero_octane" bench-laravel-rust "http://bench-laravel-rust:8080/api/laravel/json"
run_case "4b_laravel_json_frankenphp_octane" bench-laravel-frankenphp "http://bench-laravel-frankenphp:8080/api/laravel/json"
run_case "4c_laravel_json_frankenphp_classic" bench-laravel-classic "http://bench-laravel-classic:8080/api/laravel/json"
run_case "5a_laravel_edge_cached_rust" bench-laravel-rust "http://bench-laravel-rust:8080/api/cached/laravel"

echo ""
echo "=== Runtime Live Stats (Rust Laravel) ==="
docker run --rm --network "${NET_NAME}" curlimages/curl:8.11.1 -s "http://bench-laravel-rust:9090/_runtime/stats"
echo ""
echo "Done! Raw outputs saved to ${RESULTS_DIR}"
