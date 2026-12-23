#!/usr/bin/env bash
set -euo pipefail

RUST_IMAGE="${RUST_IMAGE:-oxidephp-rust:php8.3}"
BLOOD_IMAGE="${BLOOD_IMAGE:-oxidephp:php8.3}"
OHA_IMAGE="${OHA_IMAGE:-ghcr.io/hatoo/oha:latest}"

SERVER_CPUS="${SERVER_CPUS:-4}"
WORKERS="${WORKERS:-4}"
HTTP_THREADS="${HTTP_THREADS:-2}"
CONCURRENCY="${CONCURRENCY:-64}"
DURATION="${DURATION:-8s}"
WARMUP="${WARMUP:-2s}"
NET_NAME="oxide-bench-net"

cleanup() {
    docker rm -f oxide-bench-rust oxide-bench-blood >/dev/null 2>&1 || true
    docker network rm "$NET_NAME" >/dev/null 2>&1 || true
}
trap cleanup EXIT

cleanup
docker network create "$NET_NAME" >/dev/null

run_oha_json() {
    local url="$1"
    shift
    docker run --rm --network "$NET_NAME" "$OHA_IMAGE" \
        -z "$DURATION" -c "$CONCURRENCY" --no-tui --output-format json "$@" "$url"
}

run_oha_warmup() {
    local url="$1"
    shift
    docker run --rm --network "$NET_NAME" "$OHA_IMAGE" \
        -z "$WARMUP" -c "$CONCURRENCY" --no-tui "$@" "$url" >/dev/null 2>&1
}

wait_ready() {
    local name="$1"
    for _ in $(seq 1 50); do
        if docker run --rm --network "$NET_NAME" curlimages/curl:8.11.1 -sf "http://${name}:8080/healthz" >/dev/null 2>&1; then
            return 0
        fi
        sleep 0.2
    done
    echo "ERROR: ${name} failed to become ready" >&2
    docker logs "$name" >&2 || true
    return 1
}

bench_runtime() {
    local label="$1"
    local image="$2"
    local cname="$3"
    local out_dir="$4"

    echo "============================================================"
    echo "Starting ${label} (${image}) | cpus=${SERVER_CPUS} workers=${WORKERS} http_threads=${HTTP_THREADS}"
    echo "============================================================"

    docker run -d --name "$cname" \
        --network "$NET_NAME" \
        --cpus="$SERVER_CPUS" \
        -e OXIDE_WORKERS="$WORKERS" \
        -e OXIDE_HTTP_THREADS="$HTTP_THREADS" \
        -e OXIDE_ADMIN_LISTEN="0.0.0.0:9090" \
        -e OXIDE_ACCESS_LOG="off" \
        "$image" >/dev/null

    wait_ready "$cname"
    sleep 0.5
    docker logs "$cname" | head -n 10

    # Idle RSS before benchmark
    docker stats --no-stream --format '{{.MemUsage}}' "$cname" > "${out_dir}/mem_idle.txt"

    # Prime edge cache for /api/cached/json
    docker run --rm --network "$NET_NAME" curlimages/curl:8.11.1 -sf "http://${cname}:8080/api/cached/json" >/dev/null

    local scenarios=(
        "healthz|/healthz|"
        "api_json|/api/json|"
        "api_compute|/api/compute|"
        "api_cached|/api/cached/json|"
        "large_gzip|/api/large|-H Accept-Encoding:gzip"
        "large_zstd|/api/large|-H Accept-Encoding:zstd"
        "api_stream|/api/stream|"
    )

    for entry in "${scenarios[@]}"; do
        IFS='|' read -r key path extra <<< "$entry"
        echo "  -> [${label}] ${key} (${path} ${extra})..."
        if [ -n "$extra" ]; then
            # shellcheck disable=SC2086
            run_oha_warmup "http://${cname}:8080${path}" $extra
            # shellcheck disable=SC2086
            run_oha_json "http://${cname}:8080${path}" $extra > "${out_dir}/${key}.json"
        else
            run_oha_warmup "http://${cname}:8080${path}"
            run_oha_json "http://${cname}:8080${path}" > "${out_dir}/${key}.json"
        fi
    done

    docker stats --no-stream --format '{{.MemUsage}}' "$cname" > "${out_dir}/mem_post.txt"
    docker run --rm --network "$NET_NAME" curlimages/curl:8.11.1 -sf "http://${cname}:9090/_oxide/stats" > "${out_dir}/stats.json" 2>/dev/null || true

    docker rm -f "$cname" >/dev/null 2>&1 || true
}

OUT_BASE="${1:-/tmp/oxide-bench-results}"
rm -rf "$OUT_BASE"
mkdir -p "$OUT_BASE/rust" "$OUT_BASE/blood"

bench_runtime "Rust (legacy/rust-runtime)" "$RUST_IMAGE" "oxide-bench-rust" "$OUT_BASE/rust"
bench_runtime "Blood (OxidePHP main)" "$BLOOD_IMAGE" "oxide-bench-blood" "$OUT_BASE/blood"

python3 - "$OUT_BASE" <<'PY'
import json, sys, os

base = sys.argv[1]
scenarios = [
    ("healthz", "GET /healthz (no PHP)"),
    ("api_json", "GET /api/json (PHP round-trip)"),
    ("api_compute", "GET /api/compute (PHP CPU)"),
    ("api_cached", "GET /api/cached/json (edge HIT)"),
    ("large_gzip", "GET /api/large (gzip)"),
    ("large_zstd", "GET /api/large (zstd)"),
    ("api_stream", "GET /api/stream (SSE)"),
]

def load_metric(side, key):
    p = os.path.join(base, side, f"{key}.json")
    with open(p) as f:
        d = json.load(f)
    s = d["summary"]
    lat = d["latencyPercentiles"]
    codes = d.get("statusCodeDistribution", {})
    ok = codes.get("200", 0)
    total = sum(codes.values()) + sum(d.get("errorDistribution", {}).values())
    return {
        "rps": s["requestsPerSec"],
        "p50_ms": lat["p50"] * 1000.0,
        "p99_ms": lat["p99"] * 1000.0,
        "ok": ok,
        "total": total,
    }

print("\n================ BENCHMARK COMPARISON (Rust vs Blood) ================")
print(f"{'Scenario':<34} | {'Rust RPS':>10} | {'Blood RPS':>10} | {'Delta':>8} | {'Rust p99':>9} | {'Blood p99':>9}")
print("-" * 96)
for key, label in scenarios:
    r = load_metric("rust", key)
    b = load_metric("blood", key)
    delta = ((b["rps"] - r["rps"]) / r["rps"] * 100.0) if r["rps"] > 0 else 0.0
    err_note = ""
    if r["ok"] != r["total"] or b["ok"] != b["total"]:
        err_note = f"  [ERR r:{r['ok']}/{r['total']} b:{b['ok']}/{b['total']}]"
    print(
        f"{label:<34} | {r['rps']:10.1f} | {b['rps']:10.1f} | {delta:+7.1f}% | {r['p99_ms']:7.2f}ms | {b['p99_ms']:7.2f}ms{err_note}"
    )

print("\nMemory (idle -> post-bench):")
for side in ("rust", "blood"):
    idle = open(os.path.join(base, side, "mem_idle.txt")).read().strip()
    post = open(os.path.join(base, side, "mem_post.txt")).read().strip()
    stats_p = os.path.join(base, side, "stats.json")
    rss_info = ""
    if os.path.exists(stats_p) and os.path.getsize(stats_p) > 0:
        try:
            st = json.load(open(stats_p))
            rss_mb = st.get("process_rss_bytes", 0) / (1024 * 1024)
            rss_info = f" (stats RSS: {rss_mb:.1f} MiB)"
        except Exception:
            pass
    print(f"  {side:<6}: idle={idle}  post={post}{rss_info}")
PY
