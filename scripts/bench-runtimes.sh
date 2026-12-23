#!/usr/bin/env bash
set -euo pipefail

# Fair, reproducible raw-PHP benchmark comparing OxidePHP against modern PHP runtimes:
#   - OxidePHP (Blood + embedded PGO ZTS libphp)
#   - FrankenPHP (Worker Mode, Caddy + ZTS libphp)
#   - Swoole (Swoole HTTP Server)
#   - RoadRunner (Go HTTP server + Goridge PHP worker pool)
#   - Nginx + PHP-FPM (Classic baseline, tuned pm=static + Unix socket)
#
# All runtimes use PHP 8.4, 4 PHP workers, --cpus=4, OPcache + tracing JIT, and access logs off.

OXIDE_IMAGE="${OXIDE_IMAGE:-oxidephp:php8.4}"
FRANKEN_IMAGE="${FRANKEN_IMAGE:-dunglas/frankenphp:1-php8.4-bookworm}"
SWOOLE_IMAGE="${SWOOLE_IMAGE:-phpswoole/swoole:php8.4}"
RR_IMAGE="${RR_IMAGE:-bench-roadrunner:php8.4}"
FPM_IMAGE="${FPM_IMAGE:-serversideup/php:8.4-fpm-nginx}"
OHA_IMAGE="${OHA_IMAGE:-ghcr.io/hatoo/oha:latest}"
CURL_IMAGE="${CURL_IMAGE:-curlimages/curl:8.11.1}"

SERVER_CPUS="${SERVER_CPUS:-4}"
WORKERS="${WORKERS:-4}"
HTTP_THREADS="${HTTP_THREADS:-2}"
CONCURRENCY="${CONCURRENCY:-64}"
DURATION="${DURATION:-10s}"
WARMUP="${WARMUP:-3s}"

OUT_BASE="${1:-/tmp/oxide-runtimes-bench}"
NET_NAME="oxide-rt-bench-net"
STAGE_DIR="/tmp/oxide-rt-bench-stage"

cleanup() {
    docker rm -f \
        bench-oxide \
        bench-franken \
        bench-swoole \
        bench-roadrunner \
        bench-fpm >/dev/null 2>&1 || true
    docker network rm "$NET_NAME" >/dev/null 2>&1 || true
}
trap cleanup EXIT

cleanup
rm -rf "$OUT_BASE" "$STAGE_DIR"
mkdir -p "$OUT_BASE" "$STAGE_DIR"/{common,franken,swoole,roadrunner,fpm}
docker network create "$NET_NAME" >/dev/null

# ---------------------------------------------------------------------------
# 1. Shared OPcache + Tracing JIT config (identical across all runtimes)
# ---------------------------------------------------------------------------
cat > "$STAGE_DIR/common/99-bench-opcache.ini" <<'INI'
expose_php=0
memory_limit=256M
date.timezone=UTC
zend.assertions=-1
opcache.enable=1
opcache.enable_cli=1
opcache.validate_timestamps=0
opcache.enable_file_override=1
opcache.memory_consumption=192
opcache.interned_strings_buffer=32
opcache.max_accelerated_files=20000
opcache.jit=tracing
opcache.jit_buffer_size=64M
INI

# ---------------------------------------------------------------------------
# 2. Shared pure-PHP business logic (identical payload & compute across all 5)
# ---------------------------------------------------------------------------
cat > "$STAGE_DIR/common/app_logic.php" <<'PHP'
<?php
declare(strict_types=1);

function bench_build_large_payload(string $runtime): string
{
    return json_encode([
        'runtime' => $runtime,
        'records' => array_map(
            static fn (int $i): array => [
                'id' => $i,
                'uuid' => sprintf('00000000-0000-4000-8000-%012d', $i),
                'name' => "Service Record #{$i}",
                'region' => ($i % 2 === 0) ? 'us-east-1' : 'eu-west-1',
                'status' => ($i % 5 === 0) ? 'degraded' : 'healthy',
                'tags' => ['docker', 'linux', 'php', $runtime],
            ],
            range(1, 50)
        ),
    ], JSON_THROW_ON_ERROR);
}

function bench_handle(string $runtime, string $path, string $method, int $counter, float $bootedAt, string $largePayload): array
{
    if ($path === '/api/json') {
        return [
            200,
            'application/json',
            json_encode([
                'runtime' => $runtime,
                'php_version' => PHP_VERSION,
                'path' => $path,
                'method' => $method,
                'handled_on_worker' => $counter,
                'uptime_ms' => (int) ((microtime(true) - $bootedAt) * 1000),
                'items' => [
                    ['id' => 1, 'name' => 'Alpha', 'active' => true],
                    ['id' => 2, 'name' => 'Beta', 'active' => true],
                    ['id' => 3, 'name' => 'Gamma', 'active' => false],
                ],
            ], JSON_THROW_ON_ERROR),
        ];
    }

    if ($path === '/api/compute') {
        $sum = 0;
        for ($i = 1; $i <= 5000; $i++) {
            $sum += ($i * 31) ^ ($i >> 1);
        }
        return [
            200,
            'application/json',
            json_encode(['runtime' => $runtime, 'sum' => $sum], JSON_THROW_ON_ERROR),
        ];
    }

    if ($path === '/api/large') {
        return [200, 'application/json', $largePayload];
    }

    return [404, 'application/json', '{"error":"not_found"}'];
}
PHP

# ---------------------------------------------------------------------------
# 3. FrankenPHP Worker Mode files
# ---------------------------------------------------------------------------
cat > "$STAGE_DIR/franken/Caddyfile" <<CADDY
{
    auto_https off
    admin off
    frankenphp {
        num_threads ${WORKERS}
    }
}

:8080 {
    encode gzip
    root * /app
    rewrite * /index.php
    php_server {
        worker /app/index.php ${WORKERS}
    }
}
CADDY

cat > "$STAGE_DIR/franken/index.php" <<'PHP'
<?php
declare(strict_types=1);
require_once '/app/app_logic.php';

$bootedAt = microtime(true);
$counter = 0;
$largePayload = bench_build_large_payload('frankenphp');

$handler = static function () use ($bootedAt, &$counter, $largePayload): void {
    $counter++;
    $uri = $_SERVER['REQUEST_URI'] ?? '/';
    $qpos = strpos($uri, '?');
    $path = $qpos === false ? $uri : substr($uri, 0, $qpos);
    $method = $_SERVER['REQUEST_METHOD'] ?? 'GET';

    [$status, $ct, $body] = bench_handle('frankenphp', $path, $method, $counter, $bootedAt, $largePayload);
    http_response_code($status);
    header('Content-Type: ' . $ct);
    echo $body;
};

while (\frankenphp_handle_request($handler)) {
    // Keep serving requests
}
PHP

# ---------------------------------------------------------------------------
# 4. Swoole HTTP Server worker
# ---------------------------------------------------------------------------
cat > "$STAGE_DIR/swoole/server.php" <<PHP
<?php
declare(strict_types=1);
require_once '/app/app_logic.php';

\$server = new Swoole\Http\Server('0.0.0.0', 8080);
\$server->set([
    'worker_num' => ${WORKERS},
    'reactor_num' => ${HTTP_THREADS},
    'enable_coroutine' => false,
    'http_compression' => true,
    'http_compression_level' => 1, // same level as OxidePHP
    'open_tcp_nodelay' => true,
    'log_level' => SWOOLE_LOG_ERROR,
]);

\$bootedAt = 0.0;
\$counter = 0;
\$largePayload = '';

\$server->on('workerStart', static function () use (&\$bootedAt, &\$counter, &\$largePayload): void {
    \$bootedAt = microtime(true);
    \$counter = 0;
    \$largePayload = bench_build_large_payload('swoole');
});

\$server->on('request', static function (Swoole\Http\Request \$req, Swoole\Http\Response \$res) use (&\$bootedAt, &\$counter, &\$largePayload): void {
    \$counter++;
    \$path = \$req->server['request_uri'] ?? '/';
    \$method = \$req->server['request_method'] ?? 'GET';

    [\$status, \$ct, \$body] = bench_handle('swoole', \$path, \$method, \$counter, \$bootedAt, \$largePayload);
    \$res->status(\$status);
    \$res->header('Content-Type', \$ct);
    \$res->end(\$body);
});

\$server->start();
PHP

# ---------------------------------------------------------------------------
# 5. RoadRunner (build cached PHP 8.4 + rr + spiral/roadrunner-http image)
# ---------------------------------------------------------------------------
cat > "$STAGE_DIR/roadrunner/.rr.yaml" <<YAML
version: '3'
server:
  command: "php /app/worker.php"
http:
  address: 0.0.0.0:8080
  middleware: ["compression"]
  pool:
    num_workers: ${WORKERS}
    supervisor:
      max_worker_memory: 256
logs:
  level: error
YAML

cat > "$STAGE_DIR/roadrunner/worker.php" <<'PHP'
<?php
declare(strict_types=1);
require_once '/app/vendor/autoload.php';
require_once '/app/app_logic.php';

use Nyholm\Psr7\Factory\Psr17Factory;
use Nyholm\Psr7\Response;
use Spiral\RoadRunner\Http\PSR7Worker;
use Spiral\RoadRunner\Worker;

$worker = Worker::create();
$psrFactory = new Psr17Factory();
$psr7 = new PSR7Worker($worker, $psrFactory, $psrFactory, $psrFactory);

$bootedAt = microtime(true);
$counter = 0;
$largePayload = bench_build_large_payload('roadrunner');

while (true) {
    try {
        $req = $psr7->waitRequest();
        if ($req === null) {
            break;
        }
    } catch (\Throwable $e) {
        $psr7->respond(new Response(400));
        continue;
    }

    $counter++;
    $path = $req->getUri()->getPath();
    $method = $req->getMethod();

    [$status, $ct, $body] = bench_handle('roadrunner', $path, $method, $counter, $bootedAt, $largePayload);
    $psr7->respond(new Response($status, ['Content-Type' => $ct], $body));
}
PHP

if ! docker image inspect "$RR_IMAGE" >/dev/null 2>&1; then
    echo "Building RoadRunner benchmark image (${RR_IMAGE})..."
    cat > "$STAGE_DIR/roadrunner/Dockerfile" <<'DOCKERFILE'
FROM ghcr.io/roadrunner-server/roadrunner:latest AS rr
FROM composer:2 AS composer
FROM php:8.4-cli

RUN apt-get update && apt-get install -y --no-install-recommends unzip \
    && rm -rf /var/lib/apt/lists/* \
    && docker-php-ext-install -j"$(nproc)" sockets opcache
COPY --from=rr /usr/bin/rr /usr/local/bin/rr
COPY --from=composer /usr/bin/composer /usr/bin/composer

WORKDIR /app
RUN composer require --no-interaction --optimize-autoloader \
    spiral/roadrunner-http nyholm/psr7
DOCKERFILE
    docker build -q -t "$RR_IMAGE" "$STAGE_DIR/roadrunner" >/dev/null
fi

# ---------------------------------------------------------------------------
# 6. Nginx + PHP-FPM (tuned pm=static, Unix socket, fastcgi_keep_conn, gzip)
# ---------------------------------------------------------------------------
cat > "$STAGE_DIR/fpm/nginx.conf" <<NGINX
worker_processes ${HTTP_THREADS};
pid /tmp/nginx.pid;
error_log /dev/stderr error;
daemon off;

events {
    worker_connections 4096;
    multi_accept on;
}

http {
    access_log off;
    sendfile on;
    tcp_nopush on;
    tcp_nodelay on;
    keepalive_timeout 65;
    keepalive_requests 100000;

    gzip on;
    gzip_comp_level 6;
    gzip_min_length 256;
    gzip_types application/json text/plain;

    upstream phpfpm {
        server unix:/tmp/php-fpm.sock;
        keepalive 32;
    }

    server {
        listen 8080;
        root /app;

        location / {
            include /etc/nginx/fastcgi_params;
            fastcgi_keep_conn on;
            fastcgi_param SCRIPT_FILENAME /app/index.php;
            fastcgi_pass phpfpm;
        }
    }
}
NGINX

cat > "$STAGE_DIR/fpm/php-fpm.conf" <<FPM
[global]
pid = /tmp/php-fpm.pid
error_log = /dev/stderr
log_level = error
daemonize = no

[www]
listen = /tmp/php-fpm.sock
listen.mode = 0666
pm = static
pm.max_children = ${WORKERS}
pm.max_requests = 0
access.log = /dev/null
clear_env = no
FPM

# Pre-generate static 8KB payload as a PHP return file so OPcache caches it for PHP-FPM too
python3 - <<PY > "$STAGE_DIR/fpm/large_payload.php"
import json
records = [
    {
        "id": i,
        "uuid": f"00000000-0000-4000-8000-{i:012d}",
        "name": f"Service Record #{i}",
        "region": "us-east-1" if i % 2 == 0 else "eu-west-1",
        "status": "degraded" if i % 5 == 0 else "healthy",
        "tags": ["docker", "linux", "php", "php-fpm"],
    }
    for i in range(1, 51)
]
payload = json.dumps({"runtime": "php-fpm", "records": records}, separators=(",", ":"))
escaped = payload.replace("\\\\", "\\\\\\\\").replace("'", "\\\\'")
print(f"<?php return '{escaped}';")
PY

cat > "$STAGE_DIR/fpm/index.php" <<'PHP'
<?php
declare(strict_types=1);
require_once '/app/app_logic.php';

static $bootedAt = null;
static $counter = 0;
static $largePayload = null;
if ($bootedAt === null) {
    $bootedAt = microtime(true);
    $largePayload = require '/app/large_payload.php';
}
$counter++;

$uri = $_SERVER['REQUEST_URI'] ?? '/';
$qpos = strpos($uri, '?');
$path = $qpos === false ? $uri : substr($uri, 0, $qpos);
$method = $_SERVER['REQUEST_METHOD'] ?? 'GET';

[$status, $ct, $body] = bench_handle('php-fpm', $path, $method, $counter, $bootedAt, $largePayload);
http_response_code($status);
header('Content-Type: ' . $ct);
echo $body;
PHP

# ---------------------------------------------------------------------------
# Benchmark helpers
# ---------------------------------------------------------------------------
run_oha_warmup() {
    local url="$1"
    shift
    docker run --rm --network "$NET_NAME" "$OHA_IMAGE" \
        -z "$WARMUP" -c "$CONCURRENCY" --no-tui "$@" "$url" >/dev/null 2>&1
}

run_oha_json() {
    local url="$1"
    shift
    docker run --rm --network "$NET_NAME" "$OHA_IMAGE" \
        -z "$DURATION" -c "$CONCURRENCY" --no-tui --output-format json "$@" "$url"
}

wait_ready() {
    local cname="$1"
    for _ in $(seq 1 60); do
        if docker run --rm --network "$NET_NAME" "$CURL_IMAGE" -sf "http://${cname}:8080/api/json" >/dev/null 2>&1; then
            return 0
        fi
        sleep 0.25
    done
    echo "ERROR: ${cname} failed to become ready" >&2
    docker logs "$cname" >&2 || true
    return 1
}

verify_endpoints() {
    local cname="$1"
    local label="$2"
    local j c lg
    j=$(docker run --rm --network "$NET_NAME" "$CURL_IMAGE" -sf "http://${cname}:8080/api/json")
    c=$(docker run --rm --network "$NET_NAME" "$CURL_IMAGE" -sf "http://${cname}:8080/api/compute")
    lg=$(docker run --rm --network "$NET_NAME" "$CURL_IMAGE" -sD - -o /dev/null -H "Accept-Encoding: gzip" "http://${cname}:8080/api/large" | tr -d '\r')

    if ! echo "$j" | grep -q '"items"'; then
        echo "ERROR: [${label}] /api/json invalid response: $j" >&2; exit 1
    fi
    if ! echo "$c" | grep -q '"sum":387620960'; then
        echo "ERROR: [${label}] /api/compute invalid response: $c" >&2; exit 1
    fi
    if ! echo "$lg" | grep -qi 'content-encoding:.*gzip'; then
        echo "ERROR: [${label}] /api/large did not return Content-Encoding: gzip:" >&2
        echo "$lg" >&2
        exit 1
    fi
    echo "  [OK] Verified /api/json, /api/compute (sum=387620960), /api/large (gzip)"
}

run_scenarios() {
    local key="$1"
    local label="$2"
    local cname="$3"
    local out_dir="$OUT_BASE/$key"
    mkdir -p "$out_dir"

    wait_ready "$cname"
    sleep 0.5
    verify_endpoints "$cname" "$label"

    docker stats --no-stream --format '{{.MemUsage}}' "$cname" > "${out_dir}/mem_idle.txt"

    local scenarios=(
        "api_json|/api/json|-H Accept-Encoding:identity"
        "api_compute|/api/compute|-H Accept-Encoding:identity"
        "api_large|/api/large|-H Accept-Encoding:identity"
        "large_gzip|/api/large|-H Accept-Encoding:gzip"
    )

    for entry in "${scenarios[@]}"; do
        IFS='|' read -r skey path extra <<< "$entry"
        echo "  -> [${label}] ${skey} (${path} ${extra})..."
        if [ -n "$extra" ]; then
            # shellcheck disable=SC2086
            run_oha_warmup "http://${cname}:8080${path}" $extra
            # shellcheck disable=SC2086
            run_oha_json "http://${cname}:8080${path}" $extra > "${out_dir}/${skey}.json"
        else
            run_oha_warmup "http://${cname}:8080${path}"
            run_oha_json "http://${cname}:8080${path}" > "${out_dir}/${skey}.json"
        fi
    done

    docker stats --no-stream --format '{{.MemUsage}}' "$cname" > "${out_dir}/mem_post.txt"
    docker rm -f "$cname" >/dev/null 2>&1 || true
}

# ---------------------------------------------------------------------------
# Run each runtime sequentially in complete isolation
# ---------------------------------------------------------------------------
echo "=================================================================="
echo "1/5 OxidePHP (${OXIDE_IMAGE}) | cpus=${SERVER_CPUS} workers=${WORKERS} http_threads=${HTTP_THREADS}"
echo "=================================================================="
docker run -d --name bench-oxide \
    --network "$NET_NAME" \
    --cpus="$SERVER_CPUS" \
    -e OXIDE_WORKERS="$WORKERS" \
    -e OXIDE_HTTP_THREADS="$HTTP_THREADS" \
    -e OXIDE_ADMIN_LISTEN="off" \
    -e OXIDE_ACCESS_LOG="off" \
    "$OXIDE_IMAGE" >/dev/null
run_scenarios "oxidephp" "OxidePHP" "bench-oxide"

echo "=================================================================="
echo "2/5 FrankenPHP Worker Mode (${FRANKEN_IMAGE}) | cpus=${SERVER_CPUS} workers=${WORKERS}"
echo "=================================================================="
docker run -d --name bench-franken \
    --network "$NET_NAME" \
    --cpus="$SERVER_CPUS" \
    -v "$STAGE_DIR/common/99-bench-opcache.ini:/usr/local/etc/php/conf.d/99-bench-opcache.ini:ro" \
    -v "$STAGE_DIR/common/app_logic.php:/app/app_logic.php:ro" \
    -v "$STAGE_DIR/franken/index.php:/app/index.php:ro" \
    -v "$STAGE_DIR/franken/Caddyfile:/etc/frankenphp/Caddyfile:ro" \
    "$FRANKEN_IMAGE" >/dev/null
run_scenarios "frankenphp" "FrankenPHP" "bench-franken"

echo "=================================================================="
echo "3/5 Swoole HTTP Server (${SWOOLE_IMAGE}) | cpus=${SERVER_CPUS} workers=${WORKERS}"
echo "=================================================================="
docker run -d --name bench-swoole \
    --network "$NET_NAME" \
    --cpus="$SERVER_CPUS" \
    -v "$STAGE_DIR/common/99-bench-opcache.ini:/usr/local/etc/php/conf.d/99-bench-opcache.ini:ro" \
    -v "$STAGE_DIR/common/app_logic.php:/app/app_logic.php:ro" \
    -v "$STAGE_DIR/swoole/server.php:/app/server.php:ro" \
    "$SWOOLE_IMAGE" php /app/server.php >/dev/null
run_scenarios "swoole" "Swoole" "bench-swoole"

echo "=================================================================="
echo "4/5 RoadRunner (${RR_IMAGE}) | cpus=${SERVER_CPUS} workers=${WORKERS}"
echo "=================================================================="
docker run -d --name bench-roadrunner \
    --network "$NET_NAME" \
    --cpus="$SERVER_CPUS" \
    -v "$STAGE_DIR/common/99-bench-opcache.ini:/usr/local/etc/php/conf.d/99-bench-opcache.ini:ro" \
    -v "$STAGE_DIR/common/app_logic.php:/app/app_logic.php:ro" \
    -v "$STAGE_DIR/roadrunner/worker.php:/app/worker.php:ro" \
    -v "$STAGE_DIR/roadrunner/.rr.yaml:/app/.rr.yaml:ro" \
    "$RR_IMAGE" rr serve -c /app/.rr.yaml >/dev/null
run_scenarios "roadrunner" "RoadRunner" "bench-roadrunner"

echo "=================================================================="
echo "5/5 Nginx + PHP-FPM (${FPM_IMAGE}) | cpus=${SERVER_CPUS} workers=${WORKERS}"
echo "=================================================================="
docker run -d --name bench-fpm \
    --network "$NET_NAME" \
    --cpus="$SERVER_CPUS" \
    --entrypoint sh \
    -v "$STAGE_DIR/common/99-bench-opcache.ini:/usr/local/etc/php/conf.d/99-bench-opcache.ini:ro" \
    -v "$STAGE_DIR/common/app_logic.php:/app/app_logic.php:ro" \
    -v "$STAGE_DIR/fpm/large_payload.php:/app/large_payload.php:ro" \
    -v "$STAGE_DIR/fpm/index.php:/app/index.php:ro" \
    -v "$STAGE_DIR/fpm/nginx.conf:/tmp/nginx.conf:ro" \
    -v "$STAGE_DIR/fpm/php-fpm.conf:/tmp/php-fpm.conf:ro" \
    "$FPM_IMAGE" -c "php-fpm -y /tmp/php-fpm.conf & exec nginx -c /tmp/nginx.conf" >/dev/null
run_scenarios "fpm" "Nginx + PHP-FPM" "bench-fpm"

# ---------------------------------------------------------------------------
# Summary Report
# ---------------------------------------------------------------------------
python3 - "$OUT_BASE" <<'PY'
import json, sys, os

base = sys.argv[1]
runtimes = [
    ("oxidephp", "OxidePHP"),
    ("swoole", "Swoole"),
    ("frankenphp", "FrankenPHP"),
    ("roadrunner", "RoadRunner"),
    ("fpm", "Nginx + PHP-FPM"),
]
scenarios = [
    ("api_json", "GET /api/json (Dynamic JSON)"),
    ("api_compute", "GET /api/compute (5k Loop)"),
    ("api_large", "GET /api/large (~8KB JSON)"),
    ("large_gzip", "GET /api/large (gzip)"),
]

def load_metric(rt, key):
    p = os.path.join(base, rt, f"{key}.json")
    with open(p) as f:
        d = json.load(f)
    s = d["summary"]
    lat = d["latencyPercentiles"]
    codes = d.get("statusCodeDistribution", {})
    ok = codes.get("200", 0)
    real_errs = sum(
        v for k, v in d.get("errorDistribution", {}).items()
        if "deadline" not in k.lower()
    )
    non_200 = sum(v for k, v in codes.items() if k != "200")
    return {
        "rps": s["requestsPerSec"],
        "p50_ms": lat["p50"] * 1000.0,
        "p99_ms": lat["p99"] * 1000.0,
        "errs": real_errs + non_200,
        "avg_bytes": s.get("sizePerSec", 0.0) / max(s["requestsPerSec"], 1.0),
    }

print("\n==================== RAW PHP RUNTIME BENCHMARK ====================")
for skey, slabel in scenarios:
    print(f"\n### {slabel}")
    print(f"{'Runtime':<18} | {'Req/sec':>10} | {'p50':>8} | {'p99':>8} | {'Avg B':>6} | {'vs FPM':>8} | {'Errors':>6}")
    print("-" * 82)
    fpm_rps = load_metric("fpm", skey)["rps"]
    for rkey, rlabel in runtimes:
        m = load_metric(rkey, skey)
        mult = m["rps"] / fpm_rps if fpm_rps > 0 else 0.0
        print(f"{rlabel:<18} | {m['rps']:10.1f} | {m['p50_ms']:6.2f}ms | {m['p99_ms']:6.2f}ms | {m['avg_bytes']:6.0f} | {mult:6.2f}x | {m['errs']:6d}")

print("\n### Memory Usage (Idle -> Post-Bench)")
print(f"{'Runtime':<18} | {'Idle':>24} | {'Post-Bench':>24}")
print("-" * 74)
for rkey, rlabel in runtimes:
    idle = open(os.path.join(base, rkey, "mem_idle.txt")).read().strip()
    post = open(os.path.join(base, rkey, "mem_post.txt")).read().strip()
    print(f"{rlabel:<18} | {idle:>24} | {post:>24}")
PY
