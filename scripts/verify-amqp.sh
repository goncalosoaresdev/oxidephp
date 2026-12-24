#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NET_NAME="oxidephp-amqp-verify-net"
IMG_NAME="${OXIDE_AMQP_IMAGE:-oxidephp:amqp-verify}"
RMQ_IMAGE="${RMQ_IMAGE:-rabbitmq:3.13-management-alpine}"
CURL_IMAGE="${CURL_IMAGE:-curlimages/curl:8.11.1}"
PHP_VERSION="${PHP_VERSION:-8.3}"
ENABLE_PGO="${ENABLE_PGO:-0}"
SKIP_BUILD="${SKIP_BUILD:-0}"
TMP_DIR="$(mktemp -d)"

cleanup() {
    docker rm -f amqp-curl amqp-http amqp-consumer amqp-rmq >/dev/null 2>&1 || true
    docker network rm "${NET_NAME}" >/dev/null 2>&1 || true
    rm -rf "${TMP_DIR}"
}
trap cleanup EXIT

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

if [[ "${SKIP_BUILD}" != "1" ]]; then
    echo "==> Building OxidePHP runtime image (${IMG_NAME}, PHP ${PHP_VERSION})..."
    docker build \
        -f "${ROOT_DIR}/docker/Dockerfile.runtime" \
        --build-arg PHP_VERSION="${PHP_VERSION}" \
        --build-arg ENABLE_PGO="${ENABLE_PGO}" \
        -t "${IMG_NAME}" \
        "${ROOT_DIR}"
fi

cleanup
mkdir -p "${TMP_DIR}"
docker network create "${NET_NAME}" >/dev/null

echo "==> Starting RabbitMQ (${RMQ_IMAGE}) and curl helper..."
docker run -d --name amqp-rmq --network "${NET_NAME}" \
    -e RABBITMQ_DEFAULT_USER=oxide \
    -e RABBITMQ_DEFAULT_PASS=supersecretpass \
    "${RMQ_IMAGE}" >/dev/null

docker run -d --name amqp-curl --network "${NET_NAME}" --entrypoint sleep "${CURL_IMAGE}" 3600 >/dev/null

curl_net() {
    docker exec amqp-curl curl -sS "$@"
}

rmq_api() {
    local method="$1"
    local path="$2"
    shift 2
    curl_net -u oxide:supersecretpass -X "${method}" -H "content-type: application/json" "$@" \
        "http://amqp-rmq:15672/api${path}"
}

echo "==> Waiting for RabbitMQ Management API..."
ready=0
for _ in $(seq 1 90); do
    if rmq_api GET "/overview" >/dev/null 2>&1; then
        ready=1
        break
    fi
    sleep 0.5
done
if [[ "${ready}" != "1" ]]; then
    echo "ERROR: RabbitMQ failed to become ready"
    docker logs amqp-rmq || true
    exit 1
fi

echo "==> Provisioning exchanges and queues (main + DLX + downstream outbox)..."
rmq_api PUT "/exchanges/%2f/domain.events" -d '{"type":"topic","durable":true}' >/dev/null
rmq_api PUT "/exchanges/%2f/events.dlx" -d '{"type":"fanout","durable":true}' >/dev/null
rmq_api PUT "/queues/%2f/events.dlq" -d '{"durable":true}' >/dev/null
rmq_api POST "/bindings/%2f/e/events.dlx/q/events.dlq" -d '{}' >/dev/null
rmq_api PUT "/queues/%2f/orders.events" -d '{"durable":true,"arguments":{"x-dead-letter-exchange":"events.dlx"}}' >/dev/null
rmq_api POST "/bindings/%2f/e/domain.events/q/orders.events" -d '{"routing_key":"order.#"}' >/dev/null
rmq_api PUT "/queues/%2f/events.out" -d '{"durable":true}' >/dev/null
rmq_api POST "/bindings/%2f/e/domain.events/q/events.out" -d '{"routing_key":"processed.#"}' >/dev/null

cat > "${TMP_DIR}/http-publisher.php" <<'PHP'
<?php
declare(strict_types=1);

$handler = static function (array $req): array {
    if ($req['path'] === '/burst') {
        for ($i = 0; $i < 200; $i++) {
            if (!oxide_amqp_publish('domain.events', 'order.burst', '{"cmd":"quick"}', ['confirm' => $i === 199])) {
                return ['status' => 502, 'headers' => [], 'body' => oxide_amqp_last_error()];
            }
        }
        return ['status' => 200, 'headers' => [], 'body' => 'burst-ok'];
    }
    if ($req['path'] === '/publish') {
        $exchange = (string) ($req['headers']['x-amqp-exchange'] ?? 'domain.events');
        $rk = (string) ($req['headers']['x-amqp-routing-key'] ?? 'order.created');
        $optRaw = (string) ($req['headers']['x-amqp-options'] ?? '{}');
        $options = json_decode($optRaw, true);
        if (!is_array($options)) {
            $options = [];
        }

        $delayMs = (int) ($req['headers']['x-amqp-delay-ms'] ?? 0);
        $ok = $delayMs > 0
            ? oxide_amqp_publish_delayed($exchange, $rk, $req['body'], $delayMs, $options)
            : oxide_amqp_publish($exchange, $rk, $req['body'], $options);
        if (!$ok) {
            return [
                'status' => 502,
                'headers' => ['content-type' => 'application/json'],
                'body' => json_encode(['ok' => false, 'error' => oxide_amqp_last_error()]),
            ];
        }
        return [
            'status' => 200,
            'headers' => ['content-type' => 'application/json'],
            'body' => json_encode(['ok' => true, 'error' => oxide_amqp_last_error()]),
        ];
    }
    return ['status' => 200, 'headers' => ['content-type' => 'text/plain'], 'body' => 'ok'];
};

while (oxide_handle_request($handler)) {}
PHP

cat > "${TMP_DIR}/amqp-consumer.php" <<'PHP'
<?php
declare(strict_types=1);

$handler = static function (array $delivery): string {
    $data = json_decode($delivery['body'], true);
    $cmd = is_array($data) ? (string) ($data['cmd'] ?? 'ack') : 'ack';

    if ($cmd === 'echo') {
        $out = json_encode([
            'queue' => $delivery['queue'],
            'exchange' => $delivery['exchange'],
            'routing_key' => $delivery['routing_key'],
            'redelivered' => $delivery['redelivered'],
            'correlation_id' => $delivery['correlation_id'],
            'message_id' => $delivery['message_id'],
            'type' => $delivery['type'],
            'content_type' => $delivery['content_type'],
            'headers' => $delivery['headers'],
            'id' => $data['id'] ?? null,
        ]);
        if (!oxide_amqp_publish('domain.events', 'processed.echo', (string) $out, [
            'content_type' => 'application/json',
            'correlation_id' => $delivery['correlation_id'],
        ])) {
            throw new \RuntimeException('Downstream publish failed: ' . oxide_amqp_last_error());
        }
        return 'ack';
    }

    if ($cmd === 'quick') {
        usleep(1_000);
        return 'ack';
    }

    if ($cmd === 'nack') {
        return 'nack';
    }

    if ($cmd === 'requeue_once') {
        if (!$delivery['redelivered']) {
            return 'requeue';
        }
        oxide_amqp_publish('domain.events', 'processed.requeued', json_encode([
            'id' => $data['id'] ?? null,
            'redelivered' => $delivery['redelivered'],
        ]), ['content_type' => 'application/json']);
        return 'ack';
    }

    if ($cmd === 'throw') {
        throw new \RuntimeException('Simulated handler crash for poison pill');
    }

    if ($cmd === 'slow_heartbeat') {
        // Sleeps 3.2s while OXIDE_AMQP_HEARTBEAT=2s -> proves consumer thread keeps heartbeats alive
        usleep(3_200_000);
        oxide_amqp_publish('domain.events', 'processed.slow', json_encode([
            'id' => $data['id'] ?? null,
            'ok' => true,
        ]), ['content_type' => 'application/json']);
        return 'ack';
    }

    if ($cmd === 'hang') {
        while (true) {
            usleep(50_000);
        }
    }

    if ($cmd === 'drain_slow') {
        usleep(1_200_000);
        oxide_amqp_publish('domain.events', 'processed.drained', json_encode([
            'id' => $data['id'] ?? null,
            'drained' => true,
        ]), ['content_type' => 'application/json']);
        return 'ack';
    }

    return 'ack';
};

while (oxide_handle_amqp_delivery($handler)) {}
PHP

chmod -R a+rX "${TMP_DIR}"

AMQP_URL="amqp://oxide:supersecretpass@amqp-rmq:5672/%2f"

echo "==> Starting HTTP publisher container + AMQP consumer container..."
docker run -d --name amqp-http --network "${NET_NAME}" \
    -v "${TMP_DIR}/http-publisher.php:/app/http-publisher.php:ro" \
    -e OXIDE_SCRIPT=/app/http-publisher.php \
    -e OXIDE_WORKERS=2 \
    -e OXIDE_AMQP_URL="${AMQP_URL}" \
    "${IMG_NAME}" >/dev/null

docker run -d --name amqp-consumer --network "${NET_NAME}" \
    -v "${TMP_DIR}/amqp-consumer.php:/app/amqp-consumer.php:ro" \
    -e OXIDE_MODE=amqp \
    -e OXIDE_SCRIPT=/app/amqp-consumer.php \
    -e OXIDE_WORKERS=2 \
    -e OXIDE_ADMIN_LISTEN=0.0.0.0:9090 \
    -e OXIDE_AMQP_URL="${AMQP_URL}" \
    -e OXIDE_AMQP_QUEUE=orders.events \
    -e OXIDE_AMQP_PREFETCH=4 \
    -e OXIDE_AMQP_HEARTBEAT=2 \
    -e OXIDE_REQUEST_TIMEOUT=5 \
    -e OXIDE_DRAIN_TIMEOUT=10 \
    -e OXIDE_AMQP_ON_ERROR=nack \
    -e OXIDE_AMQP_ON_TIMEOUT=nack \
    -e OXIDE_LOG_FORMAT=json \
    "${IMG_NAME}" >/dev/null

for pair in "amqp-http|http://amqp-http:8080/healthz" "amqp-consumer|http://amqp-consumer:9090/healthz"; do
    cname="${pair%%|*}"
    url="${pair#*|}"
    ok=0
    for _ in $(seq 1 60); do
        if curl_net -f "${url}" >/dev/null 2>&1; then
            ok=1
            break
        fi
        sleep 0.25
    done
    if [[ "${ok}" != "1" ]]; then
        echo "ERROR: ${cname} did not become ready at ${url}"
        docker logs "${cname}" || true
        exit 1
    fi
done

echo "==> Verifying admin /healthz, /_oxide/stats (password redaction), and /metrics..."
assert_contains "$(curl_net -i "http://amqp-consumer:9090/healthz")" '"status":"ok"' "consumer GET /healthz"
assert_contains "$(curl_net -I "http://amqp-consumer:9090/healthz")" "200 OK" "consumer HEAD /healthz"

stats_json="$(curl_net "http://amqp-consumer:9090/_oxide/stats")"
assert_contains "${stats_json}" '"mode":"amqp"' "stats mode"
assert_contains "${stats_json}" '"connected":true' "stats connected"
assert_contains "${stats_json}" 'oxide:***@amqp-rmq:5672' "stats redacted password"
assert_not_contains "${stats_json}" 'supersecretpass' "stats must not leak raw password"

metrics_txt="$(curl_net "http://amqp-consumer:9090/metrics")"
assert_contains "${metrics_txt}" 'oxide_up 1' "metrics oxide_up"
assert_contains "${metrics_txt}" 'oxide_amqp_connected 1' "metrics connected"

publish_http() {
    local rk="$1"
    local body="$2"
    local opts="${3:-}"
    local delay_ms="${4:-0}"
    if [[ -z "${opts}" ]]; then
        opts='{}'
    fi
    curl_net -w "\n%{http_code}" -X POST \
        -H "content-type: application/json" \
        -H "x-amqp-exchange: domain.events" \
        -H "x-amqp-routing-key: ${rk}" \
        -H "x-amqp-options: ${opts}" \
        -H "x-amqp-delay-ms: ${delay_ms}" \
        -d "${body}" "http://amqp-http:8080/publish"
}

echo "==> Test 0: Unroutable message: error with mandatory=true, accepted silently without it..."
pub_ret="$(publish_http 'nobody.listens' '{"id":1}' '{"mandatory":true}')"
assert_contains "${pub_ret}" '"ok":false' "unroutable mandatory publish must fail"
assert_contains "${pub_ret}" 'unroutable' "unroutable error text"
pub_unr="$(publish_http 'nobody.listens' '{"id":2}')"
assert_contains "${pub_unr}" '"ok":true' "unroutable publish without mandatory"
pub_man="$(publish_http 'processed.mandatory' '{"id":3}' '{"mandatory":true}')"
assert_contains "${pub_man}" '"ok":true' "routable mandatory publish on the same connection"
rmq_api DELETE "/queues/%2f/events.out/contents" >/dev/null

echo "==> Test 0b: Delayed messages arrive on time and a long delay does not hold back a short one..."
peek_out() {
    rmq_api POST "/queues/%2f/events.out/get" -d '{"count":10,"ackmode":"ack_requeue_true","encoding":"auto"}'
}
assert_contains "$(publish_http 'processed.delayed' '{"id":"long"}' '{}' 5000)" '"ok":true' "publish long delay"
assert_contains "$(publish_http 'processed.delayed' '{"id":"short"}' '{}' 1500)" '"ok":true' "publish short delay"
assert_not_contains "$(peek_out)" 'short' "short delay must not arrive early"
sleep 2.5
delayed_out="$(peek_out)"
assert_contains "${delayed_out}" 'short' "short delay arrived"
assert_not_contains "${delayed_out}" 'long' "long delay must not arrive early"
sleep 3
assert_contains "$(peek_out)" 'long' "long delay arrived"
assert_contains "$(publish_http 'processed.delayed' '{}' '{}' 4294967295)" 'too long' "delay above the broker limit must fail"
rmq_api DELETE "/queues/%2f/events.out/contents" >/dev/null

echo "==> Test 0c: The php CLI publishes too, also to a new quorum delay queue..."
cli_out="$(docker run --rm --network "${NET_NAME}" --entrypoint php \
    -e OXIDE_AMQP_URL="${AMQP_URL}" -e OXIDE_AMQP_QUEUE_TYPE=quorum "${IMG_NAME}" -r '
    $ok = oxide_amqp_publish("domain.events", "processed.cli", "now", ["mandatory" => true])
        && oxide_amqp_publish_delayed("domain.events", "processed.cli", "later", 500);
    echo $ok ? "published" : oxide_amqp_last_error(), "\n";
    echo oxide_amqp_publish("domain.events", "nobody.listens", "x", ["mandatory" => true]) ? "BAD" : oxide_amqp_last_error();
')"
assert_contains "${cli_out}" 'published' "CLI publish"
assert_contains "${cli_out}" 'unroutable' "CLI last error"
sleep 1.5
cli_queue="$(peek_out)"
assert_contains "${cli_queue}" '"payload":"now"' "CLI message arrived"
assert_contains "${cli_queue}" '"payload":"later"' "CLI delayed message arrived"
rmq_api DELETE "/queues/%2f/events.out/contents" >/dev/null

echo "==> Test 1: HTTP oxide_amqp_publish() + Consumer ACK + metadata/headers + downstream publish..."
pub1="$(publish_http 'order.created' '{"cmd":"echo","id":101}' '{"content_type":"application/json","correlation_id":"corr-101","message_id":"msg-101","type":"OrderCreated","headers":{"x-trace":"trace-abc","x-tenant":"acme"}}')"
assert_contains "${pub1}" '"ok":true' "publish echo message"

echo "==> Test 2: Explicit NACK -> DLX, REQUEUE -> redelivered ACK, Uncaught Exception -> DLX..."
pub2="$(publish_http 'order.bad' '{"cmd":"nack","id":102}')"
assert_contains "${pub2}" '"ok":true' "publish nack"
pub3="$(publish_http 'order.retry' '{"cmd":"requeue_once","id":103}')"
assert_contains "${pub3}" '"ok":true' "publish requeue_once"
pub4="$(publish_http 'order.crash' '{"cmd":"throw","id":104}' '{"correlation_id":"corr-104","headers":{"traceparent":"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}}')"
assert_contains "${pub4}" '"ok":true' "publish throw"

echo "==> Test 3: Slow job (3.2s) > AMQP heartbeat (2s) stays connected without redelivery..."
pub5="$(publish_http 'order.slow' '{"cmd":"slow_heartbeat","id":105}')"
assert_contains "${pub5}" '"ok":true' "publish slow_heartbeat"

echo "==> Test 4: Infinite-loop job hits OXIDE_REQUEST_TIMEOUT=5s watchdog -> DLX + worker recovery..."
pub6="$(publish_http 'order.hang' '{"cmd":"hang","id":106}')"
assert_contains "${pub6}" '"ok":true' "publish hang"

# Wait for hang job to time out (5s) + slow job (3.2s) to finish
sleep 7

# Verify worker recovered after timeout by processing a fresh echo message
pub7="$(publish_http 'order.after_timeout' '{"cmd":"echo","id":107}' '{"content_type":"application/json","correlation_id":"corr-107"}')"
assert_contains "${pub7}" '"ok":true' "publish post-timeout echo"
sleep 1

echo "==> Checking stats, Prometheus counters, DLQ, and downstream events.out..."
stats_after="$(curl_net "http://amqp-consumer:9090/_oxide/stats")"
echo "    Stats: ${stats_after}"
assert_contains "${stats_after}" '"acked":4' "4 acked (echo 101, requeued 103, slow 105, echo 107)"
assert_contains "${stats_after}" '"nacked":1' "1 explicit nack (102)"
assert_contains "${stats_after}" '"requeued":1' "1 explicit requeue (103 first attempt)"
assert_contains "${stats_after}" '"errors":1' "1 exception error (104)"
assert_contains "${stats_after}" '"timeouts":1' "1 watchdog timeout (106)"
assert_contains "${stats_after}" '"reconnects":0' "connection stayed alive through slow heartbeat job"
assert_contains "${stats_after}" '"ack_errors":0' "zero ack errors"

metrics_after="$(curl_net "http://amqp-consumer:9090/metrics")"
assert_contains "${metrics_after}" 'oxide_amqp_messages_handled_total{outcome="ack"} 4' "prometheus ack counter"
assert_contains "${metrics_after}" 'oxide_amqp_messages_handled_total{outcome="timeout"} 1' "prometheus timeout counter"
# 7 messages, one of them handled twice. One took 3.2 s, and one ran into the 5 s timeout
assert_contains "${metrics_after}" 'oxide_amqp_processing_seconds_count 8' "prometheus processing time"
assert_contains "${metrics_after}" 'oxide_amqp_processing_seconds_bucket{le="2.5"} 6' "prometheus processing time of slow messages"
assert_contains "${metrics_after}" 'oxide_amqp_published_total 4' "prometheus consumer published counter"

# Pop messages from events.dlq (expect 3: nack 102, throw 104, timeout 106)
dlq_msgs="$(rmq_api POST "/queues/%2f/events.dlq/get" -d '{"count":10,"ackmode":"ack_requeue_false","encoding":"auto"}')"
assert_contains "${dlq_msgs}" '\"id\":102' "DLQ has nacked 102"
assert_contains "${dlq_msgs}" '\"id\":104' "DLQ has errored 104"
assert_contains "${dlq_msgs}" '\"id\":106' "DLQ has timed-out 106"

# Pop messages from events.out (expect 4: echo 101, requeued 103, slow 105, echo 107)
out_msgs="$(rmq_api POST "/queues/%2f/events.out/get" -d '{"count":10,"ackmode":"ack_requeue_false","encoding":"auto"}')"
assert_contains "${out_msgs}" 'corr-101' "outbox has correlation_id corr-101"
assert_contains "${out_msgs}" 'trace-abc' "outbox preserved custom AMQP header x-trace"
assert_contains "${out_msgs}" 'OrderCreated' "outbox preserved AMQP property type"
assert_contains "${out_msgs}" '\"id\":103' "outbox has redelivered 103"
assert_contains "${out_msgs}" '\"id\":105' "outbox has slow_heartbeat 105"
assert_contains "${out_msgs}" 'corr-107' "outbox has post-timeout recovered 107"

echo "==> Test 4b: Acks are sent as soon as jobs finish, also with a full prefetch window..."
assert_contains "$(curl_net "http://amqp-http:8080/burst")" 'burst-ok' "publish burst"
# 200 jobs of 1 ms on 2 workers. Acks held back until a 100 ms poll ends would take 5 s (prefetch 4).
sleep 2
assert_contains "$(curl_net "http://amqp-consumer:9090/_oxide/stats")" '"acked":204' "burst acked within 2 s"

echo "==> Test 5: Graceful SIGTERM drain finishes in-flight slow message and ACKs cleanly..."
pub8="$(publish_http 'order.drain' '{"cmd":"drain_slow","id":108}')"
assert_contains "${pub8}" '"ok":true' "publish drain_slow"
sleep 0.3
docker stop -t 10 amqp-consumer >/dev/null
exit_code="$(docker inspect -f '{{.State.ExitCode}}' amqp-consumer)"
if [[ "${exit_code}" != "0" ]]; then
    echo "ASSERTION FAILED (graceful drain): expected exit code 0, got ${exit_code}"
    docker logs amqp-consumer || true
    exit 1
fi

drain_out="$(rmq_api POST "/queues/%2f/events.out/get" -d '{"count":5,"ackmode":"ack_requeue_false","encoding":"auto"}')"
assert_contains "${drain_out}" '\"id\":108' "in-flight drain_slow 108 completed before exit"
assert_contains "${drain_out}" '\"drained\":true' "in-flight drain_slow 108 published result"

# Verify zero leaked/requeued messages remain in orders.events
remaining="$(rmq_api POST "/queues/%2f/orders.events/get" -d '{"count":5,"ackmode":"ack_requeue_false","encoding":"auto"}')"
if [[ "${remaining}" != "[]" ]]; then
    echo "ASSERTION FAILED (graceful drain): expected empty orders.events after drain, got: ${remaining}"
    exit 1
fi

# Verify consumer logs never leaked password
consumer_logs="$(docker logs amqp-consumer 2>&1 || true)"
assert_not_contains "${consumer_logs}" 'supersecretpass' "consumer logs must not leak AMQP password"
if grep -vE '^\{"timestamp":"[^"]+Z","level":"(INFO|WARN|ERROR)",.*\}$' <<<"${consumer_logs}"; then
    echo "ASSERTION FAILED (logs): the lines above are not JSON log lines"
    exit 1
fi
crash_log="$(grep 'Simulated handler crash' <<<"${consumer_logs}")"
assert_contains "${crash_log}" '"level":"ERROR","event":"php"' "level of a failed message"
assert_contains "${crash_log}" '"request_id":"corr-104","trace_id":"0af7651916cd43dd8448eb211c80319c"' "IDs of a failed message"

echo ""
echo "✅ ALL LIVE RABBITMQ / OXIDE-AMQP PRODUCTION CHECKS PASSED!"
