#!/usr/bin/env bash
# Runs the integration suites for one already built image (oxidephp:php<version>) side by side.
#
# Usage: scripts/verify-all.sh <php-version> <laravel-version> [amqp]
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
php="$1" laravel="$2" amqp="${3:-}"
logs="$(mktemp -d)"
trap 'rm -rf "${logs}"' EXIT
names=() pids=()

start() { # name, command...
    local name="$1"; shift
    ( SECONDS=0; "$@"; rc=$?; echo "took ${SECONDS}s"; exit "${rc}" ) >"${logs}/${name}" 2>&1 &
    names+=("${name}"); pids+=($!)
}

matrix() { # one after the other: both use the same container names
    SKIP_BUILD=1 PHP_VERSIONS="${php}" LARAVEL_MATRIX="" ./scripts/verify-matrix.sh &&
        PHP_VERSIONS="" LARAVEL_MATRIX="${laravel}:${php}" ./scripts/verify-matrix.sh
}

start matrix-and-laravel matrix
start regressions python3 scripts/verify-regressions.py "oxidephp:php${php}"
if [[ "${amqp}" == "amqp" ]]; then
    start amqp env SKIP_BUILD=1 OXIDE_AMQP_IMAGE="oxidephp:php${php}" ./scripts/verify-amqp.sh
fi

failed=()
for i in "${!pids[@]}"; do
    rc=0; wait "${pids[$i]}" || rc=$?
    [[ "${rc}" == 0 ]] && status=PASS || { status=FAIL; failed+=("${names[$i]}"); }
    # Collapse the logs of passing suites on GitHub, show failing ones in full
    [[ -n "${GITHUB_ACTIONS:-}" && "${rc}" == 0 ]] && echo "::group::${status} ${names[$i]}" || echo "=== ${status} ${names[$i]}"
    cat "${logs}/${names[$i]}"
    [[ -n "${GITHUB_ACTIONS:-}" && "${rc}" == 0 ]] && echo "::endgroup::"
done
if ((${#failed[@]})); then
    echo "FAILED: ${failed[*]}"
    exit 1
fi
echo "All suites passed"
