#!/usr/bin/env bash
# Prints the cache tag of the `toolchain` stage in docker/Dockerfile.runtime (PHP + phpredis + Blood).
#
# Usage: scripts/ci-toolchain-key.sh <php-version> <enable-pgo 0|1> <amd64|arm64>
#
# The tag is a hash of everything that goes into the stage, so each distinct toolchain has its own
# cache entry and branches cannot overwrite each other's.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
php="$1" pgo="$2" arch="$3"

base_image() { # current registry manifest of a base image (it changes when the image is updated)
    local try
    for try in 1 2 3; do
        docker buildx imagetools inspect --raw "$1" && return 0
        sleep $((try * 3))
    done
    return 1
}

grep -q '^# END OF TOOLCHAIN' docker/Dockerfile.runtime
suite="$(sed -n 's/^ARG DEBIAN_SUITE=//p' docker/Dockerfile.runtime | head -1)"
debian="$(base_image "debian:${suite}-slim")"
php_src="$(base_image "php:${php}-zts-${suite}")"
hash="$({
    printf '%s\n' "${php}" "${pgo}" "${arch}" "${debian}" "${php_src}"
    sed '/^# END OF TOOLCHAIN/,$d' docker/Dockerfile.runtime
    cat docker/pgo-train.php docker/php-cli-shared.c package.blood package.lock
} | sha256sum | cut -c1-16)"
echo "toolchain-php${php}-pgo${pgo}-${arch}-${hash}"
