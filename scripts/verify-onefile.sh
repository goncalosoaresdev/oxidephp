#!/usr/bin/env bash
# Checks `oxide build`: packs the Laravel app of an image into one file and runs it on systems without PHP or glibc.
#
# Usage: scripts/verify-onefile.sh <image> [app directory in the image]
set -euo pipefail
image="$1" app="${2:-/var/www/laravel}"
work="$(mktemp -d)"
chmod 755 "${work}"
id="onefile-$$"
export APP_KEY="base64:MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE=" LOG_CHANNEL=stderr SESSION_DRIVER=array CACHE_STORE=array
export OXIDE_ADMIN_LISTEN=off OXIDE_WORKERS=2
unset OXIDE_HOME OXIDE_SCRIPT

cleanup() {
    docker ps -aq --filter "name=^${id}" | xargs -r docker rm -f >/dev/null 2>&1 || true
    [ -z "$(jobs -p)" ] || kill $(jobs -p) 2>/dev/null || true
    rm -rf "${work}"
}
trap cleanup EXIT

check() { # name, expected text, actual text
    if [[ "$3" != *"$2"* ]]; then
        printf 'FAILED: %s\n  expected: %s\n  got: %s\n' "$1" "$2" "$3"
        exit 1
    fi
    echo "ok: $1"
}

pack() { # name of the file, commands to run before, arguments of oxide build...
    local file="$1"; shift
    docker run --rm -u root -v "${work}:/out" --entrypoint sh "${image}" -c "$1 && oxide build '${app}' --fast -o /out/${file} ${*:2} && chmod a+r /out/${file}"
}

wait_ready() { # url
    local try
    for try in $(seq 300); do curl -sf -m 5 -o /dev/null "$1" && return 0; sleep 0.1; done
    echo "FAILED: $1 does not answer"
    return 1
}

echo "--- Build"
secrets="cd '${app}' && echo 'APP_KEY=secret-in-env' > .env && cp .env .env.production && echo '{}' > auth.json && touch database/dev.sqlite \
    && echo secret-in-config > bootstrap/cache/config.php && echo secret-in-storage > storage/logs/laravel.log && mkdir -p .git && echo x > .git/config"
pack shop-1 "${secrets}" --env GREETING=\'hello world\'
pack shop-2 "echo '<?php return 2;' > '${app}/config/two.php' && cd '${app}' && oxide build --fast -o old && cp /out/shop-1 older && mkdir .oxide"
[ "$(stat -c %a "${work}/shop-1")" = 755 ]

echo "--- Commands"
mkdir "${work}/a" && cd "${work}/a" && cp ../shop-1 shop
check "artisan" "Laravel Framework" "$(./shop artisan --version)"
files="$(echo .oxide/*)/app"
check "no secrets in the file" "none" "$(cd "${files}" && ls -d .env.* auth.json .git bootstrap/cache/config.php database/dev.sqlite 2>/dev/null | grep -v example || echo none)"
check "storage is next to the file, wherever it is started" "${work}/a/storage" "$(cd / && "${work}/a/shop" php -r 'echo realpath("storage");')"
mkdir -p ../bin/phpapps && check "OXIDE_HOME" "${work}/bin/phpapps/storage" "$(OXIDE_HOME=../bin/phpapps ./shop php -r 'echo realpath("storage");')"
check "storage starts empty" "none" "$(grep -rl secret-in-storage storage || echo none)"
check "exit code" "7" "$(./shop php -r 'exit(7);' || echo $?)"
check "arguments and input" '["a b","","*"] in' "$(echo in | ./shop php -r 'echo json_encode(array_slice($argv, 1)), " ", fgets(STDIN);' 'a b' '' '*')"
check "default variable" "hello world" "$(./shop php -r 'echo getenv("GREETING");')"
check "variable from outside" "bye" "$(GREETING=bye ./shop php -r 'echo getenv("GREETING");')"
check "PHP starts itself" "cli jit" "$(./shop php -r 'passthru(PHP_BINARY . " -r " . escapeshellarg("echo PHP_SAPI, opcache_get_status()[\"jit\"][\"on\"] ? \" jit\" : \"\";"));')"
check "PHP starts itself from an odd path" "8." "$(OXIDE_HOME=../bin/phpapps ./shop php -r 'passthru(PHP_BINARY . " -r " . escapeshellarg("echo PHP_VERSION;"));')"
check "programs of the system get a clean environment" "none" "$(./shop php -r 'passthru("env | grep ^LD_ || echo none");')"
check "extra PHP settings" "77M" "$(echo memory_limit=77M > my.ini; PHP_INI_SCAN_DIR="${PWD}" ./shop php -r 'echo ini_get("memory_limit");')"
printf 'APP_KEY=\nDB_CONNECTION=sqlite\n' > .env
check "key:generate writes .env" "APP_KEY=base64:" "$(env -u APP_KEY ./shop artisan key:generate --force >/dev/null; cat .env)"
check "SQLite database" "DONE" "$(DB_CONNECTION=sqlite ./shop artisan migrate --force)"
[ -s storage/database.sqlite ]
check "unknown command" 'unknown command "migrate"' "$(./shop migrate 2>&1 || true)"

echo "--- Updates"
OXIDE_LISTEN=127.0.0.1:18471 ./shop > server.log 2>&1 &
server=$!
wait_ready http://127.0.0.1:18471/api/laravel/json
first="$(ls .oxide)"
echo keep > storage/app/file.txt
cp ../shop-2 shop.new && mv shop.new shop
check "new version" "2" "$(./shop php -r 'echo require "config/two.php";')"
check "earlier files are not packed again" "none" "$(ls -d .oxide/*/app/{old*,.oxide} 2>/dev/null || echo none)"
check "the running version stays" "2" "$(ls .oxide | wc -l)"
check "the running version works" '"framework":"laravel"' "$(curl -sS http://127.0.0.1:18471/api/laravel/json)"
kill -TERM "${server}"
code=0; wait "${server}" || code=$?
check "stops cleanly" "code 0" "code ${code}"
rm -rf .oxide && ./shop php -r ''
cp ../shop-1 shop && ./shop php -r ''
check "removes the version that nothing uses" "${first}" "$(ls .oxide)"
check "keeps the data" "keep" "$(cat storage/app/file.txt)"

echo "--- Trouble"
rm -rf .oxide
for i in 1 2 3 4; do ./shop php -r 'echo "started ";' > "start-$i" 2>&1 & starts[i]=$!; done
for i in 1 2 3 4; do wait "${starts[i]}"; done
check "four first starts at once" "started started started started " "$(cat start-?)"
check "leaves nothing behind" "${first}" "$(ls .oxide)"
head -c 20000000 shop > cut && chmod +x cut
check "half a file" "this file is incomplete" "$(./cut php -v 2>&1 || true)"
cp shop broken && printf 'xxxxxxxx' | dd of=broken bs=1 seek=9000000 conv=notrunc status=none
rm -rf .oxide
check "damaged file" "this file is damaged" "$(./broken php -v 2>&1 || true)"
check "nothing of it stays" "none" "$(ls .oxide | grep . || echo none)"
check "full disk" "cannot write" "$(docker run --rm --tmpfs /data:size=40m -e OXIDE_HOME=/data -v "${work}/shop-1:/shop:ro" alpine:3.20 sh -c '/shop php -v; ls -A /data/.oxide' 2>&1 || true)"
check "nothing stays on a full disk" "none" "$(docker run --rm --tmpfs /data:size=40m -e OXIDE_HOME=/data -v "${work}/shop-1:/shop:ro" alpine:3.20 sh -c '/shop php -v 2>/dev/null; ls -A /data/.oxide | grep . || echo none')"
mkdir "${work}/b" "${work}/b/.oxide" && chmod 777 "${work}/b/.oxide"
check "directory that others can change" "others can write to it" "$(OXIDE_HOME="${work}/b" ./shop php -v 2>&1 || true)"
check "directory that is missing" "cannot open" "$(OXIDE_HOME="${work}/missing" ./shop php -v 2>&1 || true)"

echo "--- Other systems"
cd "${work}"
printf 'FROM scratch\nWORKDIR /srv\n' | docker build -q -t "${id}" - >/dev/null
serve() { # name, image, docker arguments...
    local name="${id}-$1" system="$2"; shift 2
    docker run -d --name "${name}" -p 127.0.0.1::8080 -v "${work}/shop-1:/srv/shop:ro" -w /srv -e APP_KEY -e LOG_CHANNEL -e SESSION_DRIVER -e CACHE_STORE \
        "$@" "${system}" /srv/shop >/dev/null
}
serve alpine alpine:3.20
serve empty "${id}" -e OXIDE_SCRIPT=laravel-async-worker.php
for name in alpine empty; do
    url="http://127.0.0.1:$(docker port "${id}-${name}" 8080 | head -1 | sed 's/.*://')"
    wait_ready "${url}/api/laravel/json" || { docker logs "${id}-${name}"; exit 1; }
    check "${name}: page" '"framework":"laravel"' "$(curl -sS "${url}/api/laravel/json")"
    check "${name}: Blade view" "</html>" "$(curl -sS "${url}/")"
    check "${name}: static file" "User-agent" "$(curl -sS "${url}/robots.txt")"
    check "${name}: uploaded file" "a new upload" "$(docker exec "${id}-${name}" /srv/shop php -r '
        file_put_contents("storage/app/public/new.txt", "a new upload");' && curl -sS "${url}/storage/new.txt")"
    check "${name}: PHP" 'é 12,50 € yes' "$(docker exec "${id}-${name}" /srv/shop php -r '
        echo iconv("ISO-8859-1", "UTF-8", "\xe9"), " ", str_replace("\u{a0}", " ", (new NumberFormatter("pt_PT", 2))->formatCurrency(12.5, "EUR")),
            is_readable(ini_get("openssl.cafile")) && openssl_pkey_new() ? " yes" : " no";')"
done
docker rmi "${id}" -f >/dev/null
echo "One-file checks passed"
