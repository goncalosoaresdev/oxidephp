# Static Files, Caching & Proxies

OxidePHP handles static assets, response compression, and L1 edge caching inside the Blood HTTP layer before requests ever touch a PHP worker.

## Static File Serving

Set `OXIDE_PUBLIC_DIR` to serve static files directly (for example `/var/www/app/public`):

- **Path safety**: Resolves paths with `realpath` containment, blocks directory traversal, dotfiles (except `/.well-known/`), symlinks escaping the root, and `.php` files.
- **Laravel's storage link**: `php artisan storage:link` works, also with a `storage` directory outside of the public one. Only the link named `storage` is followed; dotfiles, `.php` files and links that leave that directory are blocked there too. Links with other names, such as more entries of `links` in `config/filesystems.php`, are blocked if they lead out of the public directory.
- **Conditional requests**: Generates `ETag` headers and handles `If-None-Match` with `304 Not Modified`.
- **Byte ranges**: Supports single HTTP `Range` requests (`206 Partial Content` and `416 Range Not Satisfiable`).
- **Compression**: Compresses text, JS, JSON, SVG, and XML on the fly using `zstd` (preferred) or `gzip` based on `Accept-Encoding`.

Files over 128 KB are sent with `sendfile()`, so large downloads do not use memory. On-the-fly compression applies up to 1 MiB; larger text files are sent uncompressed.

Files that do not exist in `OXIDE_PUBLIC_DIR` fall through to the PHP worker.

## L1 Edge Response Cache

OxidePHP includes an in-memory, shard-local HTTP response cache that serves pre-serialized wire buffers (including pre-compressed `zstd` and `gzip` variants) with zero PHP execution.

### Enabling the Cache

Set `OXIDE_CACHE_PREFIXES` to a comma-separated list of `GET` path prefixes (for example `/api/public,/catalog`). Only these paths are cached. A `Cache-Control` header alone does not put any other response into the cache.

For these paths, the response decides how long it stays:

- `Cache-Control: max-age=N` keeps it for `N` seconds. `s-maxage=N` takes precedence over `max-age`.
- Without either, it stays for `OXIDE_CACHE_TTL` seconds.

The Docker image sets `OXIDE_CACHE_PREFIXES=/api/cached` and `OXIDE_CACHE_TTL=30`. Set `OXIDE_CACHE_PREFIXES=""` or `OXIDE_CACHE_TTL=0` to turn the cache off.

Responses from the cache include `X-Oxide-Cache: HIT`, and responses that were not in it yet `X-Oxide-Cache: MISS`.

### Cache Safety Rules

The cache follows RFC HTTP semantics to avoid leaking private data:

- Entries are partitioned by `Host` header.
- Only `GET` responses are stored. `HEAD` requests can be answered from the cache but never fill it.
- Requests carrying `Authorization` or `Cookie` headers bypass the cache.
- Responses with `Set-Cookie`, `Cache-Control: private`, `no-store`, `no-cache`, or a lifetime of `0` are never cached.
- `Vary` headers are respected.

## Trusted Proxies & Request Tracing

When running behind a load balancer or CDN, configure `OXIDE_TRUSTED_PROXIES` so OxidePHP resolves the real client IP from `X-Forwarded-For` without allowing spoofing:

```bash
# Specific CIDRs or IPs
OXIDE_TRUSTED_PROXIES="10.0.0.0/8,172.16.0.0/12"

# Built-in shorthands
OXIDE_TRUSTED_PROXIES="private"  # RFC1918 + loopback ranges
OXIDE_TRUSTED_PROXIES="*"        # Trust all upstream hops
```

> **HTTPS behind a proxy**: `X-Forwarded-Proto` is only honored when the connection comes from a trusted proxy. If TLS ends at your load balancer and `OXIDE_TRUSTED_PROXIES` is not set, Laravel will see `http` and generate `http://` URLs.

OxidePHP also generates or propagates `X-Request-Id` and forwards W3C `traceparent` headers automatically. PHP and all log lines use the same ID. See [Request IDs](operations.md#request-ids).

## Unix Domain Sockets & Gateway Mode

- **Unix socket**: Set `OXIDE_UNIX_SOCKET=/run/oxide/http.sock` to serve HTTP/1.1 over a Unix domain socket alongside the TCP listener.
- **Gateway mode**: Enable `OXIDE_GATEWAY_MODE=true` (or `--gateway-mode`) when running behind an upstream Oxide gateway. In gateway mode, OxidePHP emits `X-Oxide-Load` and `X-Oxide-Draining` headers, preserves `X-Oxide-Cache-Tags` and `X-Oxide-Purge-Tags`, and honors incoming `X-Oxide-Deadline-Ms` request deadlines.
