#ifndef OXIDE_ASYNC_IO_H
#define OXIDE_ASYNC_IO_H

#include "sapi_bridge.h"
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define OXIDE_MAX_PENDING_IO_OPS          1024
#define OXIDE_MAX_ASYNC_HTTP_BYTES        (16 * 1024 * 1024)
#define OXIDE_MAX_ASYNC_HTTP_HEADERS      256
#define OXIDE_MAX_ASYNC_HTTP_HEADER_BYTES (64 * 1024)
#define OXIDE_MAX_ASYNC_REDIS_BYTES       (8 * 1024 * 1024)

typedef struct OxideIoCompletion {
    struct OxideIoCompletion *next;
    uint64_t op_id;
    int io_kind;      /* RUNTIME_IO_KIND_SLEEP | HTTP | REDIS */
    int io_ok;        /* 1 = ok, 0 = err */
    uint16_t http_status;

    /* HTTP response headers (owned) */
    RuntimeHeader *http_headers;
    size_t http_headers_len;
    size_t http_headers_cap;
    char *hdr_arena;
    size_t hdr_arena_len;
    size_t hdr_arena_cap;

    /* Owned body (HTTP response body or raw RESP2 bytes) */
    uint8_t *body;
    size_t body_len;
    size_t body_cap;

    /* Owned error text */
    char *error;
    size_t error_len;
} OxideIoCompletion;

typedef void (*oxide_io_deliver_fn)(void *worker_ctx, OxideIoCompletion *comp);

typedef struct OxideAsyncIoEngine OxideAsyncIoEngine;

OxideAsyncIoEngine *oxide_async_io_create(void);
void oxide_async_io_destroy(OxideAsyncIoEngine *eng);
void oxide_io_completion_free(OxideIoCompletion *c);

int oxide_async_io_submit_sleep(
    OxideAsyncIoEngine *eng,
    void *worker_ctx,
    oxide_io_deliver_fn deliver,
    uint64_t op_id,
    uint64_t delay_ms
);

int oxide_async_io_submit_http(
    OxideAsyncIoEngine *eng,
    void *worker_ctx,
    oxide_io_deliver_fn deliver,
    uint64_t op_id,
    const char *method,
    size_t method_len,
    const char *url,
    size_t url_len,
    const RuntimeHeader *headers,
    size_t headers_len,
    const uint8_t *body,
    size_t body_len
);

int oxide_async_io_submit_redis(
    OxideAsyncIoEngine *eng,
    void *worker_ctx,
    oxide_io_deliver_fn deliver,
    uint64_t op_id,
    const char *url,
    size_t url_len,
    const RuntimeHeader *args,
    size_t args_len
);

#ifdef __cplusplus
}
#endif

#endif /* OXIDE_ASYNC_IO_H */
