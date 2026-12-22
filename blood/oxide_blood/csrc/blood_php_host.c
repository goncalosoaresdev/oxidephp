#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "blood_php_host.h"
#include "sapi_bridge.h"

#include <ctype.h>
#include <errno.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <zlib.h>
#include <zstd.h>

#define MAX_SHARDS 16
#define MAX_ASYNC_JOBS 2048
#define REQ_INLINE_CAP 2048
#define RESP_CT_INLINE_CAP 96
#define RESP_HDR_INLINE_CAP 512
#define RESP_BODY_INLINE_CAP 2048
#define COMPRESS_MIN_BYTES 256

typedef struct PhpJob PhpJob;

typedef struct {
    uint16_t status;
    uint8_t is_stream;
    uint8_t did_compress;
    char *ct;
    size_t ct_len;
    char *headers;
    size_t headers_len;
    size_t headers_cap;
    uint8_t *body;
    size_t body_len;
    size_t body_cap;
} PhpResultBuf;

struct PhpJob {
    int is_async;
    PhpJob *next_free;

    /* Async routing metadata */
    uint32_t shard_idx;
    uint32_t conn_slot;
    uint32_t conn_gen;
    uint64_t req_id;
    int32_t enc_flag;

    /* Request storage (inline fast buffer or heap for large requests) */
    uint8_t req_inline[REQ_INLINE_CAP];
    uint8_t *req_heap;

    const uint8_t *method;
    size_t method_len;
    const uint8_t *uri;
    size_t uri_len;
    const uint8_t *path;
    size_t path_len;
    const uint8_t *query;
    size_t query_len;
    const uint8_t *remote_addr;
    size_t remote_addr_len;
    const uint8_t *raw_headers;
    size_t raw_headers_len;
    const uint8_t *body;
    size_t body_len;

    /* Async inline response storage (avoids malloc on responses <= 2KB) */
    uint16_t resp_status;
    uint8_t resp_is_stream;
    uint8_t resp_did_compress;
    char resp_ct_inline[RESP_CT_INLINE_CAP];
    char *resp_ct_heap;
    size_t resp_ct_len;
    char resp_hdr_inline[RESP_HDR_INLINE_CAP];
    char *resp_hdr_heap;
    size_t resp_hdr_len;
    size_t resp_hdr_cap;
    uint8_t resp_body_inline[RESP_BODY_INLINE_CAP];
    uint8_t *resp_body_heap;
    size_t resp_body_len;
    size_t resp_body_cap;

    /* Sync-only fields (unused on async path -> ZERO mutex init/destroy per request!) */
    pthread_mutex_t done_mu;
    pthread_cond_t done_cv;
    int done;
    PhpResultBuf *sync_result;
};

typedef struct {
    pthread_mutex_t done_mu;
    pthread_cond_t wake_cv;
    PhpJob *done_ring[MAX_ASYNC_JOBS];
    uint32_t done_head;
    uint32_t done_tail;
    uint32_t done_len;
    int reactor_armed;
    int wake_pending;
    int closed;
} ShardDoneQueue;

typedef struct BloodPhpPool BloodPhpPool;

typedef struct {
    BloodPhpPool *pool;
    uint32_t worker_id;
    uint64_t requests_on_worker;
    int ready_signaled;

    PhpJob *current_job;
    PhpResultBuf *active_sync_result;
    int response_sent;
    int request_counted;

    /* Per-worker reusable compressors (allocated once per ZTS OS thread!) */
    ZSTD_CCtx *zstd_cctx;
    z_stream gz_stream;
    int gz_inited;
    uint8_t *comp_scratch;
    size_t comp_scratch_cap;

    /* Reusable parsed-header staging for zero-alloc per-request C handoff */
    RuntimeHeader hdr_buf[64];
    char hdr_name_arena[4096];
    RuntimeHeader srv_buf[80];
    char srv_name_arena[4096];
} BloodWorkerCtx;

struct BloodPhpPool {
    char *script_path;
    uint32_t num_workers;
    uint64_t max_requests;
    uint64_t max_memory_bytes;
    uint64_t gc_interval;
    RuntimeWorkerOptions worker_opts;

    /* Bounded FIFO ring buffer of PhpJob* + pre-allocated async job freelist */
    pthread_mutex_t q_mu;
    pthread_cond_t q_not_empty;
    PhpJob **q_items;
    uint32_t q_cap;
    uint32_t q_head;
    uint32_t q_tail;
    uint32_t q_len;
    int closing;

    PhpJob *job_slab;
    PhpJob *free_head;
    pthread_mutex_t free_mu;

    ShardDoneQueue shards[MAX_SHARDS];

    /* Startup readiness barrier */
    pthread_mutex_t ready_mu;
    pthread_cond_t ready_cv;
    uint32_t ready_count;
    uint32_t failed_count;

    /* Atomic telemetry */
    _Atomic uint64_t php_requests;
    _Atomic uint64_t active_workers;
    _Atomic uint64_t worker_recycles;
    _Atomic uint64_t gc_runs;
    _Atomic uint64_t peak_php_memory_bytes;
    _Atomic uint64_t compressed_responses;
    _Atomic uint64_t in_flight;
    _Atomic uint64_t *worker_memory_bytes;

    pthread_t *threads;
    BloodWorkerCtx *ctxs;
};

static void result_buf_free(PhpResultBuf *r) {
    if (!r) return;
    free(r->ct);
    free(r->headers);
    free(r->body);
    free(r);
}

static void async_job_reset_and_recycle(BloodPhpPool *p, PhpJob *j) {
    if (j->req_heap) { free(j->req_heap); j->req_heap = NULL; }
    if (j->resp_ct_heap) { free(j->resp_ct_heap); j->resp_ct_heap = NULL; }
    if (j->resp_hdr_heap) { free(j->resp_hdr_heap); j->resp_hdr_heap = NULL; }
    if (j->resp_body_heap) { free(j->resp_body_heap); j->resp_body_heap = NULL; }
    j->resp_ct_len = 0;
    j->resp_hdr_len = 0;
    j->resp_hdr_cap = 0;
    j->resp_body_len = 0;
    j->resp_body_cap = 0;
    j->resp_status = 0;
    j->resp_is_stream = 0;
    j->resp_did_compress = 0;

    pthread_mutex_lock(&p->free_mu);
    j->next_free = p->free_head;
    p->free_head = j;
    pthread_mutex_unlock(&p->free_mu);
}

static bool ascii_ieq(const char *a, size_t a_len, const char *b) {
    size_t b_len = strlen(b);
    if (a_len != b_len) return false;
    for (size_t i = 0; i < a_len; i++) {
        if (tolower((unsigned char)a[i]) != tolower((unsigned char)b[i])) {
            return false;
        }
    }
    return true;
}

static bool ascii_istarts_with(const char *a, size_t a_len, const char *prefix) {
    size_t plen = strlen(prefix);
    if (a_len < plen) return false;
    for (size_t i = 0; i < plen; i++) {
        if (tolower((unsigned char)a[i]) != tolower((unsigned char)prefix[i])) {
            return false;
        }
    }
    return true;
}

static bool is_compressible_ct(const char *ct, size_t ct_len) {
    if (!ct || ct_len == 0) return false;
    if (ascii_istarts_with(ct, ct_len, "text/event-stream")) return false;
    if (ascii_istarts_with(ct, ct_len, "application/json")) return true;
    if (ascii_istarts_with(ct, ct_len, "text/")) return true;
    if (ascii_istarts_with(ct, ct_len, "application/javascript")) return true;
    if (ascii_istarts_with(ct, ct_len, "application/xml")) return true;
    if (ascii_istarts_with(ct, ct_len, "image/svg+xml")) return true;
    return false;
}

static uint8_t *worker_ensure_comp_scratch(BloodWorkerCtx *w, size_t need) {
    if (need <= w->comp_scratch_cap && w->comp_scratch) {
        return w->comp_scratch;
    }
    size_t next = w->comp_scratch_cap ? w->comp_scratch_cap * 2 : 16384;
    while (next < need) next *= 2;
    uint8_t *p = (uint8_t *)realloc(w->comp_scratch, next);
    if (!p) return NULL;
    w->comp_scratch = p;
    w->comp_scratch_cap = next;
    return p;
}

/* Compress body using thread-local reusable libzstd or zlib stream.
 * Returns compressed length (>0 and <body_len) in w->comp_scratch, or 0 if not compressed.
 */
static size_t worker_try_compress(
    BloodWorkerCtx *w,
    int32_t enc_flag,
    const uint8_t *body,
    size_t body_len
) {
    if (enc_flag == OXIDE_ENC_ZSTD) {
        if (!w->zstd_cctx) {
            w->zstd_cctx = ZSTD_createCCtx();
            if (!w->zstd_cctx) return 0;
        }
        size_t bound = ZSTD_compressBound(body_len);
        uint8_t *dst = worker_ensure_comp_scratch(w, bound);
        if (!dst) return 0;
        size_t csz = ZSTD_compressCCtx(w->zstd_cctx, dst, bound, body, body_len, 1);
        if (!ZSTD_isError(csz) && csz > 0 && csz < body_len) {
            return csz;
        }
        return 0;
    }
    if (enc_flag == OXIDE_ENC_GZIP) {
        if (!w->gz_inited) {
            memset(&w->gz_stream, 0, sizeof(w->gz_stream));
            if (deflateInit2(&w->gz_stream, 1, Z_DEFLATED, 15 + 16, 8, Z_DEFAULT_STRATEGY) != Z_OK) {
                return 0;
            }
            w->gz_inited = 1;
        } else {
            if (deflateReset(&w->gz_stream) != Z_OK) {
                return 0;
            }
        }
        uLong bound = deflateBound(&w->gz_stream, (uLong)body_len) + 32;
        uint8_t *dst = worker_ensure_comp_scratch(w, (size_t)bound);
        if (!dst) return 0;
        w->gz_stream.next_in = (Bytef *)body;
        w->gz_stream.avail_in = (uInt)body_len;
        w->gz_stream.next_out = (Bytef *)dst;
        w->gz_stream.avail_out = (uInt)bound;
        int rc = deflate(&w->gz_stream, Z_FINISH);
        if (rc == Z_STREAM_END) {
            size_t csz = (size_t)w->gz_stream.total_out;
            if (csz > 0 && csz < body_len) {
                return csz;
            }
        }
        return 0;
    }
    return 0;
}

static void job_append_hdr_raw(PhpJob *j, const char *data, size_t n) {
    if (n == 0) return;
    if (!j->resp_hdr_heap && j->resp_hdr_len + n <= RESP_HDR_INLINE_CAP) {
        memcpy(j->resp_hdr_inline + j->resp_hdr_len, data, n);
        j->resp_hdr_len += n;
        return;
    }
    if (!j->resp_hdr_heap) {
        size_t cap = RESP_HDR_INLINE_CAP * 2;
        while (cap < j->resp_hdr_len + n) cap *= 2;
        j->resp_hdr_heap = (char *)malloc(cap);
        if (!j->resp_hdr_heap) return;
        memcpy(j->resp_hdr_heap, j->resp_hdr_inline, j->resp_hdr_len);
        j->resp_hdr_cap = cap;
    } else if (j->resp_hdr_len + n > j->resp_hdr_cap) {
        size_t cap = j->resp_hdr_cap * 2;
        while (cap < j->resp_hdr_len + n) cap *= 2;
        char *g = (char *)realloc(j->resp_hdr_heap, cap);
        if (!g) return;
        j->resp_hdr_heap = g;
        j->resp_hdr_cap = cap;
    }
    memcpy(j->resp_hdr_heap + j->resp_hdr_len, data, n);
    j->resp_hdr_len += n;
}

static void job_append_body_raw(PhpJob *j, const uint8_t *src, size_t n) {
    if (n == 0) return;
    if (!j->resp_body_heap && j->resp_body_len + n <= RESP_BODY_INLINE_CAP) {
        memcpy(j->resp_body_inline + j->resp_body_len, src, n);
        j->resp_body_len += n;
        return;
    }
    if (!j->resp_body_heap) {
        size_t cap = RESP_BODY_INLINE_CAP * 2;
        while (cap < j->resp_body_len + n) cap *= 2;
        j->resp_body_heap = (uint8_t *)malloc(cap);
        if (!j->resp_body_heap) return;
        if (j->resp_body_len > 0) {
            memcpy(j->resp_body_heap, j->resp_body_inline, j->resp_body_len);
        }
        j->resp_body_cap = cap;
    } else if (j->resp_body_len + n > j->resp_body_cap) {
        size_t cap = j->resp_body_cap * 2;
        while (cap < j->resp_body_len + n) cap *= 2;
        uint8_t *g = (uint8_t *)realloc(j->resp_body_heap, cap);
        if (!g) return;
        j->resp_body_heap = g;
        j->resp_body_cap = cap;
    }
    memcpy(j->resp_body_heap + j->resp_body_len, src, n);
    j->resp_body_len += n;
}

static bool job_set_headers(PhpJob *j, const RuntimeHeader *headers, size_t headers_len) {
    bool has_content_encoding = false;
    if (!headers || headers_len == 0) return false;

    for (size_t i = 0; i < headers_len; i++) {
        const char *name = headers[i].name;
        size_t nlen = headers[i].name_len;
        const char *val = headers[i].value;
        size_t vlen = headers[i].value_len;
        if (!name || !val || nlen == 0) continue;

        if (ascii_ieq(name, nlen, "content-length") ||
            ascii_ieq(name, nlen, "transfer-encoding") ||
            ascii_ieq(name, nlen, "connection")) {
            continue;
        }
        if (ascii_ieq(name, nlen, "content-encoding")) {
            has_content_encoding = true;
        }
        if (ascii_ieq(name, nlen, "content-type")) {
            if (j->resp_ct_heap) { free(j->resp_ct_heap); j->resp_ct_heap = NULL; }
            if (vlen <= RESP_CT_INLINE_CAP) {
                memcpy(j->resp_ct_inline, val, vlen);
                j->resp_ct_len = vlen;
            } else {
                j->resp_ct_heap = (char *)malloc(vlen);
                if (j->resp_ct_heap) {
                    memcpy(j->resp_ct_heap, val, vlen);
                    j->resp_ct_len = vlen;
                }
            }
            continue;
        }

        bool bad = false;
        for (size_t k = 0; k < nlen; k++) {
            if (name[k] == '\r' || name[k] == '\n' || name[k] == '\0') { bad = true; break; }
        }
        for (size_t k = 0; !bad && k < vlen; k++) {
            if (val[k] == '\r' || val[k] == '\n' || val[k] == '\0') { bad = true; break; }
        }
        if (bad) continue;

        job_append_hdr_raw(j, name, nlen);
        job_append_hdr_raw(j, ": ", 2);
        job_append_hdr_raw(j, val, vlen);
        job_append_hdr_raw(j, "\r\n", 2);
    }
    return has_content_encoding;
}

static void sync_buf_append_bytes(uint8_t **buf, size_t *len, size_t *cap, const uint8_t *src, size_t n) {
    if (n == 0) return;
    if (*len + n > *cap) {
        size_t new_cap = (*cap == 0) ? 4096 : (*cap * 2);
        while (new_cap < *len + n) new_cap *= 2;
        uint8_t *grown = (uint8_t *)realloc(*buf, new_cap);
        if (!grown) return;
        *buf = grown;
        *cap = new_cap;
    }
    memcpy(*buf + *len, src, n);
    *len += n;
}

static void sync_buf_set_headers(PhpResultBuf *r, const RuntimeHeader *headers, size_t headers_len) {
    if (!headers || headers_len == 0) return;
    size_t est = 0;
    for (size_t i = 0; i < headers_len; i++) {
        if (!headers[i].name || !headers[i].value) continue;
        est += headers[i].name_len + headers[i].value_len + 4;
    }
    if (est > 0) {
        r->headers = (char *)malloc(est + 1);
        r->headers_cap = r->headers ? (est + 1) : 0;
        r->headers_len = 0;
    }
    for (size_t i = 0; i < headers_len; i++) {
        const char *name = headers[i].name;
        size_t nlen = headers[i].name_len;
        const char *val = headers[i].value;
        size_t vlen = headers[i].value_len;
        if (!name || !val || nlen == 0) continue;
        if (ascii_ieq(name, nlen, "content-length") ||
            ascii_ieq(name, nlen, "transfer-encoding") ||
            ascii_ieq(name, nlen, "connection")) {
            continue;
        }
        if (ascii_ieq(name, nlen, "content-type")) {
            free(r->ct);
            r->ct = (char *)malloc(vlen + 1);
            if (r->ct) {
                memcpy(r->ct, val, vlen);
                r->ct[vlen] = '\0';
                r->ct_len = vlen;
            }
            continue;
        }
        if (!r->headers) continue;
        size_t need = nlen + 2 + vlen + 2;
        if (r->headers_len + need > r->headers_cap) {
            size_t new_cap = (r->headers_cap + need) * 2;
            char *grown = (char *)realloc(r->headers, new_cap);
            if (!grown) continue;
            r->headers = grown;
            r->headers_cap = new_cap;
        }
        memcpy(r->headers + r->headers_len, name, nlen);
        r->headers_len += nlen;
        r->headers[r->headers_len++] = ':';
        r->headers[r->headers_len++] = ' ';
        memcpy(r->headers + r->headers_len, val, vlen);
        r->headers_len += vlen;
        r->headers[r->headers_len++] = '\r';
        r->headers[r->headers_len++] = '\n';
    }
}

static size_t parse_raw_wire_headers(
    const uint8_t *raw,
    size_t raw_len,
    RuntimeHeader *dst,
    size_t dst_cap,
    char *name_arena,
    size_t name_arena_cap
) {
    size_t count = 0;
    size_t arena_used = 0;
    size_t pos = 0;
    while (pos < raw_len && count < dst_cap) {
        size_t line_start = pos;
        while (pos < raw_len && raw[pos] != '\n') pos++;
        size_t line_end = pos;
        if (pos < raw_len && raw[pos] == '\n') pos++;
        if (line_end > line_start && raw[line_end - 1] == '\r') line_end--;
        if (line_end == line_start) continue;

        size_t colon = line_start;
        while (colon < line_end && raw[colon] != ':') colon++;
        if (colon == line_start || colon >= line_end) continue;

        size_t nlen = colon - line_start;
        if (arena_used + nlen > name_arena_cap) break;
        char *lower_name = name_arena + arena_used;
        for (size_t i = 0; i < nlen; i++) {
            unsigned char c = raw[line_start + i];
            lower_name[i] = (c >= 'A' && c <= 'Z') ? (char)(c + 32) : (char)c;
        }
        arena_used += nlen;

        size_t vstart = colon + 1;
        while (vstart < line_end && (raw[vstart] == ' ' || raw[vstart] == '\t')) vstart++;
        size_t vend = line_end;
        while (vend > vstart && (raw[vend - 1] == ' ' || raw[vend - 1] == '\t')) vend--;

        dst[count].name = lower_name;
        dst[count].name_len = nlen;
        dst[count].value = (const char *)(raw + vstart);
        dst[count].value_len = vend - vstart;
        count++;
    }
    return count;
}

static void signal_worker_ready(BloodWorkerCtx *w) {
    if (w->ready_signaled) return;
    w->ready_signaled = 1;
    BloodPhpPool *p = w->pool;
    pthread_mutex_lock(&p->ready_mu);
    p->ready_count++;
    pthread_cond_broadcast(&p->ready_cv);
    pthread_mutex_unlock(&p->ready_mu);
}

static void publish_async_completion(BloodPhpPool *p, PhpJob *job) {
    uint32_t sidx = job->shard_idx;
    if (sidx >= MAX_SHARDS) {
        atomic_fetch_sub_explicit(&p->in_flight, 1, memory_order_release);
        async_job_reset_and_recycle(p, job);
        return;
    }
    ShardDoneQueue *sq = &p->shards[sidx];
    pthread_mutex_lock(&sq->done_mu);
    if (sq->closed || sq->done_len >= MAX_ASYNC_JOBS) {
        pthread_mutex_unlock(&sq->done_mu);
        atomic_fetch_sub_explicit(&p->in_flight, 1, memory_order_release);
        async_job_reset_and_recycle(p, job);
        return;
    }
    sq->done_ring[sq->done_tail] = job;
    sq->done_tail = (sq->done_tail + 1) % MAX_ASYNC_JOBS;
    sq->done_len++;
    if (sq->reactor_armed) {
        sq->reactor_armed = 0;
        sq->wake_pending = 1;
        pthread_cond_signal(&sq->wake_cv);
    }
    pthread_mutex_unlock(&sq->done_mu);
}

static void finish_current_job(BloodWorkerCtx *w, int status_code) {
    PhpJob *job = w->current_job;
    if (!job) return;
    w->current_job = NULL;

    if (job->is_async) {
        if (status_code != 1 && job->resp_status == 0) {
            job->resp_status = 500;
            const char *msg = "PHP worker failed";
            job_append_body_raw(job, (const uint8_t *)msg, strlen(msg));
        }
        publish_async_completion(w->pool, job);
        return;
    }

    PhpResultBuf *res = w->active_sync_result;
    w->active_sync_result = NULL;
    pthread_mutex_lock(&job->done_mu);
    job->sync_result = res;
    job->done = status_code;
    pthread_cond_signal(&job->done_cv);
    pthread_mutex_unlock(&job->done_mu);
}

/* ---------------- SAPI Bridge Callbacks (ZTS PHP worker OS thread) ---------------- */

static int cb_next_request(void *ctx, int needs_laravel_hydration, RuntimeCRequest *out_req) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    BloodPhpPool *p = w->pool;

    signal_worker_ready(w);

    if (w->current_job) {
        finish_current_job(w, -1);
    }

    pthread_mutex_lock(&p->q_mu);
    while (p->q_len == 0 && !p->closing) {
        pthread_cond_wait(&p->q_not_empty, &p->q_mu);
    }
    if (p->q_len == 0 && p->closing) {
        pthread_mutex_unlock(&p->q_mu);
        return 0;
    }
    PhpJob *job = p->q_items[p->q_head];
    p->q_head = (p->q_head + 1) % p->q_cap;
    p->q_len--;
    pthread_mutex_unlock(&p->q_mu);

    w->current_job = job;
    w->active_sync_result = NULL;
    w->response_sent = 0;
    w->request_counted = 0;

    memset(out_req, 0, sizeof(*out_req));
    out_req->method = (const char *)job->method;
    out_req->method_len = job->method_len;
    out_req->uri = (const char *)job->uri;
    out_req->uri_len = job->uri_len;
    out_req->path = (const char *)job->path;
    out_req->path_len = job->path_len;
    out_req->query = (const char *)job->query;
    out_req->query_len = job->query_len;
    out_req->body = (const char *)job->body;
    out_req->body_len = job->body_len;
    out_req->remote_addr = (const char *)job->remote_addr;
    out_req->remote_addr_len = job->remote_addr_len;

    size_t hdr_count = parse_raw_wire_headers(
        job->raw_headers,
        job->raw_headers_len,
        w->hdr_buf,
        64,
        w->hdr_name_arena,
        sizeof(w->hdr_name_arena)
    );

    if (!needs_laravel_hydration) {
        out_req->headers = w->hdr_buf;
        out_req->headers_len = hdr_count;
    } else {
        size_t s = 0;
        size_t arena_used = 0;
        #define PUSH_SRV(k, v, vl) do { \
            if (s < 80) { \
                w->srv_buf[s].name = (k); \
                w->srv_buf[s].name_len = sizeof(k) - 1; \
                w->srv_buf[s].value = (const char *)(v); \
                w->srv_buf[s].value_len = (vl); \
                s++; \
            } \
        } while (0)
        PUSH_SRV("REQUEST_METHOD", job->method, job->method_len);
        PUSH_SRV("REQUEST_URI", job->uri, job->uri_len);
        PUSH_SRV("PATH_INFO", job->path, job->path_len);
        PUSH_SRV("QUERY_STRING", job->query, job->query_len);
        PUSH_SRV("REMOTE_ADDR", job->remote_addr, job->remote_addr_len);
        PUSH_SRV("SERVER_PROTOCOL", "HTTP/1.1", 8);
        PUSH_SRV("SERVER_NAME", "localhost", 9);
        PUSH_SRV("SERVER_PORT", "8080", 4);
        PUSH_SRV("SCRIPT_NAME", "/index.php", 10);
        PUSH_SRV("PHP_SELF", "/index.php", 10);
        #undef PUSH_SRV

        for (size_t i = 0; i < hdr_count && s < 80; i++) {
            size_t nlen = w->hdr_buf[i].name_len;
            if (arena_used + 5 + nlen > sizeof(w->srv_name_arena)) break;
            char *dst_name = w->srv_name_arena + arena_used;
            memcpy(dst_name, "HTTP_", 5);
            for (size_t j = 0; j < nlen; j++) {
                char c = w->hdr_buf[i].name[j];
                dst_name[5 + j] = (c == '-') ? '_' : (char)toupper((unsigned char)c);
            }
            arena_used += 5 + nlen;
            w->srv_buf[s].name = dst_name;
            w->srv_buf[s].name_len = 5 + nlen;
            w->srv_buf[s].value = w->hdr_buf[i].value;
            w->srv_buf[s].value_len = w->hdr_buf[i].value_len;
            s++;
        }
        out_req->server_vars = w->srv_buf;
        out_req->server_vars_len = s;
    }

    return 1;
}

static void cb_send_response(
    void *ctx,
    uint16_t status,
    const RuntimeHeader *headers,
    size_t headers_len,
    const uint8_t *body,
    size_t body_len
) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    PhpJob *job = w->current_job;
    if (!job) return;

    w->response_sent = 1;
    w->request_counted = 1;
    atomic_fetch_add_explicit(&w->pool->php_requests, 1, memory_order_relaxed);

    if (job->is_async) {
        job->resp_status = status;
        job->resp_is_stream = 0;
        job->resp_did_compress = 0;
        bool has_ce = job_set_headers(job, headers, headers_len);
        const char *ct_ptr = job->resp_ct_heap ? job->resp_ct_heap : job->resp_ct_inline;

        bool compressed = false;
        if (job->enc_flag != OXIDE_ENC_NONE && !has_ce && body && body_len >= COMPRESS_MIN_BYTES &&
            is_compressible_ct(ct_ptr, job->resp_ct_len)) {
            size_t csz = worker_try_compress(w, job->enc_flag, body, body_len);
            if (csz > 0) {
                job_append_body_raw(job, w->comp_scratch, csz);
                if (job->enc_flag == OXIDE_ENC_ZSTD) {
                    const char *h = "Content-Encoding: zstd\r\nVary: Accept-Encoding\r\n";
                    job_append_hdr_raw(job, h, strlen(h));
                } else {
                    const char *h = "Content-Encoding: gzip\r\nVary: Accept-Encoding\r\n";
                    job_append_hdr_raw(job, h, strlen(h));
                }
                job->resp_did_compress = (uint8_t)job->enc_flag;
                atomic_fetch_add_explicit(&w->pool->compressed_responses, 1, memory_order_relaxed);
                compressed = true;
            }
        }
        if (!compressed && body && body_len > 0) {
            job_append_body_raw(job, body, body_len);
        }
        /* Early response flush directly into shard completion ring BEFORE after_request/GC */
        finish_current_job(w, 1);
        return;
    }

    PhpResultBuf *r = (PhpResultBuf *)calloc(1, sizeof(PhpResultBuf));
    if (r) {
        r->status = status;
        r->is_stream = 0;
        sync_buf_set_headers(r, headers, headers_len);
        if (body && body_len > 0) {
            r->body = (uint8_t *)malloc(body_len);
            if (r->body) {
                memcpy(r->body, body, body_len);
                r->body_len = body_len;
                r->body_cap = body_len;
            }
        }
    }
    w->active_sync_result = r;
    finish_current_job(w, r ? 1 : -1);
}

static int cb_start_stream(
    void *ctx,
    uint16_t status,
    const RuntimeHeader *headers,
    size_t headers_len
) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    PhpJob *job = w->current_job;
    if (!job) return 0;

    w->response_sent = 1;
    if (job->is_async) {
        job->resp_status = status;
        job->resp_is_stream = 1;
        job->resp_did_compress = 0;
        (void)job_set_headers(job, headers, headers_len);
        return 1;
    }

    PhpResultBuf *r = (PhpResultBuf *)calloc(1, sizeof(PhpResultBuf));
    if (!r) return 0;
    r->status = status;
    r->is_stream = 1;
    sync_buf_set_headers(r, headers, headers_len);
    w->active_sync_result = r;
    return 1;
}

static int cb_send_chunk(void *ctx, const uint8_t *chunk, size_t chunk_len) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    PhpJob *job = w->current_job;
    if (!job) return 0;

    if (job->is_async) {
        if (chunk && chunk_len > 0) {
            job_append_body_raw(job, chunk, chunk_len);
        }
        return 1;
    }
    if (!w->active_sync_result) return 0;
    if (chunk && chunk_len > 0) {
        sync_buf_append_bytes(
            &w->active_sync_result->body,
            &w->active_sync_result->body_len,
            &w->active_sync_result->body_cap,
            chunk,
            chunk_len
        );
    }
    return 1;
}

static void cb_finish_stream(void *ctx) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    if (!w->request_counted) {
        w->request_counted = 1;
        atomic_fetch_add_explicit(&w->pool->php_requests, 1, memory_order_relaxed);
    }
    if (w->current_job && w->current_job->is_async) {
        finish_current_job(w, 1);
    } else {
        finish_current_job(w, w->active_sync_result ? 1 : -1);
    }
}

static int cb_after_request(void *ctx, size_t memory_bytes) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    BloodPhpPool *p = w->pool;

    if (!w->response_sent && w->current_job) {
        if (w->current_job->is_async) {
            w->current_job->resp_status = 500;
            const char *msg = "PHP worker returned no response";
            job_append_body_raw(w->current_job, (const uint8_t *)msg, strlen(msg));
            finish_current_job(w, 1);
        } else {
            PhpResultBuf *r = (PhpResultBuf *)calloc(1, sizeof(PhpResultBuf));
            if (r) {
                r->status = 500;
                const char *msg = "PHP worker returned no response";
                r->body_len = strlen(msg);
                r->body = (uint8_t *)malloc(r->body_len);
                if (r->body) memcpy(r->body, msg, r->body_len);
            }
            w->active_sync_result = r;
            finish_current_job(w, r ? 1 : -1);
        }
    }

    if (!w->request_counted) {
        w->request_counted = 1;
        atomic_fetch_add_explicit(&p->php_requests, 1, memory_order_relaxed);
    }

    atomic_store_explicit(&p->worker_memory_bytes[w->worker_id], (uint64_t)memory_bytes, memory_order_relaxed);
    uint64_t prev_peak = atomic_load_explicit(&p->peak_php_memory_bytes, memory_order_relaxed);
    while ((uint64_t)memory_bytes > prev_peak) {
        if (atomic_compare_exchange_weak_explicit(
                &p->peak_php_memory_bytes,
                &prev_peak,
                (uint64_t)memory_bytes,
                memory_order_relaxed,
                memory_order_relaxed)) {
            break;
        }
    }

    w->requests_on_worker++;
    int flags = RUNTIME_AFTER_CONTINUE;

    if ((p->max_requests > 0 && w->requests_on_worker >= p->max_requests) ||
        (p->max_memory_bytes > 0 && (uint64_t)memory_bytes >= p->max_memory_bytes)) {
        w->requests_on_worker = 0;
        atomic_fetch_add_explicit(&p->worker_recycles, 1, memory_order_relaxed);
        flags |= RUNTIME_AFTER_RECYCLE;
    } else if (p->gc_interval > 0 && (w->requests_on_worker % p->gc_interval) == 0) {
        atomic_fetch_add_explicit(&p->gc_runs, 1, memory_order_relaxed);
        flags |= RUNTIME_AFTER_GC;
    }

    return flags;
}

static void cb_log_message(void *ctx, const char *message, size_t len) {
    (void)ctx;
    if (message && len > 0) {
        fprintf(stderr, "[php] %.*s\n", (int)len, message);
    }
}

static void *php_worker_thread_main(void *arg) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)arg;
    BloodPhpPool *p = w->pool;

    atomic_fetch_add_explicit(&p->active_workers, 1, memory_order_relaxed);

    RuntimeRustCallbacks cbs;
    memset(&cbs, 0, sizeof(cbs));
    cbs.next_request = cb_next_request;
    cbs.send_response = cb_send_response;
    cbs.start_stream = cb_start_stream;
    cbs.send_chunk = cb_send_chunk;
    cbs.finish_stream = cb_finish_stream;
    cbs.after_request = cb_after_request;
    cbs.log_message = cb_log_message;

    int rapid_crashes = 0;
    for (;;) {
        struct timespec t0;
        clock_gettime(CLOCK_MONOTONIC, &t0);

        int rc = runtime_php_run_worker(p->script_path, w, &cbs, &p->worker_opts);

        if (!w->ready_signaled) {
            pthread_mutex_lock(&p->ready_mu);
            p->failed_count++;
            pthread_cond_broadcast(&p->ready_cv);
            pthread_mutex_unlock(&p->ready_mu);
            break;
        }

        if (w->current_job) {
            finish_current_job(w, -1);
        }
        w->requests_on_worker = 0;
        atomic_store_explicit(&p->worker_memory_bytes[w->worker_id], 0, memory_order_relaxed);

        pthread_mutex_lock(&p->q_mu);
        int closing = p->closing;
        pthread_mutex_unlock(&p->q_mu);
        if (closing || rc == 0) {
            break;
        }

        struct timespec t1;
        clock_gettime(CLOCK_MONOTONIC, &t1);
        if ((t1.tv_sec - t0.tv_sec) >= 10) {
            rapid_crashes = 0;
        } else {
            rapid_crashes++;
        }
        if (rapid_crashes > 5) {
            break;
        }
        usleep(100000);
    }

    if (w->zstd_cctx) { ZSTD_freeCCtx(w->zstd_cctx); w->zstd_cctx = NULL; }
    if (w->gz_inited) { deflateEnd(&w->gz_stream); w->gz_inited = 0; }
    free(w->comp_scratch);
    w->comp_scratch = NULL;
    w->comp_scratch_cap = 0;

    atomic_store_explicit(&p->worker_memory_bytes[w->worker_id], 0, memory_order_relaxed);
    atomic_fetch_sub_explicit(&p->active_workers, 1, memory_order_release);
    return NULL;
}

/* ---------------- Public C ABI for Blood `extern service` ---------------- */

uint64_t oxide_blood_php_version(uint8_t *out_buf, size_t out_cap) {
    const char *ver = runtime_php_version();
    if (!ver) ver = "unknown";
    size_t n = strlen(ver);
    if (out_buf && out_cap > 0) {
        size_t cp = n < out_cap ? n : out_cap;
        memcpy(out_buf, ver, cp);
        return (uint64_t)cp;
    }
    return (uint64_t)n;
}

uint64_t oxide_blood_php_start(
    const uint8_t *script_path,
    size_t script_path_len,
    const uint8_t *ini_entries,
    size_t ini_entries_len,
    uint32_t workers,
    uint32_t queue_cap,
    uint64_t max_requests,
    uint64_t max_memory_mb,
    uint64_t gc_interval,
    uint64_t request_timeout_secs,
    int32_t expose_errors
) {
    if (!script_path || script_path_len == 0) return 0;
    if (workers == 0) workers = 1;
    if (queue_cap < MAX_ASYNC_JOBS) queue_cap = MAX_ASYNC_JOBS;

    char *script_c = (char *)malloc(script_path_len + 1);
    if (!script_c) return 0;
    memcpy(script_c, script_path, script_path_len);
    script_c[script_path_len] = '\0';

    const char *default_ini =
        "html_errors=0\n"
        "implicit_flush=0\n"
        "max_execution_time=0\n"
        "display_errors=0\n"
        "log_errors=1\n";
    char *ini_c = NULL;
    if (ini_entries && ini_entries_len > 0) {
        ini_c = (char *)malloc(ini_entries_len + 1);
        if (!ini_c) { free(script_c); return 0; }
        memcpy(ini_c, ini_entries, ini_entries_len);
        ini_c[ini_entries_len] = '\0';
    }

    int init_rc = runtime_php_init((int)workers, ini_c ? ini_c : default_ini);
    free(ini_c);
    if (init_rc != 0) {
        free(script_c);
        return 0;
    }

    BloodPhpPool *p = (BloodPhpPool *)calloc(1, sizeof(BloodPhpPool));
    if (!p) {
        free(script_c);
        runtime_php_shutdown();
        return 0;
    }

    p->script_path = script_c;
    p->num_workers = workers;
    p->max_requests = max_requests;
    p->max_memory_bytes = max_memory_mb * 1024ULL * 1024ULL;
    p->gc_interval = gc_interval;
    p->worker_opts.request_timeout_secs = request_timeout_secs;
    p->worker_opts.expose_errors = expose_errors ? 1 : 0;

    p->q_cap = queue_cap;
    p->q_items = (PhpJob **)calloc(queue_cap, sizeof(PhpJob *));
    p->job_slab = (PhpJob *)calloc(MAX_ASYNC_JOBS, sizeof(PhpJob));
    p->worker_memory_bytes = (_Atomic uint64_t *)calloc(workers, sizeof(_Atomic uint64_t));
    p->threads = (pthread_t *)calloc(workers, sizeof(pthread_t));
    p->ctxs = (BloodWorkerCtx *)calloc(workers, sizeof(BloodWorkerCtx));

    if (!p->q_items || !p->job_slab || !p->worker_memory_bytes || !p->threads || !p->ctxs) {
        free(p->q_items);
        free(p->job_slab);
        free(p->worker_memory_bytes);
        free(p->threads);
        free(p->ctxs);
        free(p->script_path);
        free(p);
        runtime_php_shutdown();
        return 0;
    }

    for (uint32_t i = 0; i < MAX_ASYNC_JOBS; i++) {
        p->job_slab[i].is_async = 1;
        p->job_slab[i].next_free = (i + 1 < MAX_ASYNC_JOBS) ? &p->job_slab[i + 1] : NULL;
    }
    p->free_head = &p->job_slab[0];

    pthread_mutex_init(&p->q_mu, NULL);
    pthread_cond_init(&p->q_not_empty, NULL);
    pthread_mutex_init(&p->free_mu, NULL);
    pthread_mutex_init(&p->ready_mu, NULL);
    pthread_cond_init(&p->ready_cv, NULL);

    for (uint32_t s = 0; s < MAX_SHARDS; s++) {
        pthread_mutex_init(&p->shards[s].done_mu, NULL);
        pthread_cond_init(&p->shards[s].wake_cv, NULL);
        p->shards[s].reactor_armed = 1;
        p->shards[s].wake_pending = 0;
        p->shards[s].closed = 0;
    }

    for (uint32_t i = 0; i < workers; i++) {
        p->ctxs[i].pool = p;
        p->ctxs[i].worker_id = i;
        if (pthread_create(&p->threads[i], NULL, php_worker_thread_main, &p->ctxs[i]) != 0) {
            pthread_mutex_lock(&p->ready_mu);
            p->failed_count++;
            pthread_mutex_unlock(&p->ready_mu);
        }
    }

    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec += 30;

    pthread_mutex_lock(&p->ready_mu);
    while ((p->ready_count + p->failed_count) < workers) {
        if (pthread_cond_timedwait(&p->ready_cv, &p->ready_mu, &deadline) == ETIMEDOUT) {
            break;
        }
    }
    uint32_t ok_count = p->ready_count;
    uint32_t fail_count = p->failed_count;
    pthread_mutex_unlock(&p->ready_mu);

    if (ok_count != workers || fail_count > 0) {
        oxide_blood_php_shutdown((uint64_t)(uintptr_t)p);
        return 0;
    }

    return (uint64_t)(uintptr_t)p;
}

int32_t oxide_blood_php_submit_async(
    uint64_t pool_handle,
    uint32_t shard_idx,
    uint32_t conn_slot,
    uint32_t conn_gen,
    uint64_t req_id,
    const uint8_t *method,
    size_t method_len,
    const uint8_t *uri,
    size_t uri_len,
    const uint8_t *path,
    size_t path_len,
    const uint8_t *query,
    size_t query_len,
    const uint8_t *remote_addr,
    size_t remote_addr_len,
    const uint8_t *raw_headers,
    size_t raw_headers_len,
    const uint8_t *body,
    size_t body_len,
    int32_t enc_flag
) {
    if (!pool_handle || shard_idx >= MAX_SHARDS) return -1;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;

    pthread_mutex_lock(&p->free_mu);
    PhpJob *job = p->free_head;
    if (job) {
        p->free_head = job->next_free;
        job->next_free = NULL;
    }
    pthread_mutex_unlock(&p->free_mu);

    if (!job) return -2; /* Overloaded */

    size_t total = method_len + uri_len + path_len + query_len + remote_addr_len + raw_headers_len + body_len;
    uint8_t *dst = job->req_inline;
    if (total > REQ_INLINE_CAP) {
        job->req_heap = (uint8_t *)malloc(total);
        if (!job->req_heap) {
            async_job_reset_and_recycle(p, job);
            return -2;
        }
        dst = job->req_heap;
    }

    size_t off = 0;
    #define PACK_FIELD(field, ptr, len) do { \
        job->field = dst + off; \
        job->field##_len = (len); \
        if ((len) > 0 && (ptr)) { memcpy(dst + off, (ptr), (len)); off += (len); } \
    } while (0)
    PACK_FIELD(method, method, method_len);
    PACK_FIELD(uri, uri, uri_len);
    PACK_FIELD(path, path, path_len);
    PACK_FIELD(query, query, query_len);
    PACK_FIELD(remote_addr, remote_addr, remote_addr_len);
    PACK_FIELD(raw_headers, raw_headers, raw_headers_len);
    PACK_FIELD(body, body, body_len);
    #undef PACK_FIELD

    job->shard_idx = shard_idx;
    job->conn_slot = conn_slot;
    job->conn_gen = conn_gen;
    job->req_id = req_id;
    job->enc_flag = enc_flag;
    job->resp_status = 0;
    job->resp_is_stream = 0;
    job->resp_did_compress = 0;
    job->resp_ct_len = 0;
    job->resp_hdr_len = 0;
    job->resp_body_len = 0;

    pthread_mutex_lock(&p->q_mu);
    if (p->closing || p->q_len >= p->q_cap) {
        int closing = p->closing;
        pthread_mutex_unlock(&p->q_mu);
        async_job_reset_and_recycle(p, job);
        return closing ? -1 : -2;
    }
    p->q_items[p->q_tail] = job;
    p->q_tail = (p->q_tail + 1) % p->q_cap;
    p->q_len++;
    atomic_fetch_add_explicit(&p->in_flight, 1, memory_order_relaxed);
    pthread_cond_signal(&p->q_not_empty);
    pthread_mutex_unlock(&p->q_mu);

    return 0;
}

int32_t oxide_blood_php_wait_shard(uint64_t pool_handle, uint32_t shard_idx) {
    if (!pool_handle || shard_idx >= MAX_SHARDS) return 0;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    ShardDoneQueue *sq = &p->shards[shard_idx];

    pthread_mutex_lock(&sq->done_mu);
    while (!sq->wake_pending && !sq->closed) {
        pthread_cond_wait(&sq->wake_cv, &sq->done_mu);
    }
    if (sq->closed) {
        pthread_mutex_unlock(&sq->done_mu);
        return 0;
    }
    sq->wake_pending = 0;
    pthread_mutex_unlock(&sq->done_mu);
    return 1;
}

void oxide_blood_php_close_shard(uint64_t pool_handle, uint32_t shard_idx) {
    if (!pool_handle || shard_idx >= MAX_SHARDS) return;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    ShardDoneQueue *sq = &p->shards[shard_idx];

    pthread_mutex_lock(&sq->done_mu);
    sq->closed = 1;
    pthread_cond_broadcast(&sq->wake_cv);
    pthread_mutex_unlock(&sq->done_mu);
}

int32_t oxide_blood_php_poll_done(
    uint64_t pool_handle,
    uint32_t shard_idx,
    uint64_t *out_meta,
    size_t out_meta_len,
    uint8_t *out_ct,
    size_t out_ct_cap,
    uint8_t *out_headers,
    size_t out_headers_cap,
    uint8_t *out_body,
    size_t out_body_cap
) {
    if (!pool_handle || shard_idx >= MAX_SHARDS || !out_meta || out_meta_len < 8) return 0;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    ShardDoneQueue *sq = &p->shards[shard_idx];

    pthread_mutex_lock(&sq->done_mu);
    if (sq->done_len == 0) {
        sq->reactor_armed = 1;
        pthread_mutex_unlock(&sq->done_mu);
        return 0;
    }
    PhpJob *job = sq->done_ring[sq->done_head];
    sq->done_head = (sq->done_head + 1) % MAX_ASYNC_JOBS;
    sq->done_len--;
    pthread_mutex_unlock(&sq->done_mu);

    atomic_fetch_sub_explicit(&p->in_flight, 1, memory_order_release);

    out_meta[0] = (uint64_t)job->conn_slot;
    out_meta[1] = (uint64_t)job->conn_gen;
    out_meta[2] = (uint64_t)job->resp_status;
    out_meta[3] = (uint64_t)job->resp_ct_len;
    out_meta[4] = (uint64_t)job->resp_hdr_len;
    out_meta[5] = (uint64_t)job->resp_body_len;
    out_meta[6] = (uint64_t)((job->resp_is_stream ? 1ULL : 0ULL) | (job->resp_did_compress ? 2ULL : 0ULL));
    out_meta[7] = 0ULL;

    const char *ct_src = job->resp_ct_heap ? job->resp_ct_heap : job->resp_ct_inline;
    const char *hdr_src = job->resp_hdr_heap ? job->resp_hdr_heap : job->resp_hdr_inline;
    const uint8_t *body_src = job->resp_body_heap ? job->resp_body_heap : job->resp_body_inline;

    if (job->resp_ct_len <= out_ct_cap && job->resp_hdr_len <= out_headers_cap && job->resp_body_len <= out_body_cap) {
        if (job->resp_ct_len > 0 && out_ct) memcpy(out_ct, ct_src, job->resp_ct_len);
        if (job->resp_hdr_len > 0 && out_headers) memcpy(out_headers, hdr_src, job->resp_hdr_len);
        if (job->resp_body_len > 0 && out_body) memcpy(out_body, body_src, job->resp_body_len);
        async_job_reset_and_recycle(p, job);
        return 1;
    }

    out_meta[7] = (uint64_t)(uintptr_t)job;
    return 2;
}

int32_t oxide_blood_php_take_async_job(
    uint64_t pool_handle,
    uint64_t job_handle,
    uint8_t *out_ct,
    size_t out_ct_cap,
    uint8_t *out_headers,
    size_t out_headers_cap,
    uint8_t *out_body,
    size_t out_body_cap
) {
    if (!pool_handle || !job_handle) return -1;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    PhpJob *job = (PhpJob *)(uintptr_t)job_handle;

    const char *ct_src = job->resp_ct_heap ? job->resp_ct_heap : job->resp_ct_inline;
    const char *hdr_src = job->resp_hdr_heap ? job->resp_hdr_heap : job->resp_hdr_inline;
    const uint8_t *body_src = job->resp_body_heap ? job->resp_body_heap : job->resp_body_inline;

    if (job->resp_ct_len > 0 && out_ct && out_ct_cap >= job->resp_ct_len) {
        memcpy(out_ct, ct_src, job->resp_ct_len);
    }
    if (job->resp_hdr_len > 0 && out_headers && out_headers_cap >= job->resp_hdr_len) {
        memcpy(out_headers, hdr_src, job->resp_hdr_len);
    }
    if (job->resp_body_len > 0 && out_body && out_body_cap >= job->resp_body_len) {
        memcpy(out_body, body_src, job->resp_body_len);
    }
    async_job_reset_and_recycle(p, job);
    return 0;
}

uint64_t oxide_blood_php_in_flight(uint64_t pool_handle) {
    if (!pool_handle) return 0;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    return atomic_load_explicit(&p->in_flight, memory_order_relaxed);
}

int32_t oxide_blood_php_execute(
    uint64_t pool_handle,
    const uint8_t *method,
    size_t method_len,
    const uint8_t *uri,
    size_t uri_len,
    const uint8_t *path,
    size_t path_len,
    const uint8_t *query,
    size_t query_len,
    const uint8_t *remote_addr,
    size_t remote_addr_len,
    const uint8_t *raw_headers,
    size_t raw_headers_len,
    const uint8_t *body,
    size_t body_len,
    uint64_t *out_meta,
    size_t out_meta_len,
    uint8_t *out_ct,
    size_t out_ct_cap,
    uint8_t *out_headers,
    size_t out_headers_cap,
    uint8_t *out_body,
    size_t out_body_cap
) {
    if (!pool_handle || !out_meta || out_meta_len < 6) return -1;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;

    PhpJob job;
    memset(&job, 0, sizeof(job));
    job.is_async = 0;
    job.method = method;
    job.method_len = method_len;
    job.uri = uri;
    job.uri_len = uri_len;
    job.path = path;
    job.path_len = path_len;
    job.query = query;
    job.query_len = query_len;
    job.remote_addr = remote_addr;
    job.remote_addr_len = remote_addr_len;
    job.raw_headers = raw_headers;
    job.raw_headers_len = raw_headers_len;
    job.body = body;
    job.body_len = body_len;

    pthread_mutex_init(&job.done_mu, NULL);
    pthread_cond_init(&job.done_cv, NULL);

    pthread_mutex_lock(&p->q_mu);
    if (p->closing) {
        pthread_mutex_unlock(&p->q_mu);
        pthread_cond_destroy(&job.done_cv);
        pthread_mutex_destroy(&job.done_mu);
        return -1;
    }
    if (p->q_len >= p->q_cap) {
        pthread_mutex_unlock(&p->q_mu);
        pthread_cond_destroy(&job.done_cv);
        pthread_mutex_destroy(&job.done_mu);
        return -2;
    }
    p->q_items[p->q_tail] = &job;
    p->q_tail = (p->q_tail + 1) % p->q_cap;
    p->q_len++;
    pthread_cond_signal(&p->q_not_empty);
    pthread_mutex_unlock(&p->q_mu);

    pthread_mutex_lock(&job.done_mu);
    while (job.done == 0) {
        pthread_cond_wait(&job.done_cv, &job.done_mu);
    }
    int done_rc = job.done;
    PhpResultBuf *res = job.sync_result;
    pthread_mutex_unlock(&job.done_mu);

    pthread_cond_destroy(&job.done_cv);
    pthread_mutex_destroy(&job.done_mu);

    if (done_rc != 1 || !res) {
        result_buf_free(res);
        return -3;
    }

    out_meta[0] = (uint64_t)res->status;
    out_meta[1] = (uint64_t)res->ct_len;
    out_meta[2] = (uint64_t)res->headers_len;
    out_meta[3] = (uint64_t)res->body_len;
    out_meta[4] = (uint64_t)(res->is_stream ? 1ULL : 0ULL);
    out_meta[5] = 0ULL;

    if (res->ct_len <= out_ct_cap && res->headers_len <= out_headers_cap && res->body_len <= out_body_cap) {
        if (res->ct_len > 0 && out_ct) memcpy(out_ct, res->ct, res->ct_len);
        if (res->headers_len > 0 && out_headers) memcpy(out_headers, res->headers, res->headers_len);
        if (res->body_len > 0 && out_body) memcpy(out_body, res->body, res->body_len);
        result_buf_free(res);
        return 0;
    }

    out_meta[5] = (uint64_t)(uintptr_t)res;
    return 1;
}

int32_t oxide_blood_php_take_result(
    uint64_t result_handle,
    uint8_t *out_ct,
    size_t out_ct_cap,
    uint8_t *out_headers,
    size_t out_headers_cap,
    uint8_t *out_body,
    size_t out_body_cap
) {
    if (!result_handle) return -1;
    PhpResultBuf *res = (PhpResultBuf *)(uintptr_t)result_handle;
    if (res->ct_len > 0 && out_ct && out_ct_cap >= res->ct_len) {
        memcpy(out_ct, res->ct, res->ct_len);
    }
    if (res->headers_len > 0 && out_headers && out_headers_cap >= res->headers_len) {
        memcpy(out_headers, res->headers, res->headers_len);
    }
    if (res->body_len > 0 && out_body && out_body_cap >= res->body_len) {
        memcpy(out_body, res->body, res->body_len);
    }
    result_buf_free(res);
    return 0;
}

void oxide_blood_php_stats(uint64_t pool_handle, uint64_t *out_stats, size_t out_stats_len) {
    if (!pool_handle || !out_stats || out_stats_len < 6) return;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;

    uint64_t cur_mem = 0;
    for (uint32_t i = 0; i < p->num_workers; i++) {
        cur_mem += atomic_load_explicit(&p->worker_memory_bytes[i], memory_order_relaxed);
    }

    out_stats[0] = atomic_load_explicit(&p->php_requests, memory_order_relaxed);
    out_stats[1] = atomic_load_explicit(&p->active_workers, memory_order_relaxed);
    out_stats[2] = atomic_load_explicit(&p->worker_recycles, memory_order_relaxed);
    out_stats[3] = atomic_load_explicit(&p->gc_runs, memory_order_relaxed);
    out_stats[4] = cur_mem;
    out_stats[5] = atomic_load_explicit(&p->peak_php_memory_bytes, memory_order_relaxed);
    if (out_stats_len >= 7) {
        out_stats[6] = atomic_load_explicit(&p->compressed_responses, memory_order_relaxed);
    }
}

uint64_t oxide_blood_process_rss_bytes(void) {
    FILE *f = fopen("/proc/self/statm", "r");
    if (!f) return 0;
    unsigned long long size_pages = 0, rss_pages = 0;
    int matched = fscanf(f, "%llu %llu", &size_pages, &rss_pages);
    fclose(f);
    if (matched < 2) return 0;
    long page_size = sysconf(_SC_PAGESIZE);
    if (page_size <= 0) page_size = 4096;
    return (uint64_t)rss_pages * (uint64_t)page_size;
}

void oxide_blood_php_shutdown(uint64_t pool_handle) {
    if (!pool_handle) return;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;

    for (uint32_t s = 0; s < MAX_SHARDS; s++) {
        oxide_blood_php_close_shard(pool_handle, s);
    }

    pthread_mutex_lock(&p->q_mu);
    p->closing = 1;
    pthread_cond_broadcast(&p->q_not_empty);
    pthread_mutex_unlock(&p->q_mu);

    for (uint32_t i = 0; i < p->num_workers; i++) {
        if (p->threads[i]) {
            pthread_join(p->threads[i], NULL);
        }
    }

    runtime_php_shutdown();

    for (uint32_t s = 0; s < MAX_SHARDS; s++) {
        pthread_cond_destroy(&p->shards[s].wake_cv);
        pthread_mutex_destroy(&p->shards[s].done_mu);
    }
    for (uint32_t i = 0; i < MAX_ASYNC_JOBS; i++) {
        free(p->job_slab[i].req_heap);
        free(p->job_slab[i].resp_ct_heap);
        free(p->job_slab[i].resp_hdr_heap);
        free(p->job_slab[i].resp_body_heap);
    }

    pthread_cond_destroy(&p->ready_cv);
    pthread_mutex_destroy(&p->ready_mu);
    pthread_mutex_destroy(&p->free_mu);
    pthread_cond_destroy(&p->q_not_empty);
    pthread_mutex_destroy(&p->q_mu);
    free(p->q_items);
    free(p->job_slab);
    free(p->worker_memory_bytes);
    free(p->threads);
    free(p->ctxs);
    free(p->script_path);
    free(p);
}
